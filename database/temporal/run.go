package temporal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	operatorservice "go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Op is a single operation applied during Run. Request carries the protojson
// body decoded into the API request type selected by Kind. For Kind "raw",
// Service+Method choose the gRPC method (see raw.go).
type Op struct {
	Kind    string          `json:"op"`
	Request json.RawMessage `json:"request,omitempty"`
	Service string          `json:"service,omitempty"`
	Method  string          `json:"method,omitempty"`
}

const (
	opRegisterNamespace = "register_namespace"
	opUpdateNamespace   = "update_namespace"
	opDeleteNamespace   = "delete_namespace"
	opCreateSchedule    = "create_schedule"
	opUpdateSchedule    = "update_schedule"
	opDeleteSchedule    = "delete_schedule"
	opRaw               = "raw"
)

// Run reads ops and applies each in order. The body is either a bare JSON
// array of ops or an object {"$schema": "...", "ops": [...]} (the object form
// lets editors reference migration.schema.json inline). Empty body = no-op.
func (d *Driver) Run(migration io.Reader) error {
	raw, err := io.ReadAll(migration)
	if err != nil {
		return fmt.Errorf("temporal: read migration: %w", err)
	}

	trimmed := skipWhitespace(raw)
	if len(trimmed) == 0 {
		return nil
	}

	var ops []Op
	if trimmed[0] == '{' {
		var doc struct {
			Ops []Op `json:"ops"`
		}
		if err := json.Unmarshal(trimmed, &doc); err != nil {
			return fmt.Errorf("temporal: parse migration json: %w", err)
		}
		ops = doc.Ops
	} else if err := json.Unmarshal(trimmed, &ops); err != nil {
		return fmt.Errorf("temporal: parse migration json: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for i, op := range ops {
		if err := d.applyOp(ctx, op); err != nil {
			return fmt.Errorf("temporal: op %d (%s): %w", i, op.Kind, err)
		}
	}

	return nil
}

func (d *Driver) applyOp(ctx context.Context, op Op) error {
	wf := d.client.WorkflowService()
	op2 := d.client.OperatorService()

	switch op.Kind {
	case opRegisterNamespace:
		req := &workflowservice.RegisterNamespaceRequest{}
		if err := decodeInto(op.Request, req); err != nil {
			return err
		}

		_, err := wf.RegisterNamespace(ctx, req)

		var exists *serviceerror.NamespaceAlreadyExists
		if errors.As(err, &exists) {
			return d.checkNamespace(ctx, req, err)
		}

		return err
	case opUpdateNamespace:
		req := &workflowservice.UpdateNamespaceRequest{}
		if err := decodeInto(op.Request, req); err != nil {
			return err
		}

		_, err := wf.UpdateNamespace(ctx, req)

		return err
	case opDeleteNamespace:
		req := &operatorservice.DeleteNamespaceRequest{}
		if err := decodeInto(op.Request, req); err != nil {
			return err
		}

		_, err := op2.DeleteNamespace(ctx, req)

		return ignoreNotFound(err)
	case opCreateSchedule:
		req := &workflowservice.CreateScheduleRequest{}
		if err := decodeInto(op.Request, req); err != nil {
			return err
		}

		_, err := wf.CreateSchedule(ctx, req)

		return err
	case opUpdateSchedule:
		req := &workflowservice.UpdateScheduleRequest{}
		if err := decodeInto(op.Request, req); err != nil {
			return err
		}

		_, err := wf.UpdateSchedule(ctx, req)

		return err
	case opDeleteSchedule:
		req := &workflowservice.DeleteScheduleRequest{}
		if err := decodeInto(op.Request, req); err != nil {
			return err
		}

		_, err := wf.DeleteSchedule(ctx, req)

		return ignoreNotFound(err)
	case opRaw:
		return d.applyRaw(ctx, op)
	default:
		return fmt.Errorf("unknown op %q", op.Kind)
	}
}

// checkNamespace is called when req failed with existsErr because the
// namespace is already registered. It returns nil if the existing namespace
// has every field set in req, so register_namespace can be re-run; otherwise
// it returns existsErr with the differing fields.
func (d *Driver) checkNamespace(ctx context.Context, req *workflowservice.RegisterNamespaceRequest, existsErr error) error {
	ns, err := d.client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{
		Namespace: req.GetNamespace(),
	})
	if err != nil {
		return errors.Join(existsErr, err)
	}

	if state := ns.GetNamespaceInfo().GetState(); state != enumspb.NAMESPACE_STATE_REGISTERED {
		return fmt.Errorf("%w (state %s)", existsErr, state)
	}

	info, cfg, repl := ns.GetNamespaceInfo(), ns.GetConfig(), ns.GetReplicationConfig()
	got := (&workflowservice.RegisterNamespaceRequest{
		Namespace:                        info.GetName(),
		Description:                      info.GetDescription(),
		OwnerEmail:                       info.GetOwnerEmail(),
		Data:                             info.GetData(),
		WorkflowExecutionRetentionPeriod: cfg.GetWorkflowExecutionRetentionTtl(),
		HistoryArchivalState:             cfg.GetHistoryArchivalState(),
		HistoryArchivalUri:               cfg.GetHistoryArchivalUri(),
		VisibilityArchivalState:          cfg.GetVisibilityArchivalState(),
		VisibilityArchivalUri:            cfg.GetVisibilityArchivalUri(),
		ActiveClusterName:                repl.GetActiveClusterName(),
		Clusters:                         repl.GetClusters(),
		IsGlobalNamespace:                ns.GetIsGlobalNamespace(),
	}).ProtoReflect()

	// The server fills defaults for unset fields, so compare only the fields
	// set in req. security_token is not stored. A field missing from got above
	// (e.g. one added to the API later) counts as a mismatch.
	var diff []string

	req.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Name() != "security_token" && !v.Equal(got.Get(fd)) {
			diff = append(diff, string(fd.Name()))
		}

		return true
	})

	if len(diff) > 0 {
		return fmt.Errorf("%w with different %v", existsErr, diff)
	}

	return nil
}

// ignoreNotFound returns nil when err reports a missing namespace or
// resource, so delete ops can be re-run after a partially applied migration.
func ignoreNotFound(err error) error {
	var nsNotFound *serviceerror.NamespaceNotFound

	var notFound *serviceerror.NotFound
	if errors.As(err, &nsNotFound) || errors.As(err, &notFound) {
		return nil
	}

	return err
}

// decodeInto protojson-unmarshals an op request body into a proto message.
func decodeInto(raw json.RawMessage, msg proto.Message) error {
	if len(raw) == 0 {
		return fmt.Errorf("missing request")
	}

	if err := protojson.Unmarshal(raw, msg); err != nil {
		return fmt.Errorf("invalid request: %w", err)
	}

	return nil
}

func skipWhitespace(b []byte) []byte {
	i, j := 0, len(b)
	for i < j && isSpace(b[i]) {
		i++
	}

	for j > i && isSpace(b[j-1]) {
		j--
	}

	return b[i:j]
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }
