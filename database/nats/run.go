package nats

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	gotime "github.com/foomo/go/time"
	"github.com/nats-io/nats.go/jetstream"
)

// Op is a single operation applied by [Driver.Run]. Kind selects the
// operation; each operation reads only the fields it needs and rejects the op
// if a required field is empty.
type Op struct {
	// Kind names the operation: create_stream, update_stream, delete_stream,
	// create_consumer, update_consumer, delete_consumer, create_kv, update_kv,
	// delete_kv, kv_put, kv_delete, create_object_store, update_object_store,
	// delete_object_store, object_put or object_delete. The update_* kinds
	// create the resource when it does not exist.
	Kind string `json:"op"`

	// Config is the raw JSON config for the create_* and update_* kinds. It is
	// decoded into the matching jetstream config type
	// ([jetstream.StreamConfig], [jetstream.ConsumerConfig],
	// [jetstream.KeyValueConfig] or [jetstream.ObjectStoreConfig]), so every
	// field nats.go supports is accepted. Duration fields also accept strings
	// such as "24h" or "7d".
	Config json.RawMessage `json:"config,omitempty"`

	// Stream is the stream that owns the consumer for the *_consumer kinds.
	Stream string `json:"stream,omitempty"`
	// Bucket is the KV bucket or object store for delete_kv, kv_put,
	// kv_delete, delete_object_store, object_put and object_delete.
	Bucket string `json:"bucket,omitempty"`
	// Name is the stream for delete_stream or the consumer for
	// delete_consumer.
	Name string `json:"name,omitempty"`
	// Key is the KV key or object name for kv_put, kv_delete, object_put and
	// object_delete.
	Key string `json:"key,omitempty"`
	// ValueB64 is the standard base64 encoding of the value written by kv_put
	// and object_put.
	ValueB64 string `json:"value_b64,omitempty"`
}

// Op kinds accepted in [Op.Kind].
const (
	opCreateStream   = "create_stream"
	opUpdateStream   = "update_stream"
	opDeleteStream   = "delete_stream"
	opCreateConsumer = "create_consumer"
	opUpdateConsumer = "update_consumer"
	opDeleteConsumer = "delete_consumer"
	opCreateKV       = "create_kv"
	opUpdateKV       = "update_kv"
	opDeleteKV       = "delete_kv"
	opKVPut          = "kv_put"
	opKVDelete       = "kv_delete"

	opCreateObjectStore = "create_object_store"
	opUpdateObjectStore = "update_object_store"
	opDeleteObjectStore = "delete_object_store"
	opObjectPut         = "object_put"
	opObjectDelete      = "object_delete"
)

// Run reads ops from the reader and applies each in order. The body is either
// a bare JSON array of ops or an object {"$schema": "...", "ops": [...]} (the
// object form lets editors reference migration.schema.json inline). An empty
// body is a no-op so callers can use ".down" files that revert nothing (e.g. a
// migration that only seeded data and chose not to undo it).
func (d *Driver) Run(migration io.Reader) error {
	raw, err := io.ReadAll(migration)
	if err != nil {
		return fmt.Errorf("nats: read migration: %w", err)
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
			return fmt.Errorf("nats: parse migration json: %w", err)
		}
		ops = doc.Ops
	} else if err := json.Unmarshal(trimmed, &ops); err != nil {
		return fmt.Errorf("nats: parse migration json: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for i, op := range ops {
		if err := d.applyOp(ctx, op); err != nil {
			return fmt.Errorf("nats: op %d (%s): %w", i, op.Kind, err)
		}
	}
	return nil
}

// applyOp executes a single op against JetStream. The delete_* kinds,
// kv_delete and object_delete succeed when the target does not exist.
func (d *Driver) applyOp(ctx context.Context, op Op) error {
	switch op.Kind {
	case opCreateStream:
		cfg, err := decodeStreamConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateStream(ctx, cfg)
		return err
	case opUpdateStream:
		cfg, err := decodeStreamConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateOrUpdateStream(ctx, cfg)
		return err
	case opDeleteStream:
		if op.Name == "" {
			return fmt.Errorf("missing name")
		}
		return ignoreNotFound(d.js.DeleteStream(ctx, op.Name))

	case opCreateConsumer:
		if op.Stream == "" {
			return fmt.Errorf("missing stream")
		}
		cfg, err := decodeConsumerConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateConsumer(ctx, op.Stream, cfg)
		return err
	case opUpdateConsumer:
		if op.Stream == "" {
			return fmt.Errorf("missing stream")
		}
		cfg, err := decodeConsumerConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateOrUpdateConsumer(ctx, op.Stream, cfg)
		return err
	case opDeleteConsumer:
		if op.Stream == "" || op.Name == "" {
			return fmt.Errorf("missing stream or name")
		}
		return ignoreNotFound(d.js.DeleteConsumer(ctx, op.Stream, op.Name))

	case opCreateKV:
		cfg, err := decodeKVConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateKeyValue(ctx, cfg)
		return err
	case opUpdateKV:
		cfg, err := decodeKVConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateOrUpdateKeyValue(ctx, cfg)
		return err
	case opDeleteKV:
		if op.Bucket == "" {
			return fmt.Errorf("missing bucket")
		}
		return ignoreNotFound(d.js.DeleteKeyValue(ctx, op.Bucket))

	case opKVPut:
		if op.Bucket == "" || op.Key == "" {
			return fmt.Errorf("missing bucket or key")
		}
		val, err := base64.StdEncoding.DecodeString(op.ValueB64)
		if err != nil {
			return fmt.Errorf("invalid value_b64: %w", err)
		}
		kv, err := d.js.KeyValue(ctx, op.Bucket)
		if err != nil {
			return err
		}
		_, err = kv.Put(ctx, op.Key, val)
		return err
	case opKVDelete:
		if op.Bucket == "" || op.Key == "" {
			return fmt.Errorf("missing bucket or key")
		}
		kv, err := d.js.KeyValue(ctx, op.Bucket)
		if err != nil {
			return err
		}
		return kv.Delete(ctx, op.Key)

	case opCreateObjectStore:
		cfg, err := decodeObjectStoreConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateObjectStore(ctx, cfg)
		return err
	case opUpdateObjectStore:
		cfg, err := decodeObjectStoreConfig(op.Config)
		if err != nil {
			return err
		}
		_, err = d.js.CreateOrUpdateObjectStore(ctx, cfg)
		return err
	case opDeleteObjectStore:
		if op.Bucket == "" {
			return fmt.Errorf("missing bucket")
		}
		return ignoreNotFound(d.js.DeleteObjectStore(ctx, op.Bucket))

	case opObjectPut:
		if op.Bucket == "" || op.Key == "" {
			return fmt.Errorf("missing bucket or key")
		}
		val, err := base64.StdEncoding.DecodeString(op.ValueB64)
		if err != nil {
			return fmt.Errorf("invalid value_b64: %w", err)
		}
		obs, err := d.js.ObjectStore(ctx, op.Bucket)
		if err != nil {
			return err
		}
		_, err = obs.PutBytes(ctx, op.Key, val)
		return err
	case opObjectDelete:
		if op.Bucket == "" || op.Key == "" {
			return fmt.Errorf("missing bucket or key")
		}
		obs, err := d.js.ObjectStore(ctx, op.Bucket)
		if err != nil {
			return err
		}
		// Match kv_delete: deleting a missing object is not an error.
		if err := obs.Delete(ctx, op.Key); err != nil && !errors.Is(err, jetstream.ErrObjectNotFound) {
			return err
		}
		return nil

	default:
		return fmt.Errorf("unknown op %q", op.Kind)
	}
}

// ignoreNotFound returns nil when err reports a missing stream, consumer or
// bucket, so delete ops can be re-run after a partially applied migration.
func ignoreNotFound(err error) error {
	if errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil
	}
	return err
}

// decodeStreamConfig decodes raw into a [jetstream.StreamConfig].
func decodeStreamConfig(raw json.RawMessage) (jetstream.StreamConfig, error) {
	return decodeConfig[jetstream.StreamConfig](raw, "stream")
}

// decodeConsumerConfig decodes raw into a [jetstream.ConsumerConfig].
func decodeConsumerConfig(raw json.RawMessage) (jetstream.ConsumerConfig, error) {
	return decodeConfig[jetstream.ConsumerConfig](raw, "consumer")
}

// decodeKVConfig decodes raw into a [jetstream.KeyValueConfig].
func decodeKVConfig(raw json.RawMessage) (jetstream.KeyValueConfig, error) {
	return decodeConfig[jetstream.KeyValueConfig](raw, "kv")
}

// decodeObjectStoreConfig decodes raw into a [jetstream.ObjectStoreConfig].
// It rejects a "ttl" key, because the object store expiry field is "max_age".
func decodeObjectStoreConfig(raw json.RawMessage) (jetstream.ObjectStoreConfig, error) {
	// ObjectStoreConfig.TTL is tagged "max_age"; a "ttl" key (as used by KV) would be
	// silently dropped, creating a store that never expires.
	var keys map[string]json.RawMessage
	if json.Unmarshal(raw, &keys) == nil {
		if _, ok := keys["ttl"]; ok {
			return jetstream.ObjectStoreConfig{}, fmt.Errorf("invalid object store config: unknown field \"ttl\", use \"max_age\"")
		}
	}
	return decodeConfig[jetstream.ObjectStoreConfig](raw, "object store")
}

// durationKeys are the top-level config keys holding a time.Duration. They accept
// either an integer (nanoseconds) or a string such as "24h" or "7d".
var durationKeys = []string{
	"max_age", "duplicate_window", "subject_delete_marker_ttl", // stream
	"ttl", "limit_marker_ttl", // kv
	"ack_wait", "backoff", "max_expires", "inactive_threshold", "priority_timeout", "idle_heartbeat", // consumer
}

// decodeConfig decodes raw into T after converting string durations to
// nanoseconds. what names the config kind in error messages. It returns an
// error if raw is empty.
func decodeConfig[T any](raw json.RawMessage, what string) (T, error) {
	var cfg T
	if len(raw) == 0 {
		return cfg, fmt.Errorf("missing config")
	}
	raw, err := normalizeDurations(raw)
	if err != nil {
		return cfg, fmt.Errorf("invalid %s config: %w", what, err)
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("invalid %s config: %w", what, err)
	}
	return cfg, nil
}

// normalizeDurations rewrites string durations in the top-level duration keys
// (and in a stream's nested consumer_limits) to integer nanoseconds. Other
// values (including integers) pass through untouched.
func normalizeDurations(raw json.RawMessage) (json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if err := normalizeDurationMap(m); err != nil {
		return nil, err
	}
	if limits, ok := m["consumer_limits"].(map[string]any); ok {
		if err := normalizeDurationMap(limits); err != nil {
			return nil, err
		}
	}
	return json.Marshal(m)
}

// normalizeDurationMap converts, in place, string values and string elements
// of array values under durationKeys in m to integer nanoseconds.
func normalizeDurationMap(m map[string]any) error {
	for _, k := range durationKeys {
		switch v := m[k].(type) {
		case string:
			d, err := parseDuration(k, v)
			if err != nil {
				return err
			}
			m[k] = int64(d)
		case []any:
			for i, e := range v {
				if str, ok := e.(string); ok {
					d, err := parseDuration(k, str)
					if err != nil {
						return err
					}
					v[i] = int64(d)
				}
			}
		}
	}
	return nil
}

// parseDuration parses s with [gotime.ParseDuration], which also accepts day
// units such as "7d". key names the config field in the error.
func parseDuration(key, s string) (time.Duration, error) {
	d, err := gotime.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration for %q: %w", key, err)
	}
	return d, nil
}

// skipWhitespace returns b without leading and trailing JSON whitespace.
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

// isSpace reports whether c is a JSON whitespace character.
func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
