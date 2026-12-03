package nats

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Drop deletes every stream, KV bucket and object store reachable on the
// JetStream connection, including the migration state bucket. Streams that
// back a KV bucket or object store are removed together with it. Drop is
// destructive, as the [github.com/golang-migrate/migrate/v4/database.Driver]
// contract requires; call
// [Driver.Open] again to reuse the driver.
func (d *Driver) Drop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	streams, err := collectStreamNames(ctx, d.js)
	if err != nil {
		return fmt.Errorf("nats: list streams: %w", err)
	}
	buckets, err := collectKVNames(ctx, d.js)
	if err != nil {
		return fmt.Errorf("nats: list kv buckets: %w", err)
	}
	objectStores, err := collectObjectStoreNames(ctx, d.js)
	if err != nil {
		return fmt.Errorf("nats: list object stores: %w", err)
	}

	for _, name := range buckets {
		if err := d.js.DeleteKeyValue(ctx, name); err != nil && !errors.Is(err, jetstream.ErrBucketNotFound) {
			return fmt.Errorf("nats: delete kv %q: %w", name, err)
		}
	}

	for _, name := range objectStores {
		if err := d.js.DeleteObjectStore(ctx, name); err != nil && !errors.Is(err, jetstream.ErrBucketNotFound) {
			return fmt.Errorf("nats: delete object store %q: %w", name, err)
		}
	}

	for _, name := range streams {
		if isBackingStream(name, "KV_", buckets) || isBackingStream(name, "OBJ_", objectStores) {
			continue
		}
		if err := d.js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			return fmt.Errorf("nats: delete stream %q: %w", name, err)
		}
	}

	d.kv = nil
	d.locked.Store(false)
	d.lockRev = 0
	return nil
}

// collectStreamNames returns the names of all streams visible on js.
func collectStreamNames(ctx context.Context, js jetstream.JetStream) ([]string, error) {
	lister := js.StreamNames(ctx)
	out := make([]string, 0)
	for name := range lister.Name() {
		out = append(out, name)
	}
	if err := lister.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// collectKVNames returns the names of all KV buckets visible on js.
func collectKVNames(ctx context.Context, js jetstream.JetStream) ([]string, error) {
	lister := js.KeyValueStoreNames(ctx)
	out := make([]string, 0)
	for name := range lister.Name() {
		out = append(out, name)
	}
	if err := lister.Error(); err != nil {
		return nil, err
	}
	return out, nil
}

// collectObjectStoreNames returns the names of all object stores visible on js.
func collectObjectStoreNames(ctx context.Context, js jetstream.JetStream) ([]string, error) {
	lister := js.ObjectStoreNames(ctx)
	out := make([]string, 0)
	for name := range lister.Name() {
		out = append(out, name)
	}
	if err := lister.Error(); err != nil {
		return nil, err
	}
	return out, nil
}

// isBackingStream reports whether streamName is prefix followed by one of
// buckets, that is the stream JetStream creates to store a KV bucket ("KV_")
// or object store ("OBJ_"). Deleting the bucket already removes that stream,
// so [Driver.Drop] skips it.
func isBackingStream(streamName, prefix string, buckets []string) bool {
	if len(streamName) <= len(prefix) || streamName[:len(prefix)] != prefix {
		return false
	}
	bucket := streamName[len(prefix):]
	for _, b := range buckets {
		if b == bucket {
			return true
		}
	}
	return false
}
