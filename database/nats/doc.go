// Package nats implements a [github.com/golang-migrate/migrate/v4/database.Driver]
// backed by NATS JetStream.
//
// The driver versions JetStream topology (streams, consumers, KV buckets, KV
// entries, object stores and objects) with migration files that hold a JSON
// array of operations. Migration state (current version, dirty flag and the
// distributed lock) lives in a JetStream KeyValue bucket.
//
// # Usage
//
// The driver registers itself under the scheme "nats" in init. Import it for
// its side effect and pass a nats:// URL to migrate.New:
//
//	import _ "github.com/foomo/migrate/database/nats"
//
//	m, err := migrate.New("file://migrations", "nats://localhost:4222")
//
// To reuse an existing connection, build the driver with [WithInstance] and
// pass it to migrate.NewWithDatabaseInstance.
//
// # URL
//
//	nats://[user:pass@]host:port[,host2:port2]/?bucket=schema_migrations&lock_ttl=15s&replicas=1&domain=<jsDomain>&owner=<id>
//
// The query parameters map to the fields of [Config] and are all optional.
//
// # Migration Files
//
// Migration files (.up.json / .down.json) hold a JSON array of [Op] values,
// applied in order:
//
//	[
//	  {"op": "create_stream", "config": { ...jetstream.StreamConfig... }},
//	  {"op": "create_kv",     "config": { ...jetstream.KeyValueConfig... }},
//	  {"op": "create_consumer", "stream": "ORDERS", "config": { ...jetstream.ConsumerConfig... }},
//	  {"op": "kv_put",        "bucket": "settings", "key": "k", "value_b64": "<base64>"},
//	  {"op": "create_object_store", "config": { ...jetstream.ObjectStoreConfig... }},
//	  {"op": "object_put",    "bucket": "assets", "key": "logo.png", "value_b64": "<base64>"}
//	]
//
// The body may also be an object, so editors can reference the schema inline:
//
//	{"$schema": "../../migration.schema.json", "ops": [ ...same ops... ]}
//
// An empty body is a no-op. The file migration.schema.json in this module
// describes both forms.
//
// Configs are decoded straight into the matching [jetstream] config type, so
// every field that nats.go supports is accepted. Duration fields such as
// max_age, ttl or ack_wait accept integer nanoseconds or a duration string
// such as "90s", "24h" or "7d". Object store configs set their expiry with
// max_age; a ttl key is rejected.
package nats
