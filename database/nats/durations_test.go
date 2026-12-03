package nats

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDecodeConfigDurations(t *testing.T) {
	s, err := decodeStreamConfig(json.RawMessage(`{"name":"a","max_age":"24h","duplicate_window":120000000000}`))
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, s.MaxAge)
	require.Equal(t, 2*time.Minute, s.Duplicates)

	s, err = decodeStreamConfig(json.RawMessage(`{"name":"a","consumer_limits":{"inactive_threshold":"1h"}}`))
	require.NoError(t, err)
	require.Equal(t, time.Hour, s.ConsumerLimits.InactiveThreshold)

	c, err := decodeConsumerConfig(json.RawMessage(`{"durable":"c","ack_wait":"30s","backoff":["1s",2000000000]}`))
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, c.AckWait)
	require.Equal(t, []time.Duration{time.Second, 2 * time.Second}, c.BackOff)

	k, err := decodeKVConfig(json.RawMessage(`{"bucket":"b","ttl":"1h","metadata":{"ttl":"keep"}}`))
	require.NoError(t, err)
	require.Equal(t, time.Hour, k.TTL)
	require.Equal(t, "keep", k.Metadata["ttl"])

	o, err := decodeObjectStoreConfig(json.RawMessage(`{"bucket":"b","max_age":"7d"}`))
	require.NoError(t, err)
	require.Equal(t, 7*24*time.Hour, o.TTL)

	_, err = decodeObjectStoreConfig(json.RawMessage(`{"bucket":"b","max_age":"banana"}`))
	require.ErrorContains(t, err, "max_age")

	_, err = decodeObjectStoreConfig(json.RawMessage(`{"bucket":"b","ttl":"24h"}`))
	require.ErrorContains(t, err, "use \"max_age\"")
}
