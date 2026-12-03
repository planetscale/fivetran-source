package lib

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSerializedCursorSuspectedBinlogExpirationIsSeparateField(t *testing.T) {
	// State written by fa7fb45 (with or without the #73 marker) parses unchanged
	// and is not treated as suspected.
	for _, old := range []string{
		`{"cursor":"abc"}`,
		`{"cursor":"abc","error_message":"Binlogs have expired.","error_code":"BINLOG_EXPIRATION_ERROR"}`,
	} {
		var sc SerializedCursor
		assert.NoError(t, json.Unmarshal([]byte(old), &sc))
		assert.False(t, sc.HasSuspectedBinlogExpiration())
		out, err := json.Marshal(sc)
		assert.NoError(t, err)
		assert.JSONEq(t, old, string(out), "an unmarked cursor serializes exactly as before")
	}

	// Marking only sets the new field, never error_code/error_message.
	sc := SerializedCursor{Cursor: "abc"}
	sc.SetSuspectedBinlogExpiration()
	assert.Nil(t, sc.ErrorCode)
	assert.Nil(t, sc.ErrorMessage)
	out, err := json.Marshal(sc)
	assert.NoError(t, err)
	assert.JSONEq(t, `{"cursor":"abc","suspected_binlog_expiration":true}`, string(out))

	// Clearing only clears the new field, and leaves a #73 marker alone.
	sc.SetBinlogExpirationError("Binlogs have expired.")
	sc.ClearSuspectedBinlogExpiration()
	assert.False(t, sc.HasSuspectedBinlogExpiration())
	if assert.NotNil(t, sc.ErrorCode) {
		assert.Equal(t, "BINLOG_EXPIRATION_ERROR", *sc.ErrorCode)
	}

	// The #73 marker alone is not a suspected expiration.
	only73 := SerializedCursor{Cursor: "abc"}
	only73.SetBinlogExpirationError("Binlogs have expired.")
	assert.False(t, only73.HasSuspectedBinlogExpiration())
}

func shardStatesWith(shards ...string) ShardStates {
	ss := ShardStates{Shards: map[string]*SerializedCursor{}}
	for _, s := range shards {
		ss.Shards[s] = &SerializedCursor{}
	}
	return ss
}

// Each shard is compared with its own saved order only; a shard without
// one has nothing to compare with (the check is skipped and the order is
// recorded, as for state written before column orders).
func TestSavedColumnOrderIsPerShard(t *testing.T) {
	ss := shardStatesWith("-80", "80-")
	assert.Nil(t, ss.SavedColumnOrder("-80"))

	ss.ShardColumnOrders = map[string][]string{"-80": {"id", "x", "a"}}
	assert.Equal(t, []string{"id", "x", "a"}, ss.SavedColumnOrder("-80"))
	assert.Nil(t, ss.SavedColumnOrder("80-"))
}

// Recording one shard never moves another shard's saved order.
func TestRecordShardColumnOrder(t *testing.T) {
	old, cut := []string{"id", "a"}, []string{"id", "x", "a"}
	ss := shardStatesWith("-80", "80-")
	ss.RecordShardColumnOrder("80-", old)
	ss.RecordShardColumnOrder("-80", cut)
	assert.Equal(t, map[string][]string{"-80": cut, "80-": old}, ss.ShardColumnOrders)

	// The saved order is a copy.
	cut[1] = "y"
	assert.Equal(t, []string{"id", "x", "a"}, ss.SavedColumnOrder("-80"))
}

// A table-level column_order (only written by earlier builds of this change)
// is not read and not written back: such state behaves like state from before
// column orders (no comparison until each shard's order is recorded).
func TestTableLevelColumnOrderIsIgnored(t *testing.T) {
	raw := `{"shards":{"-80":{"cursor":"abc"},"80-":{"cursor":"def"}},"column_order":["id","a"]}`
	var ss ShardStates
	assert.NoError(t, json.Unmarshal([]byte(raw), &ss))
	assert.Nil(t, ss.SavedColumnOrder("-80"))
	assert.Nil(t, ss.SavedColumnOrder("80-"))
	out, err := json.Marshal(ss)
	assert.NoError(t, err)
	assert.NotContains(t, string(out), "column_order")
}
