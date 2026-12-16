package lib

import (
	"context"
	"slices"
	"strings"
)

// ShardColumnOrder is the live column order of one shard of a table, as the
// sync handler read and checked it for that shard (see
// ShardColumnOrderReader) before the shard's Read.
//
// Read filters the selected columns against it instead of vtgate's
// information_schema, which answers from any one shard: during an Online DDL
// the shards cut over on their own, so vtgate's answer can leave out a column
// that the shard being read already has (or list one it does not have yet).
// The handler's column order check, schema history scan and tracked step-over
// all reason about this same per-shard order, so the VStream filter does too.
type ShardColumnOrder struct {
	Shard   string
	Columns []string
}

type shardColumnOrderKey struct{}

// WithShardColumnOrder returns a context in which Read filters the selected
// columns of a read on o.Shard against o.Columns.
func WithShardColumnOrder(ctx context.Context, o ShardColumnOrder) context.Context {
	return context.WithValue(ctx, shardColumnOrderKey{}, ShardColumnOrder{Shard: o.Shard, Columns: slices.Clone(o.Columns)})
}

// shardColumnOrderFor returns the column order of ctx for shard, if it has a
// non-empty one for that shard.
func shardColumnOrderFor(ctx context.Context, shard string) ([]string, bool) {
	o, ok := ctx.Value(shardColumnOrderKey{}).(ShardColumnOrder)
	if !ok || o.Shard != shard || len(o.Columns) == 0 {
		return nil, false
	}
	return o.Columns, true
}

// filterColumnsByOrder returns the columns of selected that are in order
// (case-insensitive, like MySQL), in selected's order and spelling.
func filterColumnsByOrder(selected, order []string) []string {
	existing := []string{}
	for _, c := range selected {
		for _, o := range order {
			if strings.EqualFold(c, o) {
				existing = append(existing, c)
				break
			}
		}
	}
	return existing
}
