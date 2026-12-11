package lib

import (
	"context"
	"testing"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"vitess.io/vitess/go/sqltypes"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

// readFilters runs Read from position 10 to 25 with every column of soAll
// selected, vtgate's information_schema answering vtgateColumns (from another
// shard), and returns the VStream filters Read asked for.
func readFilters(t *testing.T, ctx context.Context, vtgateColumns []string) []string {
	t.Helper()
	var filters []string
	ped := connectClient{}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			if in.Vgtid.ShardGtids[0].Gtid == "current" {
				return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(soVGTID(25))}}, nil
			}
			filters = append(filters, in.Filter.Rules[0].Filter)
			if len(filters) > 1 {
				t.Fatalf("unexpected VStream %d", len(filters))
			}
			return soFullToStop(25), nil
		},
	}
	ped.vstreamClientFn = func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }
	mysqlClient := NewTestMysqlClient(func(ctx context.Context, keyspaceName string, tableName string) ([]MysqlColumn, error) {
		var cols []MysqlColumn
		for _, c := range vtgateColumns {
			cols = append(cols, MysqlColumn{Name: c, Type: "varchar(64)", IsPrimaryKey: c == "id"})
		}
		return cols, nil
	})
	ped.Mysql = &mysqlClient
	_, err := ped.Read(ctx, &dbLogger{}, PlanetScaleSource{Database: "connect-test"}, "customers", soAll, spCursor(10),
		func(*sqltypes.Result, Operation) error { return nil },
		func(*psdbconnect.TableCursor) error { return nil }, nil)
	assert.NoError(t, err)
	return filters
}

// Review comment (column filter): vtgate answers from a shard that has not cut
// over yet (no added_col); the shard being read has it. Read filters against
// the shard's own order, so added_col is asked for.
func TestRead_FiltersAgainstTheShardsOwnColumnOrder(t *testing.T) {
	ctx := WithShardColumnOrder(context.Background(), ShardColumnOrder{Shard: "-", Columns: []string{"id", "NAME", "added_col", "unselected"}})
	assert.Equal(t, []string{soFull}, readFilters(t, ctx, []string{"id", "name"}))
}

// Without a known order for the shard being read (none, another shard's, or
// an empty one), Read falls back to vtgate's information_schema, as before.
func TestRead_FallsBackToVtgateWithoutTheShardsOrder(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"no shard order": context.Background(),
		"another shard":  WithShardColumnOrder(context.Background(), ShardColumnOrder{Shard: "-80", Columns: soAll}),
		"empty order":    WithShardColumnOrder(context.Background(), ShardColumnOrder{Shard: "-"}),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, []string{soReduced}, readFilters(t, ctx, []string{"id", "name"}))
		})
	}
}

func TestFilterColumnsByOrder(t *testing.T) {
	assert.Equal(t, []string{"Name", "id"}, filterColumnsByOrder([]string{"Name", "gone", "id"}, []string{"id", "name", "x"}))
	assert.Equal(t, []string{}, filterColumnsByOrder([]string{"a"}, nil))
}

// The column order check reads the shard's order from the primary, also with
// UseReplica: an order from a replica that is behind the one the VStream
// runs on would let a reorder pass unseen.
func TestShardColumnOrderReadFromThePrimary(t *testing.T) {
	for _, useReplica := range []bool{false, true} {
		var asked []psdbconnect.TabletType
		var mysqlClient MysqlClient = TestMysqlClient{
			GetShardTableColumnOrderFn: func(ctx context.Context, keyspaceName, shard, tableName string, tabletType psdbconnect.TabletType) ([]string, error) {
				asked = append(asked, tabletType)
				return []string{"id", "a"}, nil
			},
		}
		order, err := connectClient{Mysql: &mysqlClient}.ShardColumnOrder(context.Background(), PlanetScaleSource{UseReplica: useReplica}, "ks", "-80", "t")
		assert.NoError(t, err)
		assert.Equal(t, []string{"id", "a"}, order)
		assert.Equal(t, []psdbconnect.TabletType{psdbconnect.TabletType_primary}, asked)
	}
}
