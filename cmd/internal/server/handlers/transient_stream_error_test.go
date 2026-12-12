package handlers

import (
	"context"
	"testing"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/planetscale/fivetran-source/lib"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A transient VStream error that lib.Read could not reconnect from within its
// budget fails the sync as before: Fivetran retries, the cursor is kept, and
// it never raises a Task or counts as suspected binlog expiry, however often
// it repeats.
func TestTransientStreamErrorsNeverRaiseATask(t *testing.T) {
	for _, err := range []error{
		status.Error(codes.Unavailable, "error reading from server: transport is closing"),
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.1:15991: connect: connection refused"`),
		status.Error(codes.Unavailable, "persistent error in vstream for ks/- on tablet zone1-0000000101; giving up: "+
			`vttablet: rpc error: code = Unavailable desc = connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.3:15999: connect: connection refused"`),
		status.Error(codes.Code(17), "error in vstream for ks/- on tablet zone1-0000000101: "+
			"vttablet: rpc error: code = Code(17) desc = operation not allowed in state SHUTTING_DOWN"), // CLUSTER_EVENT
	} {
		t.Run(err.Error(), func(t *testing.T) {
			assert.True(t, lib.IsTransientStreamError(err))
			psc := &lib.PlanetScaleSource{UseReplica: true}
			state := syncStateWithCursor(t, "OLD_GTID")
			readFn := func(ctx context.Context, logger lib.DatabaseLogger, ps lib.PlanetScaleSource, tableName string, columns []string,
				tc *psdbconnect.TableCursor, onResult lib.OnResult, onCursor lib.OnCursor, onUpdate lib.OnUpdate,
			) (*lib.SerializedCursor, error) {
				return nil, err
			}
			for i := 0; i < 2; i++ {
				tl := &testLogger{}
				assert.Error(t, syncOneTable(t, psc, tl, state, readFn))
				assert.Empty(t, tl.tasks)
				assert.Empty(t, tl.warnings)
				shard := state.Keyspaces["prod_main"].Streams["prod_main:states"].Shards["-"]
				assert.False(t, shard.HasSuspectedBinlogExpiration())
				tc, cErr := shard.SerializedCursorToTableCursor()
				assert.NoError(t, cErr)
				assert.Equal(t, "OLD_GTID", tc.Position)
			}
		})
	}
}
