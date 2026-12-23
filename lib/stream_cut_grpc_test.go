package lib

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

// What grpc-go returns when an HTTP/2 server ends a streaming response
// without gRPC's trailers, as a proxy on the way to vtgate does when it
// closes a long VStream. The other tests build these statuses by hand; this
// one gets them from a real grpc-go client, so an upgrade of grpc-go that
// changes them is noticed.
func TestGRPCErrorsForACutStreamAreTransient(t *testing.T) {
	tests := []struct {
		name string
		// cut ends the response after its headers were sent.
		cut  func(w http.ResponseWriter)
		want string
	}{
		{
			name: "closed between two messages",
			cut:  func(http.ResponseWriter) {},
			want: "server closed the stream without sending trailers",
		},
		{
			name: "closed inside a message's header",
			cut:  func(w http.ResponseWriter) { _, _ = w.Write([]byte{0, 0}) },
			want: "server closed the stream without sending trailers",
		},
		{
			name: "closed inside a message",
			// An uncompressed message of 10 bytes, of which 3 arrive.
			cut:  func(w http.ResponseWriter) { _, _ = w.Write([]byte{0, 0, 0, 0, 10, 1, 2, 3}) },
			want: "unexpected EOF",
		},
		{
			name: "reset",
			cut:  func(http.ResponseWriter) { panic(http.ErrAbortHandler) },
			want: "stream terminated by RST_STREAM with error code: INTERNAL_ERROR",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/grpc")
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				tt.cut(w)
			}))
			server.Config.Protocols = new(http.Protocols)
			server.Config.Protocols.SetUnencryptedHTTP2(true)
			server.Start()
			defer server.Close()

			conn, err := grpc.NewClient(strings.TrimPrefix(server.URL, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			defer conn.Close()

			stream, err := vtgateservicepb.NewVitessClient(conn).VStream(context.Background(), &vtgatepb.VStreamRequest{})
			require.NoError(t, err)
			_, err = stream.Recv()
			require.Error(t, err)
			assert.Equal(t, codes.Internal, status.Code(err), "%v", err)
			assert.Contains(t, status.Convert(err).Message(), tt.want)
			assert.True(t, IsTransientStreamError(err), "%v", err)
		})
	}
}
