//go:build integration

package handlers

// Syncs whose connection to vtgate breaks in the middle, as when a vtgate (or
// the edge in front of it) restarts or drains: a TCP proxy between the
// connector and vtgate resets every live connection once the sync has sent a
// given number of rows, so the cut never depends on timing. The sync must
// complete anyway, with every row, and without a Task.
//
// They run with the other integration tests (see doc/integration-tests.md),
// for example:
//
//	go test -tags=integration -run TestIntegrationVTGateConnectionCut -count=1 -v ./cmd/internal/server/handlers

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	fivetransdk "github.com/planetscale/fivetran-source/fivetran_sdk.v2"
	"github.com/planetscale/fivetran-source/lib"
)

// vtgateProxy is a TCP proxy to vtgate's gRPC address that can reset every
// live connection (cut), and then refuse new ones for a while.
type vtgateProxy struct {
	t        *testing.T
	addr     string // where it listens (127.0.0.1:port)
	upstream string // vtgate, host:port

	mu          sync.Mutex
	ln          net.Listener
	live        map[net.Conn]struct{}
	connections int // forwarded connections so far
	cuts        int
	closed      bool
}

// startVTGateProxy starts a proxy to host and makes the connector's VStream
// connections go through it until the test ends. TLS still verifies host.
func startVTGateProxy(t *testing.T, host string) *vtgateProxy {
	t.Helper()
	upstream := host
	if _, _, err := net.SplitHostPort(host); err != nil {
		upstream = net.JoinHostPort(host, "443")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy: listen: %v", err)
	}
	p := &vtgateProxy{t: t, addr: ln.Addr().String(), upstream: upstream, live: map[net.Conn]struct{}{}}
	p.serve(ln)
	restore := lib.SetVTGateProxyForIntegrationTest(p.addr)
	t.Cleanup(func() {
		restore()
		p.close()
	})
	return p
}

func (p *vtgateProxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(conn)
		}
	}()
}

func (p *vtgateProxy) forward(client net.Conn) {
	upstream, err := net.DialTimeout("tcp", p.upstream, 10*time.Second)
	if err != nil {
		p.t.Logf("proxy: dial %s: %v", p.upstream, err)
		resetConn(client)
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		resetConn(client)
		resetConn(upstream)
		return
	}
	p.connections++
	p.live[client] = struct{}{}
	p.live[upstream] = struct{}{}
	p.mu.Unlock()

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, client)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(client, upstream)
		done <- struct{}{}
	}()
	<-done
	resetConn(client)
	resetConn(upstream)
	p.mu.Lock()
	delete(p.live, client)
	delete(p.live, upstream)
	p.mu.Unlock()
}

// resetConn closes c with a TCP reset (no FIN), as a peer that goes away does.
func resetConn(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = c.Close()
}

// cut resets every live connection. With refuseFor > 0 the proxy also stops
// listening for that long, so new connections are refused ("connect:
// connection refused"), as while a vtgate restarts, then listens again on
// the same address.
func (p *vtgateProxy) cut(refuseFor time.Duration) {
	p.mu.Lock()
	p.cuts++
	conns := make([]net.Conn, 0, len(p.live))
	for c := range p.live {
		conns = append(conns, c)
	}
	var ln net.Listener
	if refuseFor > 0 {
		ln, p.ln = p.ln, nil
	}
	p.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range conns {
		resetConn(c)
	}
	p.t.Logf("proxy: reset %d connection(s) (%d forwarded so far), refusing new ones for %v", len(conns)/2, p.connectionCount(), refuseFor)
	if refuseFor > 0 {
		time.AfterFunc(refuseFor, func() {
			p.mu.Lock()
			closed := p.closed
			p.mu.Unlock()
			if closed {
				return
			}
			ln, err := net.Listen("tcp", p.addr)
			if err != nil {
				p.t.Errorf("proxy: listen again on %s: %v", p.addr, err)
				return
			}
			p.serve(ln)
		})
	}
}

func (p *vtgateProxy) connectionCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.connections
}

func (p *vtgateProxy) close() {
	p.mu.Lock()
	p.closed = true
	ln := p.ln
	p.ln = nil
	conns := make([]net.Conn, 0, len(p.live))
	for c := range p.live {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

// cutAfterRecordsSender cuts the connection to vtgate (beforeCut first, if
// set) once it has received cutAfter records for tableName.
type cutAfterRecordsSender struct {
	integrationSender

	tableName string
	cutAfter  int
	beforeCut func()
	cut       func()

	records             int
	cutDone             bool
	connectionsAtCut    int
	recordsBeforeTheCut int
	proxy               *vtgateProxy
}

func (s *cutAfterRecordsSender) Send(response *fivetransdk.UpdateResponse) error {
	if err := s.integrationSender.Send(response); err != nil {
		return err
	}
	if record := response.GetRecord(); record == nil || record.TableName != s.tableName {
		return nil
	}
	s.records++
	if s.cutDone || s.records < s.cutAfter {
		return nil
	}
	s.cutDone = true
	if s.beforeCut != nil {
		s.beforeCut()
	}
	s.recordsBeforeTheCut = s.records
	s.connectionsAtCut = s.proxy.connectionCount()
	s.cut()
	return nil
}

// assertSyncSurvivedTheCut checks a sync that had its connection cut: it
// completed, reconnected, and raised no Task or Warning.
func assertSyncSurvivedTheCut(t *testing.T, err error, sender *cutAfterRecordsSender) {
	t.Helper()
	if !sender.cutDone {
		t.Fatalf("the sync ended after %d records, before the cut at %d: make the table larger", sender.records, sender.cutAfter)
	}
	if err != nil {
		t.Fatalf("the sync failed after the connection to vtgate was cut (after %d records): %v", sender.recordsBeforeTheCut, err)
	}
	if tasks := sender.tasks(); len(tasks) > 0 {
		t.Fatalf("the cut raised a Task: %q", tasks)
	}
	if warnings := sender.warnings(); len(warnings) > 0 {
		t.Fatalf("the cut raised a Warning: %q", warnings)
	}
	if got := sender.proxy.connectionCount(); got <= sender.connectionsAtCut {
		t.Fatalf("no new connection to vtgate after the cut (%d before, %d after)", sender.connectionsAtCut, got)
	}
	t.Logf("records: %d before the cut, %d in total (rows after the last confirmed position are sent again, as upserts)", sender.recordsBeforeTheCut, sender.records)
}

func createVTGateProxyTestTable(t *testing.T, ctx context.Context, psc lib.PlanetScaleSource) (*sql.DB, string, []string) {
	t.Helper()
	tableName := integrationTableName(t)
	db := openIntegrationSQL(t, psc)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`
		create table %s (
			id bigint primary key,
			version int not null,
			payload varchar(2048) not null,
			active tinyint(1) not null
		)`, quoteIdent(tableName))); err != nil {
		if isDirectDDLDisabled(err) {
			t.Skipf("the integration tests create their own tables, which needs a branch without safe migrations "+
				"(for example a development branch): %v", err)
		}
		t.Fatalf("create integration table %s: %v", tableName, err)
	}
	// Runs before db.Close (cleanups run last first).
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), "drop table if exists "+quoteIdent(tableName)); err != nil {
			t.Logf("drop integration table %s: %v", tableName, err)
		}
	})
	return db, tableName, []string{"id", "version", "payload", "active"}
}

// isDirectDDLDisabled reports vtgate refusing DDL on a branch with safe
// migrations on (MySQL error 1105, "direct DDL is disabled").
func isDirectDDLDisabled(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1105 && strings.Contains(mysqlErr.Message, "direct DDL is disabled")
}

// (a) The cut comes during the table's copy, after several copy batches.
func TestIntegrationVTGateConnectionCutDuringCopy(t *testing.T) {
	psc := loadIntegrationSource(t)
	ctx := context.Background()
	db, tableName, columns := createVTGateProxyTestTable(t, ctx, psc)

	expected := map[int64]map[string]any{}
	// About 34 MB: the copy takes many batches, and more than gRPC can
	// buffer (its window grows to at most 16 MB) is still to come at the cut.
	const rowCount = int64(20000)
	insertIntegrationResumeRows(t, ctx, db, tableName, 1, rowCount, 0, expected)

	proxy := startVTGateProxy(t, psc.Host)
	sender := &cutAfterRecordsSender{tableName: tableName, cutAfter: 1500, proxy: proxy, cut: func() { proxy.cut(0) }}
	state, err := runIntegrationSyncWithSender(t, ctx, psc, tableName, columns, nil, sender)
	assertSyncSurvivedTheCut(t, err, sender)

	model := map[int64]map[string]any{}
	applyIntegrationRecords(t, model, sender.recordsForTable(tableName))
	assertIntegrationRowsExactly(t, model, expected)
	assertIntegrationStateHasNoLastKnownPK(t, state, psc.Database, tableName)

	idle, _ := runIntegrationSync(t, psc, tableName, columns, state)
	assertIntegrationRecordCount(t, idle.recordsForTable(tableName), 0)
}

// (b) The cut comes while the sync streams the binlog, with rows written
// just before it.
func TestIntegrationVTGateConnectionCutDuringIncrementalSync(t *testing.T) {
	testVTGateConnectionCutDuringIncrementalSync(t, 0)
}

// (c) As (b), and vtgate refuses connections for a few seconds after the cut.
func TestIntegrationVTGateConnectionCutAndRefusedDuringIncrementalSync(t *testing.T) {
	testVTGateConnectionCutDuringIncrementalSync(t, 3*time.Second)
}

func testVTGateConnectionCutDuringIncrementalSync(t *testing.T, refuseFor time.Duration) {
	psc := loadIntegrationSource(t)
	ctx := context.Background()
	db, tableName, columns := createVTGateProxyTestTable(t, ctx, psc)

	expected := map[int64]map[string]any{}
	insertIntegrationResumeRows(t, ctx, db, tableName, 1, 200, 0, expected)
	proxy := startVTGateProxy(t, psc.Host)
	initial, state := runIntegrationSync(t, psc, tableName, columns, nil)
	model := map[int64]map[string]any{}
	applyIntegrationRecords(t, model, initial.recordsForTable(tableName))
	assertIntegrationRowsExactly(t, model, expected)

	// 80 transactions of 50 rows for the incremental sync, then 500 more rows
	// written right before the cut.
	insertIntegrationResumeRows(t, ctx, db, tableName, 201, 4000, 0, expected)
	sender := &cutAfterRecordsSender{
		tableName: tableName,
		cutAfter:  1000,
		proxy:     proxy,
		beforeCut: func() { insertIntegrationResumeRows(t, ctx, db, tableName, 4201, 500, 0, expected) },
		cut:       func() { proxy.cut(refuseFor) },
	}
	state, err := runIntegrationSyncWithSender(t, ctx, psc, tableName, columns, state, sender)
	assertSyncSurvivedTheCut(t, err, sender)

	applyIntegrationRecords(t, model, sender.recordsForTable(tableName))
	assertIntegrationRowsExactly(t, model, expected)

	idle, _ := runIntegrationSync(t, psc, tableName, columns, state)
	assertIntegrationRecordCount(t, idle.recordsForTable(tableName), 0)
}
