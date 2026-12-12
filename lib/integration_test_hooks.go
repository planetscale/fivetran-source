//go:build integration

package lib

import "time"

func SetCursorCheckpointPolicyForIntegrationTest(rows int, interval time.Duration) func() {
	previousRows := cursorCheckpointRows
	previousInterval := cursorCheckpointInterval

	cursorCheckpointRows = rows
	cursorCheckpointInterval = interval

	return func() {
		cursorCheckpointRows = previousRows
		cursorCheckpointInterval = previousInterval
	}
}

// SetVTGateProxyForIntegrationTest makes the VStream connections to vtgate go
// through the TCP proxy at addr (host:port), which forwards them to the
// source's host. TLS still verifies the source's host. It returns a function
// that restores direct connections.
func SetVTGateProxyForIntegrationTest(addr string) func() {
	previous := vtgateProxyAddr
	vtgateProxyAddr = addr
	return func() { vtgateProxyAddr = previous }
}
