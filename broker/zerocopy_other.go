//go:build !linux

package broker

import (
	"net"
	"os"
)

// sendFileRange on non-Linux platforms falls back to a regular buffered
// copy. sendfile(2) equivalents exist on other platforms (e.g. macOS's
// sendfile has a different signature, Windows has TransmitFile) but are
// out of scope for this project — Conduit targets Linux deployment, and
// this fallback exists purely so `go build`/`go test` succeed everywhere
// during development.
func sendFileRange(conn net.Conn, f *os.File, offset int64, length int64) error {
	return sendFileRangeFallback(conn, f, offset, length)
}
