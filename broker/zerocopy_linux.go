//go:build linux

package broker

import (
	"fmt"
	"net"
	"os"
	"syscall"
)

// sendFileRange streams length bytes starting at offset from f directly to
// conn using the sendfile(2) syscall: the data goes straight from the
// kernel's page cache for f to the socket buffer, without ever being
// copied into this process's user-space memory. This is the same
// technique io.Copy uses automatically when copying *os.File -> *net.TCPConn
// on Linux; we call it explicitly here because we need to send a specific
// byte sub-range of the file, not the whole thing.
func sendFileRange(conn net.Conn, f *os.File, offset int64, length int64) error {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return sendFileRangeFallback(conn, f, offset, length)
	}

	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		return err
	}

	srcFD := int(f.Fd())
	remaining := length
	pos := offset

	var sendErr error
	ctrlErr := rawConn.Write(func(dstFD uintptr) bool {
		for remaining > 0 {
			n, err := syscall.Sendfile(int(dstFD), srcFD, &pos, int(remaining))
			if n > 0 {
				remaining -= int64(n)
			}
			if err != nil {
				if err == syscall.EAGAIN {
					// Socket buffer full; return false to have the runtime
					// poller wait for writability and retry this callback.
					return false
				}
				sendErr = fmt.Errorf("sendfile: %w", err)
				return true
			}
			if n == 0 && remaining > 0 {
				// Shouldn't normally happen, but avoid a busy loop if it does.
				return false
			}
		}
		return true
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	return sendErr
}
