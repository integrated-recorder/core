//go:build linux || darwin

package acquire

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	streamFDHandshakeTimeout = 5 * time.Second
	streamFDOfferLifetime    = 2 * time.Minute
)

var (
	errStreamFD       = errors.New("stream descriptor transfer failed")
	streamFDDirectory = regexp.MustCompile(`^ir-stream-fd-[0-9]+$`)
)

// streamSocketPair returns two independently owned, close-on-exec stream
// endpoints. Go's network poller supplies blocking net.Conn semantics.
func streamSocketPair() (*net.UnixConn, *net.UnixConn, error) {
	// ForkLock protects the socketpair/close-on-exec sequence on Darwin too.
	syscall.ForkLock.RLock()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.CloseOnExec(fds[0])
		unix.CloseOnExec(fds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, nil, errStreamFD
	}
	a, err := streamUnixConnFromFD(fds[0])
	if err != nil {
		_ = unix.Close(fds[1])
		return nil, nil, errStreamFD
	}
	b, err := streamUnixConnFromFD(fds[1])
	if err != nil {
		_ = a.Close()
		return nil, nil, errStreamFD
	}
	return a, b, nil
}

// streamUnixConnFromFD takes ownership of fd even on failure.
func streamUnixConnFromFD(fd int) (*net.UnixConn, error) {
	unix.CloseOnExec(fd)
	kind, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil || kind != unix.SOCK_STREAM {
		_ = unix.Close(fd)
		return nil, errStreamFD
	}
	addr, err := unix.Getsockname(fd)
	if _, ok := addr.(*unix.SockaddrUnix); err != nil || !ok {
		_ = unix.Close(fd)
		return nil, errStreamFD
	}
	file := os.NewFile(uintptr(fd), "stream")
	if file == nil {
		_ = unix.Close(fd)
		return nil, errStreamFD
	}
	conn, err := net.FileConn(file)
	_ = file.Close()
	if err != nil {
		return nil, errStreamFD
	}
	result, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		return nil, errStreamFD
	}
	return result, nil
}

// streamFDOffer owns only the temporary listener and its control connection.
// The caller retains ownership of the original stream endpoint throughout.
type streamFDOffer struct {
	mu         sync.Mutex
	original   *net.UnixConn
	listener   *net.UnixListener
	pending    *net.UnixConn
	control    *net.UnixConn
	dir        string
	ready      chan struct{}
	done       chan struct{}
	closed     bool
	committing bool
}

func offerStreamFD(conn *net.UnixConn) (*streamFDOffer, string, error) {
	if conn == nil {
		return nil, "", errStreamFD
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, "", errStreamFD
	}
	dir, err := os.MkdirTemp("", "ir-stream-fd-")
	if err != nil {
		return nil, "", errStreamFD
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "socket"), Net: "unix"})
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, "", errStreamFD
	}
	// Never let the listener unlink a replacement path on close.
	listener.SetUnlinkOnClose(false)
	o := &streamFDOffer{original: conn, listener: listener, dir: dir, ready: make(chan struct{}), done: make(chan struct{})}
	// Expire only the rendezvous. A timer closing the entire offer could
	// race a successful handshake and strand a new durable owner.
	if err := listener.SetDeadline(time.Now().Add(streamFDOfferLifetime)); err != nil {
		_ = o.Close()
		return nil, "", errStreamFD
	}
	go o.serve(nonce)
	return o, filepath.Base(dir) + "/" + hex.EncodeToString(nonce[:]), nil
}

func (o *streamFDOffer) serve(nonce [32]byte) {
	for {
		control, err := o.listener.AcceptUnix()
		if err != nil {
			_ = o.Close()
			return
		}
		o.mu.Lock()
		if o.closed {
			o.mu.Unlock()
			_ = control.Close()
			return
		}
		o.pending = control
		o.mu.Unlock()
		_ = control.SetDeadline(time.Now().Add(streamFDHandshakeTimeout))
		var supplied [32]byte
		_, err = io.ReadFull(control, supplied[:])
		if err == nil && subtle.ConstantTimeCompare(supplied[:], nonce[:]) == 1 {
			raw, rawErr := o.original.SyscallConn()
			if rawErr == nil {
				var sendErr error
				rawErr = raw.Control(func(fd uintptr) {
					n, oobn, writeErr := control.WriteMsgUnix([]byte{'F'}, unix.UnixRights(int(fd)), nil)
					if writeErr != nil || n != 1 || oobn == 0 {
						sendErr = errStreamFD
					}
				})
				if rawErr == nil && sendErr == nil {
					o.mu.Lock()
					if !o.closed {
						// After authentication the parked writer owns cleanup.
						// Its cutoff timer may expire while a committed target
						// is waiting for a retried Host acknowledgment.
						o.pending = nil
						o.control = control
						close(o.ready)
						o.mu.Unlock()
						_ = o.listener.Close()
						return
					}
					o.mu.Unlock()
				}
			}
		}
		_ = control.Close()
		o.mu.Lock()
		if o.pending == control {
			o.pending = nil
		}
		closed := o.closed
		o.mu.Unlock()
		if closed {
			return
		}
	}
}

// Commit signals the receiver after the caller has completed the ownership
// compare-and-swap. It never closes the original stream endpoint.
func (o *streamFDOffer) Commit() error {
	if o == nil {
		return errStreamFD
	}
	timer := time.NewTimer(streamFDHandshakeTimeout)
	defer timer.Stop()
	select {
	case <-o.ready:
	case <-o.done:
		return errStreamFD
	case <-timer.C:
		_ = o.Close()
		return errStreamFD
	}
	o.mu.Lock()
	if o.closed || o.committing || o.control == nil {
		o.mu.Unlock()
		return errStreamFD
	}
	o.committing = true
	control := o.control
	o.mu.Unlock()
	_ = control.SetWriteDeadline(time.Now().Add(streamFDHandshakeTimeout))
	n, err := control.Write([]byte{'C'})
	_ = o.Close()
	if err != nil || n != 1 {
		return errStreamFD
	}
	return nil
}

// Close aborts an uncommitted offer and releases its temporary resources.
func (o *streamFDOffer) Close() error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	o.closed = true
	close(o.done)
	listener, pending, control, dir := o.listener, o.pending, o.control, o.dir
	o.mu.Unlock()
	if listener != nil {
		_ = listener.Close()
	}
	if pending != nil {
		_ = pending.Close()
	}
	if control != nil {
		_ = control.Close()
	}
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	return nil
}

// streamFDReceive owns a duplicate endpoint and a separate commit channel.
// The caller must wait for AwaitCommit before reading from Conn.
type streamFDReceive struct {
	mu      sync.Mutex
	conn    *net.UnixConn
	control *net.UnixConn
	waiting bool
	closed  bool
}

func receiveStreamFD(ctx context.Context, ticket string) (*streamFDReceive, error) {
	if ctx == nil || ctx.Err() != nil || len(ticket) > 128 {
		return nil, errStreamFD
	}
	parts := strings.Split(ticket, "/")
	if len(parts) != 2 || !streamFDDirectory.MatchString(parts[0]) || len(parts[1]) != 64 {
		return nil, errStreamFD
	}
	nonce, err := hex.DecodeString(parts[1])
	if err != nil || hex.EncodeToString(nonce) != parts[1] {
		return nil, errStreamFD
	}
	dir := filepath.Join(os.TempDir(), parts[0])
	if !privateStreamFDPath(dir, true) || !privateStreamFDPath(filepath.Join(dir, "socket"), false) {
		return nil, errStreamFD
	}
	dialCtx, cancel := context.WithTimeout(ctx, streamFDHandshakeTimeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "unix", filepath.Join(dir, "socket"))
	if err != nil {
		return nil, errStreamFD
	}
	control, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		return nil, errStreamFD
	}
	stop := context.AfterFunc(dialCtx, func() { _ = control.Close() })
	defer stop()
	deadline := time.Now().Add(streamFDHandshakeTimeout)
	if d, ok := dialCtx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = control.SetDeadline(deadline)
	if n, err := control.Write(nonce); err != nil || n != len(nonce) {
		_ = control.Close()
		return nil, errStreamFD
	}
	var payload [1]byte
	oob := make([]byte, unix.CmsgSpace(4))
	n, oobn, flags, _, err := control.ReadMsgUnix(payload[:], oob)
	var fds []int
	if oobn > 0 {
		messages, parseErr := unix.ParseSocketControlMessage(oob[:oobn])
		if parseErr != nil {
			err = errStreamFD
		}
		for _, message := range messages {
			if message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_RIGHTS {
				received, parseErr := unix.ParseUnixRights(&message)
				if parseErr != nil {
					err = errStreamFD
				}
				fds = append(fds, received...)
			}
		}
	}
	if err != nil || n != 1 || payload[0] != 'F' || flags&unix.MSG_CTRUNC != 0 || len(fds) != 1 {
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
		_ = control.Close()
		return nil, errStreamFD
	}
	stream, err := streamUnixConnFromFD(fds[0])
	if err != nil {
		_ = control.Close()
		return nil, errStreamFD
	}
	if !stop() || dialCtx.Err() != nil {
		_ = stream.Close()
		_ = control.Close()
		return nil, errStreamFD
	}
	_ = control.SetDeadline(time.Time{})
	return &streamFDReceive{conn: stream, control: control}, nil
}

func privateStreamFDPath(path string, directory bool) bool {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		return false
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(stat.Uid) != os.Geteuid() {
		return false
	}
	if directory {
		return info.IsDir() && info.Mode().Perm() == 0700
	}
	return info.Mode()&os.ModeSocket != 0
}

func (r *streamFDReceive) Conn() *net.UnixConn {
	if r == nil {
		return nil
	}
	return r.conn
}

// AwaitCommit waits for a positive signal. On failure it closes the duplicate
// so an aborted target cannot accidentally consume bytes.
func (r *streamFDReceive) AwaitCommit(ctx context.Context) error {
	if r == nil || ctx == nil || ctx.Err() != nil {
		if r != nil {
			_ = r.Close()
		}
		return errStreamFD
	}
	r.mu.Lock()
	if r.closed || r.waiting {
		r.mu.Unlock()
		return errStreamFD
	}
	r.waiting = true
	control := r.control
	r.mu.Unlock()
	// A successfully activated target may still be waiting for the Host
	// to retry source retirement. Only commit, explicit abort/peer close
	// or the worker's own cancellation can settle that decision.
	stop := context.AfterFunc(ctx, func() { _ = control.Close() })
	if deadline, ok := ctx.Deadline(); ok {
		_ = control.SetReadDeadline(deadline)
	}
	var signal [1]byte
	_, err := io.ReadFull(control, signal[:])
	stop()
	_ = control.Close()
	if err != nil || signal[0] != 'C' || ctx.Err() != nil {
		_ = r.Close()
		return errStreamFD
	}
	return nil
}

func (r *streamFDReceive) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	conn, control := r.conn, r.control
	r.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	if control != nil {
		_ = control.Close()
	}
	return nil
}
