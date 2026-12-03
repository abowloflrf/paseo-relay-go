package relay

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	closeWriteWait = 5 * time.Second
	closeGrace     = 5 * time.Second
	// shutdownWriteWait bounds the close frame of a relay that is going away.
	// A peer that still reads takes the frame at once; one that stopped reading
	// is dropped rather than holding up the exit.
	shutdownWriteWait = time.Second
)

var errSocketClosing = errors.New("relay: connection is closing")

// socket is one upgraded connection with serialized writes and a close that
// any goroutine may start any number of times.
type socket struct {
	ws           *websocket.Conn
	writeTimeout time.Duration

	// writeMu serializes data messages; gorilla allows one data writer and
	// panics on a best-effort detection of more.
	writeMu sync.Mutex

	// closing refuses further data messages once a close frame is on its way.
	closing atomic.Bool
	closed  sync.Once
}

func newSocket(ws *websocket.Conn, writeTimeout time.Duration) *socket {
	return &socket{ws: ws, writeTimeout: writeTimeout}
}

// write sends one data message. It blocks until the message is handed to the
// network, which turns a slow receiving endpoint into backpressure on the
// sending endpoint instead of a queue inside the relay. The per-message
// deadline bounds the time a stalled endpoint can hold up its sender.
func (s *socket) write(messageType int, data []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closing.Load() {
		return errSocketClosing
	}
	if err := s.ws.SetWriteDeadline(time.Now().Add(s.writeTimeout)); err != nil {
		return err
	}
	return s.ws.WriteMessage(messageType, data)
}

// beginClose marks the connection closing and reports whether the caller is
// the one to send its close frame.
func (s *socket) beginClose() bool {
	return s.closing.CompareAndSwap(false, true)
}

// closeWith sends a close frame and gives the peer closeGrace to finish the
// close handshake before the connection is dropped.
func (s *socket) closeWith(code int, reason string) {
	if !s.beginClose() {
		return
	}
	// A data write blocked on a slow peer holds the connection's write lock
	// until closeNow interrupts it, so the frame is sent without waiting.
	go s.sendClose(code, reason, closeWriteWait)
	time.AfterFunc(closeGrace, s.closeNow)
}

// sendClose writes one close frame and waits at most wait for the connection
// to take it.
func (s *socket) sendClose(code int, reason string, wait time.Duration) {
	_ = s.ws.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(code, reason),
		time.Now().Add(wait),
	)
}

// closeNow drops the connection without a close frame.
func (s *socket) closeNow() {
	s.closed.Do(func() {
		s.closing.Store(true)
		_ = s.ws.Close()
	})
}

// read hands every data message to handle until the peer closes, a read fails,
// or handle returns an error. The error is what ended the loop.
func (s *socket) read(limit int64, handle func(messageType int, data []byte) error) error {
	s.ws.SetReadLimit(limit)
	for {
		messageType, data, err := s.ws.ReadMessage()
		if err != nil {
			return err
		}
		if err := handle(messageType, data); err != nil {
			return err
		}
	}
}

// finish ends a socket whose read loop returned err. A peer that sent a close
// frame already got the echo. For every other failure it gets a close frame
// now, so it reconnects on a code instead of on a dropped connection.
func (s *socket) finish(err error) {
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		s.closeNow()
		return
	}
	// A frame over the read limit or a protocol error already produced its
	// own close frame; this one is refused and only the grace period applies.
	s.closeWith(websocket.CloseInternalServerErr, reasonConnectionFailed)
}

// describeReadError renders the error that ended a read loop for logs.
func describeReadError(err error) string {
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		return fmt.Sprintf("close %d %s", closeErr.Code, closeErr.Text)
	}
	return err.Error()
}
