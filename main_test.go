//go:build !windows

package main

import (
	"encoding/json"
	"errors"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// readTimeout bounds every wait in a test.
const readTimeout = 10 * time.Second

// TestSigtermClosesEveryConnectionBeforeTheProcessExits runs the binary rather
// than relay.Close in-process: the close frames only count once they are on
// the wire before the process leaves.
func TestSigtermClosesEveryConnectionBeforeTheProcessExits(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "paseo-relay")
	build := exec.Command("go", "build", "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the relay: %v\n%s", err, out)
	}

	logs := &relayLogs{listening: make(chan string, 1)}
	relay := exec.Command(binary, "-addr", "127.0.0.1:0")
	relay.Stderr = logs
	if err := relay.Start(); err != nil {
		t.Fatalf("start the relay: %v", err)
	}
	t.Cleanup(func() { _ = relay.Process.Kill() })

	var addr string
	select {
	case addr = <-logs.listening:
	case <-time.After(readTimeout):
		t.Fatalf("the relay did not start:\n%s", logs)
	}

	// One daemon control socket and the clients it is told about. Every
	// connection has to be registered before the signal, or Close has nothing
	// to close.
	const clients = 16
	control := dialRelay(t, addr, url.Values{"role": {"server"}, "serverId": {"srv_a"}})
	sockets := []*websocket.Conn{control}
	for range clients {
		sockets = append(sockets, dialRelay(t, addr, url.Values{"role": {"client"}, "serverId": {"srv_a"}}))
	}
	expectControlEvent(t, control, "sync")
	for range clients {
		expectControlEvent(t, control, "connected")
	}

	if err := relay.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	for _, socket := range sockets {
		socket.SetReadDeadline(time.Now().Add(readTimeout))
		_, _, err := socket.ReadMessage()
		var closeErr *websocket.CloseError
		if !errors.As(err, &closeErr) || closeErr.Code != websocket.CloseGoingAway || closeErr.Text != "Relay shutting down" {
			t.Errorf("the endpoint got %v, want close 1001 %q", err, "Relay shutting down")
		}
		socket.Close()
	}

	exited := make(chan error, 1)
	go func() { exited <- relay.Wait() }()
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("the relay exited with %v, want status 0\n%s", err, logs)
		}
	case <-time.After(readTimeout):
		t.Fatalf("the relay did not exit after SIGTERM\n%s", logs)
	}
}

// relayLogs keeps what the relay prints and reports the address it listens on.
type relayLogs struct {
	mu        sync.Mutex
	lines     []string
	listening chan string
}

func (l *relayLogs) Write(p []byte) (int, error) {
	line := string(p)
	if strings.Contains(line, "paseo relay listening") {
		_, addr, _ := strings.Cut(line, "addr=")
		l.listening <- strings.TrimSpace(addr)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
	return len(p), nil
}

func (l *relayLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "")
}

func dialRelay(t *testing.T, addr string, params url.Values) *websocket.Conn {
	t.Helper()
	params.Set("v", "2")
	socket, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws?"+params.Encode(), nil)
	if err != nil {
		t.Fatalf("dial the relay with %v: %v", params, err)
	}
	return socket
}

// expectControlEvent reads the next control notification and checks its type.
func expectControlEvent(t *testing.T, control *websocket.Conn, typ string) {
	t.Helper()
	control.SetReadDeadline(time.Now().Add(readTimeout))
	_, data, err := control.ReadMessage()
	if err != nil {
		t.Fatalf("waiting for a %q event: %v", typ, err)
	}
	var event struct{ Type string }
	if err := json.Unmarshal(data, &event); err != nil || event.Type != typ {
		t.Fatalf("got %s, want a %q event", data, typ)
	}
}
