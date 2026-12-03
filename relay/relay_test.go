package relay

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// readTimeout bounds every wait in a test.
const readTimeout = 10 * time.Second

var connectionIDPattern = regexp.MustCompile("^conn_[0-9a-f]{16}$")

// testRelay is a relay served by a real HTTP server.
type testRelay struct {
	*Relay
	base string // scheme, host and port in front of /ws
}

func startRelay(t *testing.T, config Config) *testRelay {
	t.Helper()
	return startRelayWithHandler(t, config, func(handler http.Handler) http.Handler { return handler })
}

func startRelayWithHandler(t *testing.T, config Config, wrap func(http.Handler) http.Handler) *testRelay {
	t.Helper()
	if config.Logger == nil {
		config.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	relay := New(config)
	server := httptest.NewServer(wrap(relay.Handler()))
	// Cleanup runs last first: endpoints are told before the listener goes.
	t.Cleanup(server.Close)
	t.Cleanup(relay.Close)
	return &testRelay{Relay: relay, base: "ws" + strings.TrimPrefix(server.URL, "http")}
}

// stalledWriter routes the selected WebSocket's post-upgrade writes into an
// unread net.Pipe. The pipe waits for the relay's actual write deadline,
// independently of the operating system's TCP buffer size.
type stalledWriter struct {
	http.ResponseWriter
	pipe net.Conn
}

func (w stalledWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buf, err := w.ResponseWriter.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	return &stalledConn{Conn: conn, pipe: w.pipe}, buf, nil
}

type stalledConn struct {
	net.Conn
	pipe     net.Conn
	upgraded bool
}

func (c *stalledConn) Write(data []byte) (int, error) {
	if !c.upgraded {
		c.upgraded = true
		return c.Conn.Write(data)
	}
	return c.pipe.Write(data)
}

func (c *stalledConn) SetWriteDeadline(deadline time.Time) error {
	if err := c.Conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return c.pipe.SetWriteDeadline(deadline)
}

func (c *stalledConn) Close() error {
	c.pipe.Close()
	return c.Conn.Close()
}

func TestWriteDeadlineDetachesOnlyStalledPair(t *testing.T) {
	for _, direction := range []string{"to daemon", "to client", "buffer replay"} {
		t.Run(direction, func(t *testing.T) {
			const serverID = "srv_a"
			pipe, unread := net.Pipe()
			t.Cleanup(func() { unread.Close() })
			t.Cleanup(func() { pipe.Close() })
			tr := startRelayWithHandler(t, Config{WriteTimeout: 100 * time.Millisecond}, func(handler http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Has("stallWrite") {
						w = stalledWriter{ResponseWriter: w, pipe: pipe}
					}
					handler.ServeHTTP(w, r)
				})
			})
			control, siblingClient, siblingData, siblingID := tr.connectPair(t, serverID)

			clientParams := map[string]string{"role": roleClient, "serverId": serverID}
			if direction == "to client" {
				clientParams["stallWrite"] = "true"
			}
			client := tr.dial(t, clientParams)
			id := expectEvent(t, control, "connected").ConnectionID

			payload := []byte("frame")
			if direction == "buffer replay" {
				send(t, client, websocket.BinaryMessage, payload)
				tr.waitForBuffered(t, serverID, id, 1)
			}
			dataParams := map[string]string{"role": roleServer, "serverId": serverID, "connectionId": id}
			if direction != "to client" {
				dataParams["stallWrite"] = "true"
			}
			data := tr.dial(t, dataParams)

			switch direction {
			case "to daemon":
				send(t, data, websocket.BinaryMessage, payload)
				expectMessage(t, client, websocket.BinaryMessage, payload)
				send(t, client, websocket.BinaryMessage, payload)
			case "to client":
				send(t, data, websocket.BinaryMessage, payload)
			}

			if got := expectEvent(t, control, "disconnected").ConnectionID; got != id {
				t.Fatalf("disconnected %q, want stalled pair %q", got, id)
			}
			if direction == "to client" {
				expectClose(t, client, websocket.CloseAbnormalClosure, "unexpected EOF")
				expectClose(t, data, websocket.CloseInternalServerErr, reasonConnectionFailed)
			} else {
				expectClose(t, data, websocket.CloseAbnormalClosure, "unexpected EOF")
				expectClose(t, client, websocket.CloseServiceRestart, reasonServerDisconnected)
			}
			send(t, siblingClient, websocket.BinaryMessage, payload)
			expectMessage(t, siblingData, websocket.BinaryMessage, payload)
			send(t, siblingData, websocket.BinaryMessage, payload)
			expectMessage(t, siblingClient, websocket.BinaryMessage, payload)
			siblingData.Close()
			if got := expectEvent(t, control, "disconnected").ConnectionID; got != siblingID {
				t.Fatalf("disconnected %q, want sibling pair %q", got, siblingID)
			}
		})
	}
}

// httpURL is the relay's origin over HTTP, for the routes that are not the
// upgrade.
func (tr *testRelay) httpURL(path string) string {
	return "http" + strings.TrimPrefix(tr.base, "ws") + path
}

type received struct {
	messageType int
	data        []byte
	err         error
}

// conn is a test-side connection with a background reader. gorilla fails a
// connection for good once a read hits a deadline, so waiting for traffic, and
// waiting for the absence of it, both happen on the reader's channel instead
// of on the socket.
type conn struct {
	*websocket.Conn
	incoming chan received
	done     chan struct{}
}

func (tr *testRelay) dialRaw(t *testing.T, params map[string]string) *websocket.Conn {
	t.Helper()
	query := url.Values{"v": {protocolVersion}}
	for key, value := range params {
		query.Set(key, value)
	}
	ws, _, err := websocket.DefaultDialer.Dial(tr.base+"/ws?"+query.Encode(), nil)
	if err != nil {
		t.Fatalf("dial %v: %v", params, err)
	}
	return ws
}

// dialWriter dials a connection the test reads by hand.
func (tr *testRelay) dialWriter(t *testing.T, params map[string]string) *websocket.Conn {
	t.Helper()
	ws := tr.dialRaw(t, params)
	t.Cleanup(func() { ws.Close() })
	return ws
}

func (tr *testRelay) dial(t *testing.T, params map[string]string) *conn {
	t.Helper()
	ws := tr.dialRaw(t, params)
	c := &conn{Conn: ws, incoming: make(chan received), done: make(chan struct{})}
	go func() {
		for {
			messageType, data, err := ws.ReadMessage()
			select {
			case c.incoming <- received{messageType: messageType, data: data, err: err}:
			case <-c.done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(c.done)
		ws.Close()
	})
	return c
}

func (tr *testRelay) dialControl(t *testing.T, serverID string) *conn {
	t.Helper()
	return tr.dial(t, map[string]string{"role": roleServer, "serverId": serverID})
}

func (tr *testRelay) dialData(t *testing.T, serverID, connectionID string) *conn {
	t.Helper()
	return tr.dial(t, map[string]string{
		"role":         roleServer,
		"serverId":     serverID,
		"connectionId": connectionID,
	})
}

func (tr *testRelay) dialClient(t *testing.T, serverID string) *conn {
	t.Helper()
	return tr.dial(t, map[string]string{"role": roleClient, "serverId": serverID})
}

// connectPair dials a daemon control socket, one client, and the data socket
// the daemon opens for it, and returns the relay-assigned connection id. No
// control notification is left unread.
func (tr *testRelay) connectPair(t *testing.T, serverID string) (control, client, data *conn, id string) {
	t.Helper()
	control = tr.dialControl(t, serverID)
	expectEvent(t, control, "sync")
	client = tr.dialClient(t, serverID)
	id = expectEvent(t, control, "connected").ConnectionID
	data = tr.dialData(t, serverID, id)
	return control, client, data, id
}

type controlEvent struct {
	Type          string   `json:"type"`
	ConnectionID  string   `json:"connectionId"`
	ConnectionIDs []string `json:"connectionIds"`
}

// next waits for whatever the connection delivers next.
func next(t *testing.T, c *conn, what string) received {
	t.Helper()
	select {
	case r := <-c.incoming:
		return r
	case <-time.After(readTimeout):
		t.Fatalf("waiting for %s: nothing arrived", what)
		return received{}
	}
}

func writeMessage(c *conn, messageType int, data []byte) error {
	c.SetWriteDeadline(time.Now().Add(readTimeout))
	return c.WriteMessage(messageType, data)
}

func send(t *testing.T, c *conn, messageType int, data []byte) {
	t.Helper()
	if err := writeMessage(c, messageType, data); err != nil {
		t.Fatalf("send a %d-byte message: %v", len(data), err)
	}
}

func receiveMessage(c *conn, messageType int, data []byte) error {
	select {
	case r := <-c.incoming:
		if r.err != nil {
			return fmt.Errorf("waiting for a %d-byte message: %w", len(data), r.err)
		}
		if r.messageType != messageType || !bytes.Equal(r.data, data) {
			return fmt.Errorf("got %d bytes of type %d, want %d bytes of type %d",
				len(r.data), r.messageType, len(data), messageType)
		}
		return nil
	case <-time.After(readTimeout):
		return fmt.Errorf("waiting for a %d-byte message: nothing arrived", len(data))
	}
}

func expectMessage(t *testing.T, c *conn, messageType int, data []byte) {
	t.Helper()
	if err := receiveMessage(c, messageType, data); err != nil {
		t.Fatal(err)
	}
}

// expectEvent reads the next control notification and checks its type.
func expectEvent(t *testing.T, control *conn, typ string) controlEvent {
	t.Helper()
	r := next(t, control, fmt.Sprintf("a %q event", typ))
	if r.err != nil {
		t.Fatalf("waiting for a %q event: %v", typ, r.err)
	}
	var event controlEvent
	if err := json.Unmarshal(r.data, &event); err != nil {
		t.Fatalf("control message is not JSON %q: %v", r.data, err)
	}
	if event.Type != typ {
		t.Fatalf("got a %q event %s, want %q", event.Type, r.data, typ)
	}
	return event
}

// expectClose reads past whatever is still in flight and checks how the relay
// closed the connection.
func expectClose(t *testing.T, c *conn, code int, reason string) {
	t.Helper()
	what := fmt.Sprintf("close %d %q", code, reason)
	for {
		r := next(t, c, what)
		if r.err == nil {
			continue
		}
		closeErr, ok := r.err.(*websocket.CloseError)
		if !ok {
			t.Fatalf("expected %s, got %v", what, r.err)
		}
		if closeErr.Code != code || closeErr.Text != reason {
			t.Fatalf("expected %s, got close %d %q", what, closeErr.Code, closeErr.Text)
		}
		return
	}
}

// expectSilent checks that nothing reaches a connection for the whole wait:
// no message, and no close either.
func expectSilent(t *testing.T, c *conn, wait time.Duration) {
	t.Helper()
	select {
	case r := <-c.incoming:
		if r.err != nil {
			t.Fatalf("connection ended early: %v", r.err)
		}
		t.Fatalf("connection got %s, want silence", r.data)
	case <-time.After(wait):
	}
}

func (tr *testRelay) waitForBuffered(t *testing.T, serverID, connectionID string, want int) {
	t.Helper()
	for deadline := time.Now().Add(readTimeout); ; time.Sleep(5 * time.Millisecond) {
		tr.mu.Lock()
		got := 0
		if ses := tr.sessions[serverID]; ses != nil {
			if p := ses.pairs[connectionID]; p != nil {
				got = len(p.buffered)
			}
		}
		tr.mu.Unlock()
		if got >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("connection %s holds %d frames, want %d", connectionID, got, want)
		}
	}
}

func (tr *testRelay) waitForSessions(t *testing.T, want int) {
	t.Helper()
	for deadline := time.Now().Add(readTimeout); ; time.Sleep(5 * time.Millisecond) {
		tr.mu.Lock()
		got := len(tr.sessions)
		tr.mu.Unlock()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("relay holds %d sessions, want %d", got, want)
		}
	}
}

func TestRejectsInvalidUpgradeRequests(t *testing.T) {
	tr := startRelay(t, Config{})

	tests := map[string]string{
		"missing serverId":         "role=server&v=2",
		"missing role":             "serverId=srv_a&v=2",
		"unknown role":             "role=daemon&serverId=srv_a&v=2",
		"missing protocol version": "role=server&serverId=srv_a",
		"legacy protocol version":  "role=server&serverId=srv_a&v=1",
		"unknown protocol version": "role=server&serverId=srv_a&v=3",
	}
	for name, query := range tests {
		t.Run(name, func(t *testing.T) {
			_, response, err := websocket.DefaultDialer.Dial(tr.base+"/ws?"+query, nil)
			if err == nil {
				t.Fatal("expected the upgrade to be rejected")
			}
			if response == nil || response.StatusCode != http.StatusBadRequest {
				t.Fatalf("expected 400, got %v", response)
			}
		})
	}
}

func TestServesHealth(t *testing.T) {
	tr := startRelay(t, Config{})
	response, err := http.Get(tr.httpURL("/health"))
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != `{"status":"ok"}` {
		t.Fatalf("got %d %q", response.StatusCode, body)
	}
}

func TestLogsARejectedUpgradeAtDebugLevel(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	tr := startRelay(t, Config{Logger: logger})

	// A plain HTTP request passes the routing checks and fails the upgrade.
	response, err := http.Get(tr.httpURL("/ws?serverId=srv_a&role=server&v=2"))
	if err != nil {
		t.Fatalf("GET /ws: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("got %d, want %d", response.StatusCode, http.StatusBadRequest)
	}

	// The refusal is the client's doing, so it stays out of the Info log, but
	// -debug has to say why a connection never arrived.
	if !strings.Contains(logs.String(), "level=DEBUG msg=relay_upgrade_failed err=") {
		t.Fatalf("the rejected upgrade was not logged:\n%s", &logs)
	}
}

func TestNewRequiresALogger(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("New accepted a nil Logger")
		}
	}()
	New(Config{})
}

func TestControlSocketReceivesSyncAndConnectionEvents(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")

	// A daemon that connects before any client gets an empty list.
	if got := expectEvent(t, control, "sync").ConnectionIDs; got == nil || len(got) != 0 {
		t.Fatalf("initial sync lists %v, want an empty list", got)
	}

	tr.dialClient(t, "srv_a")
	connected := expectEvent(t, control, "connected")
	if !connectionIDPattern.MatchString(connected.ConnectionID) {
		t.Fatalf("connection id %q does not look relay-assigned", connected.ConnectionID)
	}
	data := tr.dialData(t, "srv_a", connected.ConnectionID)

	data.Close()
	if got := expectEvent(t, control, "disconnected").ConnectionID; got != connected.ConnectionID {
		t.Fatalf("disconnected %q, want %q", got, connected.ConnectionID)
	}
}

func TestAcceptsADataSocketForAnUnknownConnection(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")

	// The daemon dials from a notification that can race the client leaving.
	orphan := tr.dialData(t, "srv_a", "conn_orphan")
	send(t, orphan, websocket.TextMessage, []byte("nobody to deliver to"))

	orphan.Close()
	if got := expectEvent(t, control, "disconnected").ConnectionID; got != "conn_orphan" {
		t.Fatalf("disconnected %q, want conn_orphan", got)
	}
}

func TestKeepsServerIdsSeparate(t *testing.T) {
	tr := startRelay(t, Config{})
	other := tr.dialControl(t, "srv_other")
	expectEvent(t, other, "sync")
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")

	client := tr.dialClient(t, "srv_other")
	// A client of another daemon is no business of this daemon.
	expectSilent(t, control, 100*time.Millisecond)
	connected := expectEvent(t, other, "connected")

	// The same connectionId under another serverId is a different connection.
	stranger := tr.dialData(t, "srv_a", connected.ConnectionID)
	send(t, stranger, websocket.TextMessage, []byte("wrong daemon"))
	expectSilent(t, client, 100*time.Millisecond)
}
