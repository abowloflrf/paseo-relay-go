package relay

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestRelaysAMessageAtTheProtocolLimit(t *testing.T) {
	tr := startRelay(t, Config{})
	_, client, data, _ := tr.connectPair(t, "srv_a")

	upload := make([]byte, protocolMaxMessageBytes)
	for i := range upload {
		upload[i] = byte(i * 7)
	}
	send(t, client, websocket.BinaryMessage, upload)
	expectMessage(t, data, websocket.BinaryMessage, upload)

	// Text records are base64 and stay valid UTF-8 at any size.
	download := []byte(strings.Repeat("A", protocolMaxMessageBytes))
	send(t, data, websocket.TextMessage, download)
	expectMessage(t, client, websocket.TextMessage, download)
}

func TestRejectsAMessageOverTheProtocolLimit(t *testing.T) {
	tr := startRelay(t, Config{})
	control, client, data, id := tr.connectPair(t, "srv_a")

	// The client has to read the close frame while it is still writing the
	// message the relay refuses to receive.
	oversized := make([]byte, messageReadLimit+1)
	go func() { _ = client.WriteMessage(websocket.BinaryMessage, oversized) }()

	expectClose(t, client, websocket.CloseMessageTooBig, "")
	expectClose(t, data, websocket.CloseGoingAway, reasonClientDisconnected)
	if got := expectEvent(t, control, "disconnected").ConnectionID; got != id {
		t.Fatalf("disconnected %q, want %q", got, id)
	}
}

func TestClosesAClientThatOverflowsTheBuffer(t *testing.T) {
	tests := []struct {
		name  string
		count int
		size  int
	}{
		// One frame more than maxBufferedFrames.
		{"too many frames", maxBufferedFrames + 1, 1},
		// Five frames of 2 MiB run past maxBufferedBytes.
		{"too many bytes", 5, 2 << 20},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tr := startRelay(t, Config{})
			control := tr.dialControl(t, "srv_a")
			expectEvent(t, control, "sync")
			client := tr.dialClient(t, "srv_a")
			id := expectEvent(t, control, "connected").ConnectionID

			for range test.count {
				// The relay closes the client at the frame that overflows.
				_ = writeMessage(client, websocket.TextMessage, make([]byte, test.size))
			}
			expectClose(t, client, websocket.CloseTryAgainLater, reasonBufferFull)
			if got := expectEvent(t, control, "disconnected").ConnectionID; got != id {
				t.Fatalf("disconnected %q, want %q", got, id)
			}
		})
	}
}

// An impatient relay runs its control checks on a test-friendly clock.
const (
	testNudgeDelay = 200 * time.Millisecond
	testResetDelay = 50 * time.Millisecond

	// controlCheckWindow outlasts both control checks of an impatient relay.
	controlCheckWindow = 2 * (testNudgeDelay + testResetDelay)
)

func startImpatientRelay(t *testing.T) *testRelay {
	t.Helper()
	return startRelay(t, Config{NudgeDelay: testNudgeDelay, ResetDelay: testResetDelay})
}

func TestNudgesAControlSocketThatHasNotAttachedADataSocket(t *testing.T) {
	tr := startImpatientRelay(t)
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")
	client := tr.dialClient(t, "srv_a")
	id := expectEvent(t, control, "connected").ConnectionID

	// No nudge while the daemon still has most of its time to attach.
	expectSilent(t, control, testNudgeDelay/2)

	// A half-open control socket accepts writes the daemon never reads, so
	// the relay repeats the list and then drops the socket.
	nudge := expectEvent(t, control, "sync")
	if !slices.Equal(nudge.ConnectionIDs, []string{id}) {
		t.Fatalf("the nudge lists %v, want %v", nudge.ConnectionIDs, []string{id})
	}
	expectClose(t, control, websocket.CloseInternalServerErr, reasonControlUnresponsive)

	// The client is not affected: a daemon that reconnects is synced again.
	reconnected := tr.dialControl(t, "srv_a")
	if got := expectEvent(t, reconnected, "sync").ConnectionIDs; !slices.Equal(got, []string{id}) {
		t.Fatalf("sync lists %v, want %v", got, []string{id})
	}
	client.Close()
	expectEvent(t, reconnected, "disconnected")
}

func TestLeavesAControlSocketAloneOnceTheDataSocketAttaches(t *testing.T) {
	tr := startImpatientRelay(t)
	control, client, data, id := tr.connectPair(t, "srv_a")

	expectSilent(t, control, controlCheckWindow)

	current := tr.dialControl(t, "srv_a")
	if got := expectEvent(t, current, "sync").ConnectionIDs; !slices.Equal(got, []string{id}) {
		t.Fatalf("sync lists %v, want %v", got, []string{id})
	}
	expectClose(t, control, websocket.ClosePolicyViolation, reasonReplaced)
	expectSilent(t, current, controlCheckWindow)
	send(t, client, websocket.TextMessage, []byte("still routed"))
	expectMessage(t, data, websocket.TextMessage, []byte("still routed"))
}

func TestNudgesAControlSocketThatAttachesAfterTheClient(t *testing.T) {
	tr := startImpatientRelay(t)
	tr.dialClient(t, "srv_a")
	tr.waitForSessions(t, 1)

	control := tr.dialControl(t, "srv_a")
	ids := expectEvent(t, control, "sync").ConnectionIDs
	if len(ids) != 1 {
		t.Fatalf("sync lists %v, want one client", ids)
	}
	if got := expectEvent(t, control, "sync").ConnectionIDs; !slices.Equal(got, ids) {
		t.Fatalf("nudge lists %v, want %v", got, ids)
	}
	expectClose(t, control, websocket.CloseInternalServerErr, reasonControlUnresponsive)
}

func TestNudgesAReplacementControlSocket(t *testing.T) {
	tr := startImpatientRelay(t)
	old := tr.dialControl(t, "srv_a")
	expectEvent(t, old, "sync")
	tr.dialClient(t, "srv_a")
	id := expectEvent(t, old, "connected").ConnectionID
	expectEvent(t, old, "sync")

	// The replacement gets its own nudge before its reset.
	current := tr.dialControl(t, "srv_a")
	if got := expectEvent(t, current, "sync").ConnectionIDs; !slices.Equal(got, []string{id}) {
		t.Fatalf("sync lists %v, want %v", got, []string{id})
	}
	expectClose(t, old, websocket.ClosePolicyViolation, reasonReplaced)
	if got := expectEvent(t, current, "sync").ConnectionIDs; !slices.Equal(got, []string{id}) {
		t.Fatalf("nudge lists %v, want %v", got, []string{id})
	}
	expectClose(t, current, websocket.CloseInternalServerErr, reasonControlUnresponsive)
}

func TestCloseNotifiesEveryEndpoint(t *testing.T) {
	tr := startRelay(t, Config{})
	control, client, data, _ := tr.connectPair(t, "srv_a")

	tr.Relay.Close()
	for _, c := range []*conn{control, client, data} {
		expectClose(t, c, websocket.CloseGoingAway, reasonShutdown)
	}
}

func TestCloseDropsAConnectionThatDoesNotAnswerItsCloseFrame(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")

	// Nothing reads the client and nothing answers on its behalf, so the relay
	// never sees a close handshake from it. The control event says the client
	// is registered; before that, Close has nothing to close.
	client := tr.dialWriter(t, map[string]string{"role": roleClient, "serverId": "srv_a"})
	expectEvent(t, control, "connected")
	client.SetCloseHandler(func(int, string) error { return nil })

	tr.Relay.Close()

	client.SetReadDeadline(time.Now().Add(readTimeout))
	_, _, err := client.ReadMessage()
	closeErr, ok := err.(*websocket.CloseError)
	if !ok || closeErr.Code != websocket.CloseGoingAway || closeErr.Text != reasonShutdown {
		t.Fatalf("the client got %v, want close 1001 %q", err, reasonShutdown)
	}

	// The close frame was the last byte on the connection. A process exits as
	// soon as Close returns, so the connection may not linger for the grace
	// period that a close frame is otherwise given.
	client.UnderlyingConn().SetReadDeadline(time.Now().Add(closeGrace / 2))
	if _, err := client.UnderlyingConn().Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("after the close frame the connection reads %v, want EOF", err)
	}
}

func TestForgetsASessionOnceItIsEmpty(t *testing.T) {
	tr := startRelay(t, Config{})
	control, client, data, _ := tr.connectPair(t, "srv_a")
	waiting := tr.dialClient(t, "srv_a")
	expectEvent(t, control, "connected")
	tr.waitForSessions(t, 1)

	// A routed pair that ends leaves the session to its other connections.
	client.Close()
	data.Close()
	expectEvent(t, control, "disconnected")
	tr.waitForSessions(t, 1)

	// The control socket alone still owns the client waiting for its socket.
	waiting.Close()
	expectEvent(t, control, "disconnected")
	tr.waitForSessions(t, 1)

	control.Close()
	tr.waitForSessions(t, 0)

	// A client that arrives without a daemon leaves nothing behind either.
	alone := tr.dialClient(t, "srv_alone")
	tr.waitForSessions(t, 1)
	alone.Close()
	tr.waitForSessions(t, 0)
}
