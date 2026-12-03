package relay

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// hello is the plaintext handshake frame a client sends. The relay must not
// look at it, and neither at what follows.
const hello = `{"type":"e2ee_hello","key":"rC5xGyBB8+yGiBHcbtlwyLPxmMBEnA2iW9T7FSocQ0c="}`

// ciphertext is payload that is not valid UTF-8, so it has to stay a binary
// frame all the way to the daemon.
var ciphertext = []byte{0x00, 0xff, 0x80, 0xc3, 0x28}

// waysToLeave is how an endpoint goes away: with a close frame, or by a
// connection that drops without one.
var waysToLeave = []struct {
	name  string
	leave func(ws *conn)
}{
	{"close frame", func(ws *conn) { ws.Close() }},
	{"dropped connection", func(ws *conn) { ws.UnderlyingConn().Close() }},
}

func numbered(i int) []byte {
	return []byte(strconv.Itoa(i))
}

func TestForwardsTextAndBinaryFramesInBothDirections(t *testing.T) {
	tr := startRelay(t, Config{})
	_, client, data, _ := tr.connectPair(t, "srv_a")

	const ready = `{"type":"e2ee_ready","protected":{"v":1,"message":"AAECAwQ="}}`
	send(t, client, websocket.TextMessage, []byte(hello))
	send(t, client, websocket.BinaryMessage, ciphertext)
	expectMessage(t, data, websocket.TextMessage, []byte(hello))
	expectMessage(t, data, websocket.BinaryMessage, ciphertext)

	send(t, data, websocket.TextMessage, []byte(ready))
	send(t, data, websocket.BinaryMessage, ciphertext)
	expectMessage(t, client, websocket.TextMessage, []byte(ready))
	expectMessage(t, client, websocket.BinaryMessage, ciphertext)
}

func TestHoldsClientFramesUntilTheDataSocketAttaches(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")
	client := tr.dialClient(t, "srv_a")
	id := expectEvent(t, control, "connected").ConnectionID

	held := []frame{
		{websocket.TextMessage, []byte(hello)},
		{websocket.BinaryMessage, ciphertext},
		{websocket.TextMessage, []byte(hello)},
	}
	for _, f := range held {
		send(t, client, f.messageType, f.data)
	}
	tr.waitForBuffered(t, "srv_a", id, len(held))

	data := tr.dialData(t, "srv_a", id)
	for _, f := range held {
		expectMessage(t, data, f.messageType, f.data)
	}
	// A frame sent after the attachment follows the held ones.
	send(t, client, websocket.TextMessage, []byte("first record"))
	expectMessage(t, data, websocket.TextMessage, []byte("first record"))
}

func TestKeepsFrameOrderAcrossTheDataSocketHandover(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")
	client := tr.dialClient(t, "srv_a")
	id := expectEvent(t, control, "connected").ConnectionID

	// The client sends without a pause while the daemon attaches, so every
	// frame lands on one side of the handover or the other.
	const frames = 4000
	const queued = 50
	attached := make(chan struct{})
	var sendErr error
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		for i := range queued {
			if sendErr = writeMessage(client, websocket.TextMessage, numbered(i)); sendErr != nil {
				return
			}
		}
		// More would overflow what the relay holds for a missing data socket.
		<-attached
		for i := queued; i < frames; i++ {
			if sendErr = writeMessage(client, websocket.TextMessage, numbered(i)); sendErr != nil {
				return
			}
		}
	}()
	tr.waitForBuffered(t, "srv_a", id, queued)

	data := tr.dialData(t, "srv_a", id)
	close(attached)
	for i := range frames {
		expectMessage(t, data, websocket.TextMessage, numbered(i))
	}
	<-sent
	if sendErr != nil {
		t.Fatalf("client stopped sending: %v", sendErr)
	}
}

func TestAppliesBackpressureInsteadOfQueueing(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")
	client := tr.dialWriter(t, map[string]string{"role": roleClient, "serverId": "srv_a"})
	data := tr.dialWriter(t, map[string]string{
		"role":         roleServer,
		"serverId":     "srv_a",
		"connectionId": expectEvent(t, control, "connected").ConnectionID,
	})

	// 128 MiB for a daemon that reads nothing. The client may only get as far
	// as the socket buffers of both hops and one frame inside the relay allow.
	const frames = 128
	payload := bytes.Repeat([]byte{0x5a}, 1<<20)
	var accepted atomic.Int64
	var sendErr error
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		client.SetWriteDeadline(time.Now().Add(readTimeout))
		for i := range frames {
			if sendErr = client.WriteMessage(websocket.BinaryMessage, payload); sendErr != nil {
				return
			}
			accepted.Store(int64(i + 1))
		}
	}()

	deadline := time.Now().Add(time.Second)
	for accepted.Load() < frames && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := accepted.Load(); got >= frames {
		t.Fatalf("the relay took all %d frames for a daemon that reads nothing", frames)
	}

	data.SetReadDeadline(time.Now().Add(readTimeout))
	for i := range frames {
		gotType, got, err := data.ReadMessage()
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if gotType != websocket.BinaryMessage || !bytes.Equal(got, payload) {
			t.Fatalf("frame %d arrived as %d bytes of type %d", i, len(got), gotType)
		}
	}
	<-sent
	if sendErr != nil {
		t.Fatalf("client stopped sending: %v", sendErr)
	}
}

func TestAnswersProtocolPingsOnTheControlSocket(t *testing.T) {
	tr := startRelay(t, Config{})
	// Handlers have to be in place before anything reads the connection.
	control := tr.dialWriter(t, map[string]string{"role": roleServer, "serverId": "srv_a"})
	pong := make(chan struct{}, 1)
	control.SetPongHandler(func(string) error {
		select {
		case pong <- struct{}{}:
		default:
		}
		return nil
	})

	// Control frames are only handled inside a read.
	first := make(chan []byte, 1)
	go func() {
		control.SetReadDeadline(time.Now().Add(readTimeout))
		_, data, err := control.ReadMessage()
		if err == nil {
			first <- data
		}
		close(first)
		for {
			if _, _, err := control.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// The daemon pings every ten seconds and drops a control socket that
	// stays silent for thirty.
	control.SetWriteDeadline(time.Now().Add(readTimeout))
	if err := control.WriteMessage(websocket.PingMessage, []byte("keepalive")); err != nil {
		t.Fatalf("send a ping: %v", err)
	}
	select {
	case <-pong:
	case <-time.After(readTimeout):
		t.Fatal("the relay did not answer the ping")
	}
	if sync, ok := <-first; !ok || !strings.Contains(string(sync), `"type":"sync"`) {
		t.Fatalf("first control message %q, want a sync", sync)
	}
}

func TestDataSocketDisconnectClosesTheClient(t *testing.T) {
	for _, way := range waysToLeave {
		t.Run(way.name, func(t *testing.T) {
			tr := startRelay(t, Config{})
			control, client, data, id := tr.connectPair(t, "srv_a")

			way.leave(data)
			expectClose(t, client, websocket.CloseServiceRestart, reasonServerDisconnected)
			if got := expectEvent(t, control, "disconnected").ConnectionID; got != id {
				t.Fatalf("disconnected %q, want %q", got, id)
			}
		})
	}
}

func TestClientDisconnectClosesTheDataSocket(t *testing.T) {
	for _, way := range waysToLeave {
		t.Run(way.name, func(t *testing.T) {
			tr := startRelay(t, Config{})
			control, client, data, id := tr.connectPair(t, "srv_a")

			way.leave(client)
			expectClose(t, data, websocket.CloseGoingAway, reasonClientDisconnected)
			if got := expectEvent(t, control, "disconnected").ConnectionID; got != id {
				t.Fatalf("disconnected %q, want %q", got, id)
			}
		})
	}
}

func TestNewControlSocketReplacesTheOldOne(t *testing.T) {
	tr := startRelay(t, Config{})
	old := tr.dialControl(t, "srv_a")
	expectEvent(t, old, "sync")
	client := tr.dialClient(t, "srv_a")
	id := expectEvent(t, old, "connected").ConnectionID
	data := tr.dialData(t, "srv_a", id)

	current := tr.dialControl(t, "srv_a")
	if got := expectEvent(t, current, "sync").ConnectionIDs; !slices.Equal(got, []string{id}) {
		t.Fatalf("sync lists %v, want the live connection %v", got, []string{id})
	}
	expectClose(t, old, websocket.ClosePolicyViolation, reasonReplaced)

	// The connection itself is untouched, and later notifications reach the
	// new control socket only.
	send(t, client, websocket.TextMessage, []byte("still routed"))
	expectMessage(t, data, websocket.TextMessage, []byte("still routed"))
	client.Close()
	if got := expectEvent(t, current, "disconnected").ConnectionID; got != id {
		t.Fatalf("disconnected %q, want %q", got, id)
	}
}

func TestConnectionSurvivesAControlReconnect(t *testing.T) {
	tr := startRelay(t, Config{})
	old, client, data, id := tr.connectPair(t, "srv_a")
	old.UnderlyingConn().Close()

	send(t, client, websocket.TextMessage, []byte("still routed"))
	expectMessage(t, data, websocket.TextMessage, []byte("still routed"))

	// The daemon that reconnects learns which clients outlived its old socket.
	current := tr.dialControl(t, "srv_a")
	if got := expectEvent(t, current, "sync").ConnectionIDs; !slices.Equal(got, []string{id}) {
		t.Fatalf("sync lists %v, want the live connection %v", got, []string{id})
	}
}

func TestNewDataSocketReplacesTheOldOne(t *testing.T) {
	tr := startRelay(t, Config{})
	control, client, old, id := tr.connectPair(t, "srv_a")

	current := tr.dialData(t, "srv_a", id)
	expectClose(t, old, websocket.ClosePolicyViolation, reasonReplaced)
	// The client's E2EE channel was bound to the old socket, so it cannot
	// continue on the replacement: it reconnects, and the replacement is left
	// with nothing to route.
	expectClose(t, client, websocket.CloseServiceRestart, reasonServerDisconnected)
	expectClose(t, current, websocket.CloseGoingAway, reasonClientDisconnected)
	if got := expectEvent(t, control, "disconnected").ConnectionID; got != id {
		t.Fatalf("disconnected %q, want %q", got, id)
	}
}

func TestIgnoresAConnectionIdFromAClient(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")
	client := tr.dial(t, map[string]string{
		"role":         roleClient,
		"serverId":     "srv_a",
		"connectionId": "chosen",
	})

	if got := expectEvent(t, control, "connected").ConnectionID; got == "chosen" {
		t.Fatal("the client was routed under the connectionId it chose")
	}
	// A data socket for the chosen id is not attached to the client.
	claimed := tr.dialData(t, "srv_a", "chosen")
	send(t, claimed, websocket.TextMessage, []byte("wrong connection"))
	expectSilent(t, client, 100*time.Millisecond)
}

func TestRoutesManyConcurrentConnections(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")

	const clients = 16
	const messages = 20
	var wg sync.WaitGroup
	for i := range clients {
		client := tr.dialClient(t, "srv_a")
		data := tr.dialData(t, "srv_a", expectEvent(t, control, "connected").ConnectionID)
		// Every connection carries its own sizes and its own bytes.
		payload := bytes.Repeat([]byte{byte(i), 0xff}, 32*1024*i+1)

		wg.Add(2)
		go func() {
			defer wg.Done()
			for range messages {
				if err := writeMessage(client, websocket.BinaryMessage, payload); err != nil {
					t.Errorf("client %d: %v", i, err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for range messages {
				if err := receiveMessage(data, websocket.BinaryMessage, payload); err != nil {
					t.Errorf("data socket %d: %v", i, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	tr.mu.Lock()
	routed := len(tr.sessions["srv_a"].pairs)
	tr.mu.Unlock()
	if routed != clients {
		t.Fatalf("%d connections are routed, want %d", routed, clients)
	}
}

func TestStaleSessionCleanupPreservesCurrentRouting(t *testing.T) {
	tr := startRelay(t, Config{})
	const serverID = "srv_a"

	tr.mu.Lock()
	retired := tr.sessionLocked(serverID)
	tr.dropSessionLocked(retired)
	removed := tr.sessions[serverID] == nil
	tr.mu.Unlock()
	if !removed {
		t.Fatal("empty registered session was retained")
	}

	control := tr.dialControl(t, serverID)
	expectEvent(t, control, "sync")

	tr.mu.Lock()
	current := tr.sessions[serverID]
	tr.dropSessionLocked(retired)
	preserved := current != nil && tr.sessions[serverID] == current
	tr.mu.Unlock()
	if !preserved {
		t.Fatal("stale cleanup removed the current session")
	}

	client := tr.dialClient(t, serverID)
	id := expectEvent(t, control, "connected").ConnectionID
	data := tr.dialData(t, serverID, id)

	send(t, client, websocket.TextMessage, []byte(hello))
	expectMessage(t, data, websocket.TextMessage, []byte(hello))
	send(t, data, websocket.BinaryMessage, ciphertext)
	expectMessage(t, client, websocket.BinaryMessage, ciphertext)
}
