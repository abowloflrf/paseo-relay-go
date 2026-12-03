// Package relay implements the server side of the Paseo relay routing
// protocol.
//
// The relay is the rendezvous point that a daemon behind a firewall dials out
// to and clients meet it at. It is untrusted by design: client and daemon run
// their own end-to-end handshake and every frame after it is ciphertext, so the
// relay only routes. See docs/relay-endpoint-security.md for the encryption it
// never sees inside of.
//
// Every connection is a WebSocket upgrade of GET /ws with routing in the query
// string:
//
//	?serverId=S&role=server&v=2                 daemon control socket
//	?serverId=S&role=server&v=2&connectionId=X  daemon data socket for X
//	?serverId=S&role=client&v=2                 client socket, routed as a new X
//
// The daemon holds one control socket per serverId. The relay tells it about
// clients there with JSON text frames:
//
//	{"type":"sync","connectionIds":["X", ...]}   the full list, when it connects
//	{"type":"connected","connectionId":"X"}      a client arrived
//	{"type":"disconnected","connectionId":"X"}   a client left
//
// and the daemon answers with one data socket per connection. Payload frames
// then pass between the client socket and that data socket untouched.
package relay

import (
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const protocolVersion = "2"

const (
	roleServer = "server"
	roleClient = "client"
)

// Endpoints put at most 32 MiB on the wire per relay frame
// (MAX_RELAY_WEBSOCKET_MESSAGE_BYTES in @getpaseo/protocol). The read limit
// allows a little more so a frame at the cap is never rejected over rounding.
const (
	protocolMaxMessageBytes = 32 << 20
	messageReadLimit        = protocolMaxMessageBytes + 1<<20
)

// The daemon sends nothing large on its control socket.
const controlReadLimit = 64 << 10

// Frames a client may send before the daemon's data socket attaches. The
// daemon's reply needs that socket, so only handshake hellos can arrive this
// early and both bounds sit far above legitimate traffic.
const (
	maxBufferedFrames = 200
	maxBufferedBytes  = 8 << 20
)

// Control notifications a daemon may have pending before the relay decides it
// is not reading its control socket.
const controlQueueSize = 256

// Close reasons stay short: a WebSocket close frame carries at most 123 bytes
// of text, and both relays before this one used the same wording.
const (
	reasonReplaced            = "Replaced by new connection"
	reasonClientDisconnected  = "Client disconnected"
	reasonServerDisconnected  = "Server disconnected"
	reasonControlUnresponsive = "Control unresponsive"
	reasonControlSendFailed   = "Control send failed"
	reasonBufferFull          = "Relay buffer overflow"
	reasonShutdown            = "Relay shutting down"
	reasonConnectionFailed    = "Relay connection failed"
)

var upgrader = websocket.Upgrader{
	// The relay carries no browser credentials. An upgrade is routing only
	// and session secrets travel inside the encrypted channel, so a page
	// origin grants nothing here, and the web app, mobile apps and CLI all
	// connect from different origins.
	CheckOrigin: func(*http.Request) bool { return true },
}

// Config holds the settings that vary between deployments and tests.
type Config struct {
	// Logger receives connection lifecycle events. It must not be nil.
	Logger *slog.Logger
	// NudgeDelay is how long a client waits for its data socket before the
	// relay resends the connection list to the daemon's control socket.
	// Defaults to 10 seconds.
	NudgeDelay time.Duration
	// ResetDelay is how long after a nudge the relay waits before closing a
	// control socket that still produced no data socket. Defaults to 5 seconds.
	ResetDelay time.Duration
	// WriteTimeout bounds each message write. Defaults to 30 seconds.
	WriteTimeout time.Duration
}

// Relay routes WebSocket connections between Paseo daemons and their clients.
// A zero Relay is not usable; call New.
type Relay struct {
	log          *slog.Logger
	nudgeDelay   time.Duration
	resetDelay   time.Duration
	writeTimeout time.Duration
	// stats is what /metrics reports. Its gauges read the registry below.
	stats *stats

	// mu guards the session registry: which sessions exist, each session's
	// control socket, its pairs, and every pair's routing state. Nothing in a
	// critical section touches the network, so handlers take it per
	// connection event and never per frame.
	mu       sync.Mutex
	sessions map[string]*session
}

// New returns a relay ready to serve. Zero delays fall back to their defaults.
// It panics without a Logger.
func New(config Config) *Relay {
	if config.Logger == nil {
		panic("relay: Config.Logger must not be nil")
	}
	if config.NudgeDelay <= 0 {
		config.NudgeDelay = 10 * time.Second
	}
	if config.ResetDelay <= 0 {
		config.ResetDelay = 5 * time.Second
	}
	if config.WriteTimeout <= 0 {
		config.WriteTimeout = 30 * time.Second
	}
	r := &Relay{
		log:          config.Logger,
		nudgeDelay:   config.NudgeDelay,
		resetDelay:   config.ResetDelay,
		writeTimeout: config.WriteTimeout,
		sessions:     make(map[string]*session),
	}
	// The gauges read r's registry, so they are registered once it exists.
	r.stats = newStats(r)
	return r
}

// Handler returns the HTTP handler of the relay: the /ws upgrade endpoint, a
// /health check and /metrics.
func (r *Relay) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", r.handleWebSocket)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}` + "\n"))
	})
	mux.HandleFunc("GET /metrics", r.handleMetrics)
	return mux
}

func (r *Relay) handleWebSocket(w http.ResponseWriter, req *http.Request) {
	query := req.URL.Query()
	serverID := query.Get("serverId")
	role := query.Get("role")

	switch {
	case serverID == "":
		r.reject(w, rejectServerID, "Missing serverId parameter")
		return
	case role != roleServer && role != roleClient:
		r.reject(w, rejectRole, "Missing or invalid role parameter")
		return
	case strings.TrimSpace(query.Get("v")) != protocolVersion:
		r.reject(w, rejectVersion, "Invalid v parameter (expected "+protocolVersion+")")
		return
	}

	ws, err := upgrader.Upgrade(w, req, nil)
	if err != nil {
		// Upgrade already answered with an HTTP error.
		r.log.Debug("relay_upgrade_failed", "err", err)
		r.stats.rejected[rejectUpgrade].Inc()
		return
	}
	connectionID := strings.TrimSpace(query.Get("connectionId"))
	s := newSocket(ws, r.writeTimeout)

	// Each handler serves its connection until the peer disconnects.
	switch {
	case role == roleServer && connectionID == "":
		r.stats.connected(socketControl)
		r.serveControl(s, serverID)
	case role == roleServer:
		r.stats.connected(socketData)
		r.serveData(s, serverID, connectionID)
	default:
		// A connectionId from a client is ignored: the relay owns routing
		// ids, so one client can never attach to another client's connection.
		r.stats.connected(socketClient)
		r.serveClient(s, serverID)
	}
}

// reject refuses an upgrade with 400 and counts it under reason.
func (r *Relay) reject(w http.ResponseWriter, reason int, message string) {
	r.stats.rejected[reason].Inc()
	http.Error(w, message, http.StatusBadRequest)
}

// Close closes every connection so endpoints reconnect to another relay
// instance instead of waiting for TCP to time out. It returns once every close
// frame is written, so a process may exit right after. The handler must be
// stopped first; connections arriving afterwards are served again.
func (r *Relay) Close() {
	// Every socket is marked closing before the first one is dropped. A
	// connection that goes away makes its handler notify the daemon, and that
	// notification must not be written past the close frame the daemon gets.
	// A socket another goroutine has started closing is left to it.
	r.mu.Lock()
	var claimed []*socket
	claim := func(s *socket) {
		if s != nil && s.beginClose() {
			claimed = append(claimed, s)
		}
	}
	for _, ses := range r.sessions {
		if ses.control != nil {
			claim(ses.control.socket)
		}
		for _, p := range ses.pairs {
			claim(p.client)
			claim(p.server)
		}
	}
	clear(r.sessions)
	r.mu.Unlock()

	// A peer that stopped reading holds up its own frame until the write times
	// out, so the frames go out together. Each connection is dropped right
	// after its frame instead of waiting out the close handshake.
	var told sync.WaitGroup
	for _, s := range claimed {
		told.Add(1)
		go func() {
			defer told.Done()
			s.sendClose(websocket.CloseGoingAway, reasonShutdown, shutdownWriteWait)
			s.closeNow()
		}()
	}
	told.Wait()
}
