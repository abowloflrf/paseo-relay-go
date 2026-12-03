package relay

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/gorilla/websocket"
)

var (
	errBufferFull  = errors.New("relay: buffer full while waiting for the daemon data socket")
	errClientWrite = errors.New("relay: write to the client socket failed")
	errServerWrite = errors.New("relay: write to the daemon data socket failed")
)

// session is one daemon's presence at the relay, keyed by serverId.
type session struct {
	id string
	// epoch changes whenever the control socket is replaced or lost, so a
	// timer armed against one control cannot act on its successor.
	epoch   uint64
	control *control
	pairs   map[string]*pair
}

// pair is one client connection: the client's socket, the daemon's data socket
// for it, and whatever the client sent before that socket attached.
type pair struct {
	id      string
	session *session
	client  *socket
	server  *socket

	// draining is set while the data socket is writing frames buffered before
	// it attached. The client keeps buffering meanwhile, so the two never
	// interleave.
	draining      bool
	buffered      []frame
	bufferedBytes int

	// closed is set once the pair has left its session.
	closed bool

	nudge *time.Timer
	reset *time.Timer
}

type frame struct {
	messageType int
	data        []byte
}

// clientIDsLocked lists the connections of the session that have a client.
func (s *session) clientIDsLocked() []string {
	ids := make([]string, 0, len(s.pairs))
	for id, p := range s.pairs {
		if p.client != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// unusedConnectionIDLocked returns an id no connection of the session holds.
func (s *session) unusedConnectionIDLocked() string {
	for {
		id := newConnectionID()
		if _, taken := s.pairs[id]; !taken {
			return id
		}
	}
}

// newConnectionID returns 64 random bits in the shape the Cloudflare relay
// used. The daemon turns the id into its per-connection session key.
func newConnectionID() string {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return "conn_" + hex.EncodeToString(id[:])
}

func (p *pair) stopTimersLocked() {
	if p.nudge != nil {
		p.nudge.Stop()
	}
	if p.reset != nil {
		p.reset.Stop()
	}
}

// sessionLocked returns the session for id, creating an empty one.
func (r *Relay) sessionLocked(id string) *session {
	ses := r.sessions[id]
	if ses == nil {
		ses = &session{id: id, pairs: make(map[string]*pair)}
		r.sessions[id] = ses
	}
	return ses
}

// dropSessionLocked forgets the registered session once it has neither a
// control socket nor a connection left.
func (r *Relay) dropSessionLocked(ses *session) {
	if ses.control == nil && len(ses.pairs) == 0 && r.sessions[ses.id] == ses {
		delete(r.sessions, ses.id)
	}
}

// detach removes p from its session, tells the daemon, and returns the sockets
// that were attached to it. The caller closes the end that did not fail. A
// pair is detached once; later calls return nothing.
func (r *Relay) detach(p *pair) (client, server *socket) {
	r.mu.Lock()
	defer r.mu.Unlock()

	ses := p.session
	if ses.pairs[p.id] != p {
		return nil, nil
	}
	delete(ses.pairs, p.id)
	p.stopTimersLocked()
	p.closed = true
	client, server = p.client, p.server
	p.client, p.server = nil, nil
	if ses.control != nil {
		ses.control.send(connectionEvent{Type: "disconnected", ConnectionID: p.id})
	}
	r.dropSessionLocked(ses)
	return client, server
}

// serveClient serves a client socket as a new connection until the client
// disconnects or the connection can no longer be carried.
func (r *Relay) serveClient(s *socket, serverID string) {
	r.mu.Lock()
	ses := r.sessionLocked(serverID)
	p := &pair{id: ses.unusedConnectionIDLocked(), session: ses, client: s}
	ses.pairs[p.id] = p
	if ses.control != nil {
		ses.control.send(connectionEvent{Type: "connected", ConnectionID: p.id})
		r.armNudgeLocked(p)
	}
	r.mu.Unlock()

	r.log.Info("relay_client_connected", "serverId", serverID, "connectionId", p.id)

	err := s.read(messageReadLimit, func(messageType int, data []byte) error {
		return r.forwardToServer(p, frame{messageType: messageType, data: data})
	})
	r.log.Info(
		"relay_client_disconnected",
		"serverId", serverID,
		"connectionId", p.id,
		"reason", describeReadError(err),
	)

	_, server := r.detach(p)
	switch {
	case errors.Is(err, errBufferFull):
		r.log.Warn("relay_client_buffer_overflow", "serverId", serverID, "connectionId", p.id)
		if server != nil {
			server.closeWith(websocket.CloseGoingAway, reasonClientDisconnected)
		}
		s.closeWith(websocket.CloseTryAgainLater, reasonBufferFull)
	case errors.Is(err, errServerWrite):
		// The daemon's side of the connection broke. Say so; the client
		// reconnects and runs a fresh handshake either way.
		if server != nil {
			server.closeNow()
		}
		s.closeWith(websocket.CloseServiceRestart, reasonServerDisconnected)
	default:
		if server != nil {
			server.closeWith(websocket.CloseGoingAway, reasonClientDisconnected)
		}
	}

	s.finish(err)
}

// serveData serves the daemon's data socket for one connection until the
// daemon disconnects.
func (r *Relay) serveData(s *socket, serverID, connectionID string) {
	r.mu.Lock()
	ses := r.sessionLocked(serverID)
	p := ses.pairs[connectionID]
	if p == nil {
		// The daemon dials from a notification that can race the client's
		// disconnect. Nothing is deliverable then, and the daemon's own
		// handshake timeout ends the socket.
		p = &pair{id: connectionID, session: ses}
		ses.pairs[connectionID] = p
	}
	previous := p.server
	p.server = s
	p.draining = true
	p.stopTimersLocked()
	client := p.client
	r.mu.Unlock()

	r.log.Info("relay_data_connected", "serverId", serverID, "connectionId", connectionID)
	if previous != nil {
		previous.closeWith(websocket.ClosePolicyViolation, reasonReplaced)
	}

	drainErr := r.drainToServer(p, s)
	err := drainErr
	if err == nil {
		err = s.read(messageReadLimit, func(messageType int, data []byte) error {
			if client == nil {
				return nil
			}
			if err := client.write(messageType, data); err != nil {
				return fmt.Errorf("%w: %w", errClientWrite, err)
			}
			r.stats.forwarded(len(data))
			return nil
		})
	}
	r.log.Info(
		"relay_data_disconnected",
		"serverId", serverID,
		"connectionId", connectionID,
		"reason", describeReadError(err),
	)

	detached, current := r.detach(p)
	// The daemon bound one E2EE channel to this socket. The client cannot
	// continue on another, so it is closed and reconnects.
	if detached != nil {
		if errors.Is(err, errClientWrite) && !errors.Is(err, errSocketClosing) {
			detached.closeNow()
		} else {
			detached.closeWith(websocket.CloseServiceRestart, reasonServerDisconnected)
		}
	}
	if current != nil && current != s {
		// This socket was replaced, and the replacement has now lost its
		// client with it. Nothing is left to route through it.
		current.closeWith(websocket.CloseGoingAway, reasonClientDisconnected)
	}

	if drainErr != nil && !errors.Is(drainErr, errSocketClosing) {
		s.closeNow()
	} else {
		s.finish(err)
	}
}

// forwardToServer carries one client frame toward the daemon. Without a data
// socket the frame waits in the pair; with one it is written straight through.
func (r *Relay) forwardToServer(p *pair, f frame) error {
	r.mu.Lock()
	if p.closed {
		// The pair is being torn down and the client already has, or is
		// about to get, its close frame.
		r.mu.Unlock()
		return nil
	}
	if s := p.server; s != nil && !p.draining {
		r.mu.Unlock()
		if err := s.write(f.messageType, f.data); err != nil {
			return fmt.Errorf("%w: %w", errServerWrite, err)
		}
		r.stats.forwarded(len(f.data))
		return nil
	}
	full := len(p.buffered) >= maxBufferedFrames || p.bufferedBytes+len(f.data) > maxBufferedBytes
	if !full {
		p.buffered = append(p.buffered, f)
		p.bufferedBytes += len(f.data)
	}
	r.mu.Unlock()

	if full {
		return errBufferFull
	}
	return nil
}

// drainToServer writes the frames a client sent before its data socket
// attached, then hands writing over to the client's reader. A reader that
// buffers during the drain is picked up by the next pass, and one that arrives
// after the handover writes directly, so no frame is lost or reordered.
func (r *Relay) drainToServer(p *pair, s *socket) error {
	for {
		r.mu.Lock()
		batch := p.buffered
		p.buffered, p.bufferedBytes = nil, 0
		if len(batch) == 0 {
			p.draining = false
		}
		r.mu.Unlock()

		if len(batch) == 0 {
			return nil
		}
		for _, f := range batch {
			if err := s.write(f.messageType, f.data); err != nil {
				r.mu.Lock()
				p.draining = false
				p.buffered, p.bufferedBytes = nil, 0
				r.mu.Unlock()
				return err
			}
			r.stats.forwarded(len(f.data))
		}
	}
}
