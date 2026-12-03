package relay

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/gorilla/websocket"
)

// Messages the daemon parses on its control socket. The field names are its
// contract; see ControlMessage in packages/server/src/server/relay-transport.ts.
type syncMessage struct {
	Type          string   `json:"type"`
	ConnectionIDs []string `json:"connectionIds"`
}

type connectionEvent struct {
	Type         string `json:"type"`
	ConnectionID string `json:"connectionId"`
}

func marshal(message any) []byte {
	data, err := json.Marshal(message)
	if err != nil {
		// The message types above cannot fail to encode.
		panic(err)
	}
	return data
}

// control is the daemon's control socket. One goroutine writes queued
// notifications, so the registry lock never waits on the network and messages
// leave in the order the registry changed.
type control struct {
	*socket
	out  chan []byte
	done chan struct{}
}

func newControl(s *socket) *control {
	c := &control{socket: s, out: make(chan []byte, controlQueueSize), done: make(chan struct{})}
	go c.writeLoop()
	return c
}

func (c *control) writeLoop() {
	for {
		select {
		case message := <-c.out:
			if err := c.write(websocket.TextMessage, message); err != nil {
				if !errors.Is(err, errSocketClosing) {
					c.closeNow()
				}
				return
			}
		case <-c.done:
			return
		}
	}
}

// send queues a notification. The caller holds Relay.mu, which is what keeps
// notifications in registry order.
func (c *control) send(message any) {
	select {
	case c.out <- marshal(message):
	default:
		// The daemon is not reading its control socket. Drop it so the daemon
		// reconnects, instead of routing new clients behind notifications it
		// will never read.
		c.closeWith(websocket.CloseInternalServerErr, reasonControlSendFailed)
	}
}

// serveControl serves the daemon's control socket for one serverId until the
// daemon disconnects.
func (r *Relay) serveControl(s *socket, serverID string) {
	c := newControl(s)
	defer close(c.done)

	r.mu.Lock()
	ses := r.sessionLocked(serverID)
	previous := ses.control
	ses.control = c
	ses.epoch++
	ids := ses.clientIDsLocked()
	// The daemon drops a control socket that stays silent for eight seconds
	// and treats its first message as ready. Sync also lets a daemon that
	// reconnected re-attach to clients that outlived its previous control.
	c.send(syncMessage{Type: "sync", ConnectionIDs: ids})
	for _, p := range ses.pairs {
		if p.client != nil && p.server == nil {
			r.armNudgeLocked(p)
		}
	}
	r.mu.Unlock()

	r.log.Info("relay_control_connected", "serverId", serverID)
	if previous != nil {
		previous.closeWith(websocket.ClosePolicyViolation, reasonReplaced)
	}

	err := s.read(controlReadLimit, func(int, []byte) error { return nil })
	r.log.Info("relay_control_disconnected", "serverId", serverID, "reason", describeReadError(err))

	r.mu.Lock()
	if ses.control == c {
		ses.control = nil
		ses.epoch++
		for _, p := range ses.pairs {
			p.stopTimersLocked()
		}
	}
	// Data sockets outlive the control socket; the session stays while any
	// does, so the next control can sync them.
	r.dropSessionLocked(ses)
	r.mu.Unlock()

	s.finish(err)
}

// armNudgeLocked schedules a check on a client that is waiting for its data
// socket. The caller holds Relay.mu.
func (r *Relay) armNudgeLocked(p *pair) {
	p.stopTimersLocked()
	epoch := p.session.epoch
	p.nudge = time.AfterFunc(r.nudgeDelay, func() { r.nudge(p, epoch) })
}

// nudge resends the connection list to a daemon that has not attached a data
// socket to a waiting client. A half-open control socket accepts writes that
// the daemon never reads, so its silence is the only symptom.
func (r *Relay) nudge(p *pair, epoch uint64) {
	r.mu.Lock()
	ses := p.session
	if !p.waitingLocked(epoch) || ses.control == nil {
		r.mu.Unlock()
		return
	}
	ses.control.send(syncMessage{Type: "sync", ConnectionIDs: ses.clientIDsLocked()})
	p.reset = time.AfterFunc(r.resetDelay, func() { r.resetControl(p, epoch) })
	r.mu.Unlock()

	r.log.Info("relay_control_nudged", "serverId", ses.id, "connectionId", p.id)
}

// resetControl closes a control socket that was nudged and still produced no
// data socket. The daemon reconnects and re-attaches from the sync it receives.
func (r *Relay) resetControl(p *pair, epoch uint64) {
	r.mu.Lock()
	ses := p.session
	waiting := p.waitingLocked(epoch)
	c := ses.control
	r.mu.Unlock()

	if !waiting || c == nil {
		return
	}
	r.log.Warn("relay_control_unresponsive_terminating", "serverId", ses.id, "connectionId", p.id)
	c.closeWith(websocket.CloseInternalServerErr, reasonControlUnresponsive)
}

// waitingLocked reports whether p still has its client, still has no data
// socket, and belongs to the control generation its timer was armed against.
func (p *pair) waitingLocked(epoch uint64) bool {
	ses := p.session
	return ses.epoch == epoch && ses.pairs[p.id] == p && p.server == nil
}
