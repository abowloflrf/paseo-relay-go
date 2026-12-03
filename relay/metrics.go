package relay

import (
	"fmt"
	"net/http"

	"github.com/VictoriaMetrics/metrics"
)

// The kinds of socket /metrics tells apart, and the label value of each. A
// daemon's control and data sockets share the wire role "server", so that role
// cannot say which is which.
const (
	socketControl = iota
	socketData
	socketClient
	socketKinds
)

var socketKindNames = [socketKinds]string{"control", "data", "client"}

// What makes the relay refuse an upgrade, and the label value of each.
const (
	rejectServerID = iota
	rejectRole
	rejectVersion
	rejectUpgrade
	rejections
)

var rejectionNames = [rejections]string{"missing_server_id", "invalid_role", "invalid_version", "upgrade_failed"}

// stats is what /metrics reports about one relay. Every series exists from the
// start and its labels take only the values above, so nothing an endpoint sends
// becomes part of a series name.
type stats struct {
	set *metrics.Set

	// accepted counts the sockets the relay took, by kind.
	accepted [socketKinds]*metrics.Counter
	// rejected counts the upgrades it refused, by reason.
	rejected [rejections]*metrics.Counter
	// frames and payload count what the relay wrote to the other endpoint of a
	// connection: its frames, and their bytes.
	frames  *metrics.Counter
	payload *metrics.Counter
}

// newStats registers the series of a relay. Its gauges read r's registry at
// every scrape, so they cannot drift from what the relay routes.
func newStats(r *Relay) *stats {
	s := &stats{set: metrics.NewSet()}

	s.set.NewGauge("paseo_relay_active_sessions", func() float64 {
		return float64(r.sessionCount())
	})
	for kind, name := range socketKindNames {
		s.accepted[kind] = s.set.NewCounter(labeled("paseo_relay_connections_total", "role", name))
		s.set.NewGauge(labeled("paseo_relay_active_websockets", "role", name), func() float64 {
			return float64(r.openSockets()[kind])
		})
	}
	for reason, name := range rejectionNames {
		s.rejected[reason] = s.set.NewCounter(labeled("paseo_relay_connection_rejections_total", "reason", name))
	}
	s.frames = s.set.NewCounter("paseo_relay_frames_forwarded_total")
	s.payload = s.set.NewCounter("paseo_relay_bytes_forwarded_total")
	return s
}

// labeled is the name of a series: a metric with one label.
func labeled(name, label, value string) string {
	return fmt.Sprintf(`%s{%s="%s"}`, name, label, value)
}

// connected counts a socket the relay took.
func (s *stats) connected(kind int) {
	s.accepted[kind].Inc()
}

// forwarded counts a frame of n bytes written to the other endpoint.
func (s *stats) forwarded(n int) {
	s.frames.Inc()
	s.payload.Add(n)
}

// sessionCount is how many daemons hold a control socket or a connection here.
func (r *Relay) sessionCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sessions)
}

// openSockets is how many sockets of each kind are connected now.
func (r *Relay) openSockets() [socketKinds]int {
	r.mu.Lock()
	defer r.mu.Unlock()

	var open [socketKinds]int
	for _, ses := range r.sessions {
		if ses.control != nil {
			open[socketControl]++
		}
		for _, p := range ses.pairs {
			if p.client != nil {
				open[socketClient]++
			}
			if p.server != nil {
				open[socketData]++
			}
		}
	}
	return open
}

// handleMetrics reports the Go runtime, its process and the relay in Prometheus
// text format. The runtime and process numbers are collected at the scrape.
func (r *Relay) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	r.stats.set.WritePrometheus(w)
	metrics.WriteProcessMetrics(w)
}
