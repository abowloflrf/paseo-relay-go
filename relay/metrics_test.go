package relay

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// scrape returns /metrics with one value per series. A line that does not parse
// fails the test, so the output has to be Prometheus text format.
func (tr *testRelay) scrape(t *testing.T) map[string]float64 {
	t.Helper()
	response, err := http.Get(tr.httpURL("/metrics"))
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics: got %d\n%s", response.StatusCode, body)
	}

	values := make(map[string]float64)
	for line := range strings.SplitSeq(string(body), "\n") {
		// The value is the last field: a label value may hold spaces.
		n := strings.LastIndexByte(line, ' ')
		if n < 0 || strings.HasPrefix(line, "#") {
			continue
		}
		value, err := strconv.ParseFloat(line[n+1:], 64)
		if err != nil {
			t.Fatalf("/metrics reports %q, want a series and a value", line)
		}
		values[line[:n]] = value
	}
	return values
}

// expectMetrics waits for /metrics to report every wanted value.
func expectMetrics(t *testing.T, tr *testRelay, want map[string]float64) {
	t.Helper()
	for deadline := time.Now().Add(readTimeout); ; time.Sleep(5 * time.Millisecond) {
		reported := tr.scrape(t)
		var wrong []string
		for series, value := range want {
			got, ok := reported[series]
			if !ok {
				// Every series is registered up front, so a missing one is
				// not going to appear later.
				t.Fatalf("/metrics does not report %s", series)
			}
			if got != value {
				wrong = append(wrong, fmt.Sprintf("%s is %g, want %g", series, got, value))
			}
		}
		if len(wrong) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(strings.Join(wrong, "\n"))
		}
	}
}

func TestServesMetrics(t *testing.T) {
	tr := startRelay(t, Config{})

	response, err := http.Get(tr.httpURL("/metrics"))
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer response.Body.Close()
	if got := response.Header.Get("Content-Type"); response.StatusCode != http.StatusOK ||
		got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("got %d with Content-Type %q", response.StatusCode, got)
	}

	// The Go runtime and its process, as the library collects them.
	reported := tr.scrape(t)
	for _, series := range []string{
		"go_goroutines",
		"go_gc_duration_seconds_count",
		"go_memstats_heap_alloc_bytes",
		"process_cpu_seconds_total",
		"process_resident_memory_bytes",
	} {
		if _, ok := reported[series]; !ok {
			t.Errorf("/metrics does not report %s", series)
		}
	}

	// Every series of the relay is there before any connection, at zero.
	want := []string{
		"paseo_relay_active_sessions",
		`paseo_relay_active_websockets{role="client"}`,
		`paseo_relay_active_websockets{role="control"}`,
		`paseo_relay_active_websockets{role="data"}`,
		"paseo_relay_bytes_forwarded_total",
		`paseo_relay_connection_rejections_total{reason="invalid_role"}`,
		`paseo_relay_connection_rejections_total{reason="invalid_version"}`,
		`paseo_relay_connection_rejections_total{reason="missing_server_id"}`,
		`paseo_relay_connection_rejections_total{reason="upgrade_failed"}`,
		`paseo_relay_connections_total{role="client"}`,
		`paseo_relay_connections_total{role="control"}`,
		`paseo_relay_connections_total{role="data"}`,
		"paseo_relay_frames_forwarded_total",
	}
	if got := tr.stats.set.ListMetricNames(); !slices.Equal(got, want) {
		t.Fatalf("the relay reports %q, want %q", got, want)
	}
	idle := make(map[string]float64, len(want))
	for _, series := range want {
		idle[series] = 0
	}
	expectMetrics(t, tr, idle)
}

func TestMetricsCountSockets(t *testing.T) {
	tr := startRelay(t, Config{})
	control, client, data, _ := tr.connectPair(t, "srv_a")
	// A round trip gives the relay time to register every socket it took.
	send(t, client, websocket.TextMessage, []byte(hello))
	expectMessage(t, data, websocket.TextMessage, []byte(hello))
	// A daemon that no client has reached holds nothing but a control socket.
	other := tr.dialControl(t, "srv_b")
	expectEvent(t, other, "sync")

	expectMetrics(t, tr, map[string]float64{
		"paseo_relay_active_sessions":                   2,
		`paseo_relay_active_websockets{role="control"}`: 2,
		`paseo_relay_active_websockets{role="data"}`:    1,
		`paseo_relay_active_websockets{role="client"}`:  1,
		`paseo_relay_connections_total{role="control"}`: 2,
		`paseo_relay_connections_total{role="data"}`:    1,
		`paseo_relay_connections_total{role="client"}`:  1,
	})

	// A connection that ends takes its two sockets with it.
	client.Close()
	expectClose(t, data, websocket.CloseGoingAway, reasonClientDisconnected)
	expectEvent(t, control, "disconnected")
	expectMetrics(t, tr, map[string]float64{
		"paseo_relay_active_sessions":                   2,
		`paseo_relay_active_websockets{role="control"}`: 2,
		`paseo_relay_active_websockets{role="data"}`:    0,
		`paseo_relay_active_websockets{role="client"}`:  0,
	})

	// A daemon that leaves takes its session with it.
	other.Close()
	expectMetrics(t, tr, map[string]float64{
		"paseo_relay_active_sessions":                   1,
		`paseo_relay_active_websockets{role="control"}`: 1,
	})

	// An upgrade the relay refuses is counted by reason.
	refused := map[string]string{
		"role=server&v=2":                "missing_server_id",
		"role=daemon&serverId=srv_a&v=2": "invalid_role",
		"role=server&serverId=srv_a&v=1": "invalid_version",
	}
	for query := range refused {
		_, response, err := websocket.DefaultDialer.Dial(tr.base+"/ws?"+query, nil)
		if err == nil || response.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET /ws?%s: got %v, want 400", query, err)
		}
	}
	// So is a request that passes the checks but is no WebSocket upgrade.
	response, err := http.Get(tr.httpURL("/ws?serverId=srv_a&role=server&v=2"))
	if err != nil {
		t.Fatalf("GET /ws: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("a plain GET /ws got %d, want 400", response.StatusCode)
	}

	expectMetrics(t, tr, map[string]float64{
		`paseo_relay_connection_rejections_total{reason="invalid_role"}`:      1,
		`paseo_relay_connection_rejections_total{reason="invalid_version"}`:   1,
		`paseo_relay_connection_rejections_total{reason="missing_server_id"}`: 1,
		`paseo_relay_connection_rejections_total{reason="upgrade_failed"}`:    1,
	})
}

func TestMetricsCountForwardedPayload(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")
	client := tr.dialClient(t, "srv_a")
	id := expectEvent(t, control, "connected").ConnectionID

	// A frame is counted once the relay writes it, not while it waits for the
	// data socket.
	send(t, client, websocket.TextMessage, []byte(hello))
	tr.waitForBuffered(t, "srv_a", id, 1)
	expectMetrics(t, tr, map[string]float64{
		"paseo_relay_frames_forwarded_total": 0,
		"paseo_relay_bytes_forwarded_total":  0,
	})

	data := tr.dialData(t, "srv_a", id)
	expectMessage(t, data, websocket.TextMessage, []byte(hello))
	send(t, client, websocket.BinaryMessage, ciphertext)
	expectMessage(t, data, websocket.BinaryMessage, ciphertext)
	// Control notifications are the relay's own, not payload.
	const ready = `{"type":"e2ee_ready","protected":{"v":1,"message":"AAECAwQ="}}`
	send(t, data, websocket.TextMessage, []byte(ready))
	expectMessage(t, client, websocket.TextMessage, []byte(ready))

	expectMetrics(t, tr, map[string]float64{
		"paseo_relay_frames_forwarded_total": 3,
		"paseo_relay_bytes_forwarded_total":  float64(len(hello) + len(ciphertext) + len(ready)),
	})
}

func TestMetricsStayExactWhileRouting(t *testing.T) {
	tr := startRelay(t, Config{})
	control := tr.dialControl(t, "srv_a")
	expectEvent(t, control, "sync")

	// A scrape takes the registry lock the handlers take, so it has to keep
	// working while they are busy.
	stop := make(chan struct{})
	var scraping sync.WaitGroup
	scraping.Add(1)
	go func() {
		defer scraping.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			response, err := http.Get(tr.httpURL("/metrics"))
			if err != nil {
				t.Errorf("GET /metrics: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, response.Body)
			response.Body.Close()
		}
	}()

	const clients = 8
	const messages = 20
	const size = 4096
	var routing sync.WaitGroup
	for i := range clients {
		client := tr.dialClient(t, "srv_a")
		data := tr.dialData(t, "srv_a", expectEvent(t, control, "connected").ConnectionID)
		payload := bytes.Repeat([]byte{byte(i)}, size)

		routing.Add(2)
		go func() {
			defer routing.Done()
			for range messages {
				if err := writeMessage(client, websocket.BinaryMessage, payload); err != nil {
					t.Errorf("client %d: %v", i, err)
					return
				}
			}
		}()
		go func() {
			defer routing.Done()
			for range messages {
				if err := receiveMessage(data, websocket.BinaryMessage, payload); err != nil {
					t.Errorf("data socket %d: %v", i, err)
					return
				}
			}
		}()
	}
	routing.Wait()
	close(stop)
	scraping.Wait()

	expectMetrics(t, tr, map[string]float64{
		"paseo_relay_active_sessions":                   1,
		`paseo_relay_active_websockets{role="control"}`: 1,
		`paseo_relay_active_websockets{role="data"}`:    float64(clients),
		`paseo_relay_active_websockets{role="client"}`:  float64(clients),
		"paseo_relay_frames_forwarded_total":            float64(clients * messages),
		"paseo_relay_bytes_forwarded_total":             float64(clients * messages * size),
	})
}
