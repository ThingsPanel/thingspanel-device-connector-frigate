package main

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const httpTimeout = 10 * time.Second

func upstreamConfig(cfg map[string]any) (string, string, error) {
	broker := value(cfg, "mqtt_broker")
	u, err := url.Parse(broker)
	if err != nil || (u.Scheme != "tcp" && u.Scheme != "ssl") || u.Hostname() == "" || u.Port() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", "", errors.New("mqtt_broker must be tcp://host:port or ssl://host:port, without embedded credentials")
	}
	prefix := strings.Trim(value(cfg, "topic_prefix"), "/")
	if prefix == "" {
		prefix = "frigate"
	}
	if len(prefix) > 128 || strings.ContainsAny(prefix, "+#\x00\r\n") {
		return "", "", errors.New("invalid MQTT topic_prefix")
	}
	return broker, prefix, nil
}

type worker struct {
	cancel        context.CancelFunc
	done          chan struct{}
	mu            sync.Mutex
	online        bool
	role          string
	httpOK        bool
	pipelineError bool
	connections   int
	resync        bool
	started       time.Time
}

func (h *handler) runTelemetry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, w := range h.workers {
			w.cancel()
		}
		for _, w := range h.workers {
			<-w.done
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.mu.Lock()
			for id, cfg := range h.bound {
				if previous := h.workers[id]; previous != nil {
					select {
					case <-previous.done:
						if time.Since(previous.started) < 10*time.Second {
							continue
						}
						delete(h.workers, id)
					default:
						continue
					}
				}
				if h.tokens[id] == "" || h.info.MQTTBroker == "" {
					continue
				}
				wctx, cancel := context.WithCancel(ctx)
				w := &worker{cancel: cancel, done: make(chan struct{}), started: time.Now()}
				h.workers[id] = w
				go w.run(wctx, h.info.MQTTBroker, h.info.InstanceID, id, h.tokens[id], clone(cfg))
			}
			h.mu.Unlock()
		}
	}
}
func waitToken(ctx context.Context, t mqtt.Token) bool {
	select {
	case <-ctx.Done():
		return false
	case <-t.Done():
		return t.Error() == nil
	case <-time.After(5 * time.Second):
		return false
	}
}
func (w *worker) run(ctx context.Context, platformBroker, instance, id, token string, cfg map[string]any) {
	defer close(w.done)
	stateDir := getenv("FRIGATE_STATE_DIR")
	if stateDir == "" {
		stateDir = "/data"
	}
	// Credentials are excluded from journal identity, but endpoint/camera changes use separate state.
	stateKey := digest(id + "\x00" + value(cfg, "base_url") + "\x00" + value(cfg, "mqtt_broker") + "\x00" + value(cfg, "topic_prefix") + "\x00" + value(cfg, "remote_id"))
	e, err := openEngine(filepath.Join(stateDir, stateKey+".json"))
	if err != nil {
		slog.Error("Frigate journal unavailable; worker stopped", "device_id", id)
		return
	}
	broker, prefix, _ := upstreamConfig(cfg)
	camera := value(cfg, "remote_id")
	platformOpts := mqtt.NewClientOptions().AddBroker(platformBroker).SetClientID("fg-p-"+digest(instance + id)[:22]).SetUsername(token).SetConnectTimeout(3*time.Second).SetAutoReconnect(true).SetConnectRetry(false).SetKeepAlive(20*time.Second).SetWill("devices/status/"+id, "0", 1, false)
	platform := mqtt.NewClient(platformOpts)
	defer platform.Disconnect(100)

	var callbackGate sync.Mutex
	accepting := true
	receive := func(c mqtt.Client, msg mqtt.Message) {
		callbackGate.Lock()
		defer callbackGate.Unlock()
		if !accepting || ctx.Err() != nil {
			return
		}
		switch msg.Topic() {
		case prefix + "/events":
			if !msg.Retained() {
				if err := e.apply(camera, msg.Payload()); err != nil {
					w.mu.Lock()
					w.pipelineError = true
					w.mu.Unlock()
					slog.Warn("Frigate event rejected or journal unavailable", "device_id", id)
					if errors.Is(err, errJournalWrite) || errors.Is(err, errJournalCapacity) {
						// Do not PUBACK uncommitted QoS1 input. A persistent session can
						// redeliver it after this binding reconnects and storage recovers.
						c.Disconnect(0)
						return
					}
				}
			}
		case prefix + "/available":
			w.mu.Lock()
			w.online = string(msg.Payload()) == "online"
			w.mu.Unlock()
		case prefix + "/" + camera + "/status/detect":
			w.mu.Lock()
			w.role = string(msg.Payload())
			w.mu.Unlock()
		}
		msg.Ack()
	}
	upstreamOpts := mqtt.NewClientOptions().AddBroker(broker).SetClientID("fg-u-" + digest(instance + stateKey)[:22]).SetUsername(value(cfg, "mqtt_username")).SetPassword(value(cfg, "mqtt_password")).SetConnectTimeout(3 * time.Second).SetAutoReconnect(true).SetConnectRetry(false).SetCleanSession(false).SetResumeSubs(true).SetKeepAlive(20 * time.Second).SetAutoAckDisabled(true).SetDefaultPublishHandler(receive)
	upstreamOpts.OnConnectionLost = func(_ mqtt.Client, _ error) { w.mu.Lock(); w.online = false; w.role = ""; w.mu.Unlock() }
	upstreamOpts.OnConnect = func(c mqtt.Client) {
		w.mu.Lock()
		w.online = false
		w.role = ""
		w.connections++
		w.resync = true
		w.mu.Unlock()
		topics := map[string]byte{prefix + "/available": 1, prefix + "/events": 1, prefix + "/" + camera + "/status/detect": 1}
		if !waitToken(ctx, c.SubscribeMultiple(topics, nil)) {
			w.mu.Lock()
			w.pipelineError = true
			w.mu.Unlock()
		}
	}
	upstream := mqtt.NewClient(upstreamOpts)
	defer upstream.Disconnect(100)
	// A worker may not release its journal to a replacement worker until the
	// last callback is complete. Late callbacks see accepting=false.
	defer func() { callbackGate.Lock(); accepting = false; callbackGate.Unlock() }()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	nextHTTP := time.Time{}
	recoveryOffset := 0
	defer func() {
		if platform.IsConnected() {
			waitToken(context.Background(), platform.Publish("devices/status/"+id, 1, false, "0"))
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if !upstream.IsConnectionOpen() && !upstream.IsConnected() {
			waitToken(ctx, upstream.Connect())
		}
		if !platform.IsConnectionOpen() && !platform.IsConnected() {
			waitToken(ctx, platform.Connect())
		}
		w.mu.Lock()
		resync := w.resync
		w.resync = false
		w.mu.Unlock()
		if resync || time.Now().After(nextHTTP) {
			c, _ := newServiceClient(cfg)
			cams, err := c.devices(ctx)
			_, found := cams[camera]
			w.mu.Lock()
			w.httpOK = err == nil && found
			w.mu.Unlock()
			if err == nil && found {
				lookupCtx, done := context.WithTimeout(ctx, 3*time.Second)
				known, next := e.active(recoveryOffset, 16)
				recoveryOffset = next
				for _, a := range known {
					if lookupCtx.Err() != nil {
						break
					}
					end, lookupErr := c.eventEnd(lookupCtx, a.ID, camera)
					if lookupErr != nil || end == nil || *end < a.FrameTime {
						continue
					}
					a.EndTime = end
					a.FrameTime = *end
					if applyErr := e.apply(camera, []byte(marshal(envelope{Type: "end", After: a, Recovered: true}))); applyErr != nil {
						w.mu.Lock()
						w.pipelineError = true
						w.mu.Unlock()
					}
				}
				done()
			}
			nextHTTP = time.Now().Add(30 * time.Second)
		}
		if platform.IsConnected() {
			// Bounded flush: cancellation and binding revocation are checked for every event.
			for n := 0; n < 16; n++ {
				select {
				case <-ctx.Done():
					return
				default:
				}
				msg, ok := e.peek()
				if !ok {
					break
				}
				if !waitToken(ctx, platform.Publish("devices/event/"+msg.SourceID, 1, false, marshal(msg))) {
					break
				}
				if e.ack(msg.SourceID) != nil {
					w.mu.Lock()
					w.pipelineError = true
					w.mu.Unlock()
					break
				}
			}
			w.mu.Lock()
			online, role, httpOK, pipe, connections := w.online, w.role, w.httpOK, w.pipelineError, w.connections
			w.mu.Unlock()
			connected := upstream.IsConnected()
			status := "0"
			if connected && online && role == "online" && httpOK {
				status = "1"
			}
			data := map[string]any{"frigate_available": online, "mqtt_connected": connected, "http_available": httpOK, "detection_status": role, "stream_health_known": role != "", "event_pipeline_error": pipe, "mqtt_connections": connections, "observed_at": time.Now().UTC().Format(time.RFC3339Nano)}
			waitToken(ctx, platform.Publish("devices/telemetry", 1, false, marshal(data)))
			waitToken(ctx, platform.Publish("devices/status/"+id, 1, false, status))
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Ensure the runtime can persist event deduplication before accepting traffic.
func checkStateDir() error {
	dir := getenv("FRIGATE_STATE_DIR")
	if dir == "" {
		dir = "/data"
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".write-check-*")
	if err != nil {
		return err
	}
	name := f.Name()
	f.Close()
	return os.Remove(name)
}
