package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

// Opt in with FRIGATE_TEST_BROKER_BIN=/path/to/mosquitto. The test starts and
// stops only the child process it owns, on a temporary loopback listener.
func TestMQTTBrokerReconnect(t *testing.T) {
	bin := strings.TrimSpace(os.Getenv("FRIGATE_TEST_BROKER_BIN"))
	if bin == "" {
		t.Skip("FRIGATE_TEST_BROKER_BIN is unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	port, err := unusedLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	broker := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	tmp := t.TempDir()
	conf := filepath.Join(tmp, "mosquitto.conf")
	if err := os.WriteFile(conf, []byte(fmt.Sprintf("listener %d 127.0.0.1\nallow_anonymous true\npersistence false\n", port)), 0600); err != nil {
		t.Fatal(err)
	}
	brokerLog, err := os.Create(filepath.Join(tmp, "broker.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer brokerLog.Close()
	startBroker := func() *exec.Cmd {
		t.Helper()
		cmd := exec.Command(bin, "-c", conf)
		cmd.Stdout = brokerLog
		cmd.Stderr = brokerLog
		if err := cmd.Start(); err != nil {
			t.Fatalf("start isolated mosquitto: %v", err)
		}
		return cmd
	}
	stopBroker := func(cmd *exec.Cmd) {
		t.Helper()
		if cmd == nil || cmd.Process == nil {
			return
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
	child := startBroker()
	defer func() { stopBroker(child) }()
	waitBroker := func(label string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			conn, e := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 200*time.Millisecond)
			if e == nil {
				conn.Close()
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("deadline waiting for broker %s", label)
			case <-time.After(100 * time.Millisecond):
			}
		}
		raw, _ := os.ReadFile(filepath.Join(tmp, "broker.log"))
		t.Logf("broker startup diagnostics: %.2000s", raw)
		t.Fatalf("timed out waiting for broker %s", label)
	}
	waitBroker("startup")

	prefix, deviceID := "frigate-reconnect-"+suffix, "frigate-reconnect-"+suffix
	upstreamHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"cameras":{"cam":{"friendly_name":"Reconnect camera"}}}`)
	}))
	defer upstreamHTTP.Close()
	h := newHandler(sdk.ConnectorInfo{InstanceID: "reconnect-" + suffix, MQTTBroker: broker})
	cfg := map[string]any{"base_url": upstreamHTTP.URL, "mqtt_broker": broker, "topic_prefix": prefix, "remote_id": "cam"}
	if err := h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: deviceID, DeviceConfig: cfg, AccessToken: "reconnect-token"}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FRIGATE_STATE_DIR", filepath.Join(tmp, "state"))

	var mu sync.Mutex
	var received []eventMessage
	var telemetryMaxConnections int
	var collector mqtt.Client
	collectorOpts := mqtt.NewClientOptions().AddBroker(broker).SetClientID("fg-reconnect-collector-" + suffix).SetConnectTimeout(2 * time.Second).SetAutoReconnect(true).SetConnectRetry(true)
	collectorOpts.OnConnect = func(c mqtt.Client) {
		c.Subscribe("devices/event/+", 1, func(_ mqtt.Client, m mqtt.Message) {
			var e eventMessage
			if json.Unmarshal(m.Payload(), &e) == nil {
				mu.Lock()
				received = append(received, e)
				mu.Unlock()
			}
		})
		c.Subscribe("devices/telemetry", 1, func(_ mqtt.Client, m mqtt.Message) {
			var v map[string]any
			if json.Unmarshal(m.Payload(), &v) == nil {
				mu.Lock()
				if n, ok := v["mqtt_connections"].(float64); ok && int(n) > telemetryMaxConnections {
					telemetryMaxConnections = int(n)
				}
				mu.Unlock()
			}
		})
	}
	collector = mqtt.NewClient(collectorOpts)
	if tok := collector.Connect(); !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("collector connect: %v", tok.Error())
	}
	defer collector.Disconnect(100)
	go h.runTelemetry(ctx)
	waitFor := func(label string, pred func() bool) {
		t.Helper()
		for {
			mu.Lock()
			ok := pred()
			mu.Unlock()
			if ok {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("deadline waiting for %s", label)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	waitFor("initial worker telemetry", func() bool { return telemetryMaxConnections >= 1 })
	publish := func(typ string, frame float64, zones []string) {
		t.Helper()
		payload := eventPayload(t, typ, "persistent-object", "cam", frame, zones, nil)
		for {
			if collector.IsConnected() {
				tok := collector.Publish(prefix+"/events", 1, false, payload)
				if tok.WaitTimeout(2*time.Second) && tok.Error() == nil {
					return
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("deadline publishing %s after reconnect", typ)
			case <-time.After(150 * time.Millisecond):
			}
		}
	}
	// Ensure broker subscription is live by waiting for the start event.
	publish("new", 1, []string{"gate"})
	waitFor("initial start", func() bool {
		for _, e := range received {
			if e.Method == "object_start" {
				return true
			}
		}
		return false
	})

	stopBroker(child)
	child = nil
	// Give both MQTT clients time to observe the outage before restarting the same port.
	time.Sleep(1200 * time.Millisecond)
	child = startBroker()
	waitBroker("restart")
	waitFor("upstream MQTT reconnection count", func() bool { return telemetryMaxConnections >= 2 })
	publish("new", 1, []string{"gate"}) // duplicate, must remain suppressed after reconnect
	publish("update", 2, []string{"inside"})
	end := 3.0
	endPayload := eventPayload(t, "end", "persistent-object", "cam", 3, nil, &end)
	for {
		if collector.IsConnected() {
			tok := collector.Publish(prefix+"/events", 1, false, endPayload)
			if tok.WaitTimeout(2*time.Second) && tok.Error() == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("deadline publishing end after broker restart")
		case <-time.After(150 * time.Millisecond):
		}
	}
	waitFor("post-reconnect terminal events", func() bool {
		counts := map[string]int{}
		for _, e := range received {
			counts[e.Method]++
		}
		return counts["object_update"] == 1 && counts["object_end"] == 1 && counts["zone_exit"] >= 2
	})
	mu.Lock()
	counts := map[string]int{}
	for _, e := range received {
		counts[e.Method]++
	}
	connections := telemetryMaxConnections
	mu.Unlock()
	if counts["object_start"] != 1 || counts["object_update"] != 1 || counts["object_end"] != 1 || counts["zone_enter"] != 2 || counts["zone_exit"] != 2 {
		t.Fatalf("unexpected reconnect event counts %#v", counts)
	}
	if connections < 2 {
		t.Fatalf("worker did not reconnect, mqtt_connections=%d", connections)
	}
	t.Logf("passed MQTT reconnect lifecycle: start=%d update=%d end=%d zone_enter=%d zone_exit=%d mqtt_connections=%d", counts["object_start"], counts["object_update"], counts["object_end"], counts["zone_enter"], counts["zone_exit"], connections)
}

func unusedLoopbackPort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
