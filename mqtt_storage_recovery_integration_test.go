package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

// This test intentionally makes only its private journal path unwritable. The
// QoS1 source message must be retried once storage has been restored.
func TestMQTTJournalWriteFailureRedelivery(t *testing.T) {
	broker := strings.TrimSpace(os.Getenv("FRIGATE_TEST_MQTT"))
	if broker == "" {
		t.Skip("FRIGATE_TEST_MQTT is unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	prefix, deviceID := "frigate-disk-test-"+suffix, "frigate-disk-test-"+suffix
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/config" {
			fmt.Fprint(w, `{"cameras":{"cam":{"friendly_name":"Disk recovery camera"}}}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer httpServer.Close()
	h := newHandler(sdk.ConnectorInfo{InstanceID: "disk-recovery-" + suffix, MQTTBroker: broker})
	cfg := map[string]any{"base_url": httpServer.URL, "mqtt_broker": broker, "topic_prefix": prefix, "remote_id": "cam"}
	if err := h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: deviceID, DeviceConfig: cfg, AccessToken: "disk-recovery-token"}); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	t.Setenv("FRIGATE_STATE_DIR", stateDir)
	if err := os.Mkdir(stateDir, 0700); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var received []eventMessage
	var telemetry int
	collectorOpts := mqtt.NewClientOptions().AddBroker(broker).SetClientID("fg-disk-collector-" + suffix).SetConnectTimeout(3 * time.Second).SetAutoReconnect(true).SetConnectRetry(true)
	collectorOpts.OnConnect = func(c mqtt.Client) {
		c.Subscribe("devices/event/+", 1, func(_ mqtt.Client, m mqtt.Message) {
			var e eventMessage
			if json.Unmarshal(m.Payload(), &e) == nil {
				mu.Lock()
				received = append(received, e)
				mu.Unlock()
			}
		})
		c.Subscribe("devices/telemetry", 1, func(_ mqtt.Client, _ mqtt.Message) { mu.Lock(); telemetry++; mu.Unlock() })
	}
	collector := mqtt.NewClient(collectorOpts)
	if tok := collector.Connect(); !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("collector connection failed: %v", tok.Error())
	}
	defer collector.Disconnect(100)
	go h.runTelemetry(ctx)
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			ok := predicate()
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
		t.Fatalf("timed out waiting for %s", label)
	}
	wait("worker telemetry", func() bool { return telemetry > 0 })
	publish := func(typ string, frame float64, zones []string) {
		t.Helper()
		payload := eventPayload(t, typ, "disk-object", "cam", frame, zones, nil)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if collector.IsConnected() {
				tok := collector.Publish(prefix+"/events", 1, false, payload)
				if tok.WaitTimeout(time.Second) && tok.Error() == nil {
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("could not publish source %s event", typ)
	}
	publish("new", 1, []string{"entry"})
	wait("initial start delivery", func() bool {
		for _, e := range received {
			if e.Method == "object_start" && e.Params["event_id"] == "disk-object" {
				return true
			}
		}
		return false
	})

	backup := stateDir + ".backup"
	if err := os.Rename(stateDir, backup); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stateDir, []byte("block journal writes"), 0600); err != nil {
		t.Fatal(err)
	}
	publish("update", 2, []string{"inside"})
	workerState := func() (*worker, int, bool) {
		h.mu.RLock()
		w := h.workers[deviceID]
		h.mu.RUnlock()
		if w == nil {
			return nil, 0, false
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		return w, w.connections, w.pipelineError
	}
	failureDeadline := time.Now().Add(8 * time.Second)
	initialConnections := 0
	for time.Now().Before(failureDeadline) {
		_, connections, failed := workerState()
		if connections > initialConnections {
			initialConnections = connections
		}
		if failed {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	_, connections, failed := workerState()
	if !failed {
		t.Fatalf("worker did not report journal failure, mqtt_connections=%d", connections)
	}
	if connections < 1 {
		t.Fatalf("worker connection count unexpectedly %d", connections)
	}
	// Keep the journal path blocked through at least one automatic reconnect and
	// redelivery attempt, then restore the exact previously committed journal.
	reconnectDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(reconnectDeadline) {
		_, n, _ := workerState()
		if n >= connections+1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	_, retriedConnections, _ := workerState()
	if retriedConnections < connections+1 {
		t.Fatalf("worker did not reconnect to retry unacked message, connections=%d", retriedConnections)
	}
	if err := os.Remove(stateDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(backup, stateDir); err != nil {
		t.Fatal(err)
	}

	wait("redelivered update after storage recovery", func() bool {
		count := 0
		for _, e := range received {
			if e.Method == "object_update" && e.Params["event_id"] == "disk-object" {
				count++
			}
		}
		return count == 1
	})
	mu.Lock()
	updates := 0
	for _, e := range received {
		if e.Method == "object_update" && e.Params["event_id"] == "disk-object" {
			updates++
		}
	}
	mu.Unlock()
	if updates != 1 {
		t.Fatalf("retried update delivery count=%d", updates)
	}
	t.Logf("passed journal failure redelivery: update=%d worker reconnects=%d", updates, retriedConnections)
}
