package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

// Opt in with FRIGATE_TEST_MQTT=tcp://127.0.0.1:59283 and use an isolated broker.
func TestMQTTFrigateLifecycle(t *testing.T) {
	broker := strings.TrimSpace(os.Getenv("FRIGATE_TEST_MQTT"))
	if broker == "" {
		t.Skip("FRIGATE_TEST_MQTT is unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	prefix := "frigate-test-" + suffix
	deviceID := "frigate-test-" + suffix
	upstreamHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"cameras":{"cam":{"friendly_name":"Synthetic camera"}}}`)
	}))
	defer upstreamHTTP.Close()
	h := newHandler(sdk.ConnectorInfo{InstanceID: "integration-" + suffix, MQTTBroker: broker})
	cfg := map[string]any{"base_url": upstreamHTTP.URL, "mqtt_broker": broker, "topic_prefix": prefix, "remote_id": "cam"}
	if err := h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: deviceID, DeviceConfig: cfg, AccessToken: "integration-token"}); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	t.Setenv("FRIGATE_STATE_DIR", state)
	var mu sync.Mutex
	var received []eventMessage
	var telemetry int
	opts := mqtt.NewClientOptions().AddBroker(broker).SetClientID("fg-test-" + suffix).SetConnectTimeout(2 * time.Second)
	platform := mqtt.NewClient(opts)
	if tok := platform.Connect(); !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("connect isolated broker: %v", tok.Error())
	}
	defer platform.Disconnect(100)
	if tok := platform.Subscribe("devices/event/+", 1, func(_ mqtt.Client, m mqtt.Message) {
		var e eventMessage
		if json.Unmarshal(m.Payload(), &e) == nil {
			mu.Lock()
			received = append(received, e)
			mu.Unlock()
		}
	}); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatal("subscribe event topic failed")
	}
	if tok := platform.Subscribe("devices/telemetry", 1, func(_ mqtt.Client, _ mqtt.Message) { mu.Lock(); telemetry++; mu.Unlock() }); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatal("subscribe telemetry failed")
	}
	seed := eventPayload(t, "new", "retained-history", "cam", 1, []string{"old"}, nil)
	if tok := platform.Publish(prefix+"/events", 1, true, seed); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatal("could not seed retained synthetic event")
	}
	go h.runTelemetry(ctx)
	publish := func(topic string, payload []byte, retained bool) {
		t.Helper()
		tok := platform.Publish(topic, 1, retained, payload)
		if !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
			t.Fatalf("publish synthetic topic %s failed", topic)
		}
	}
	publish(prefix+"/available", []byte("online"), true)
	publish(prefix+"/cam/status/detect", []byte("online"), true)
	waitFor := func(label string, pred func() bool) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			ok := pred()
			mu.Unlock()
			if ok {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("timeout waiting for %s", label)
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Fatalf("timeout waiting for %s", label)
	}
	waitFor("worker telemetry", func() bool { return telemetry > 0 })
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	for _, e := range received {
		if e.Params["event_id"] == "retained-history" {
			mu.Unlock()
			t.Fatal("worker replayed a retained historical event")
		}
	}
	mu.Unlock()
	newEvent := func(typ string, frame float64, z []string) []byte {
		return eventPayload(t, typ, "object-1", "cam", frame, z, nil)
	}
	publish(prefix+"/events", newEvent("new", 1, []string{"entry"}), false)
	waitFor("object start", func() bool {
		for _, e := range received {
			if e.Method == "object_start" {
				return true
			}
		}
		return false
	})
	publish(prefix+"/events", newEvent("new", 1, []string{"entry"}), false) // duplicate
	publish(prefix+"/events", newEvent("update", 2, []string{"inside"}), false)
	publish(prefix+"/events", eventPayload(t, "end", "object-1", "cam", 3, nil, floatPtr(3)), false)
	waitFor("event lifecycle", func() bool {
		has := map[string]bool{}
		counts := map[string]int{}
		for _, e := range received {
			has[e.Method] = true
			counts[e.Method]++
		}
		return has["object_update"] && has["object_end"] && counts["zone_exit"] >= 2 && counts["zone_enter"] >= 2
	})
	mu.Lock()
	counts := map[string]int{}
	for _, e := range received {
		counts[e.Method]++
	}
	gotTelemetry := telemetry
	mu.Unlock()
	if counts["object_start"] != 1 {
		t.Fatalf("duplicate start count %d", counts["object_start"])
	}
	if counts["zone_enter"] != 2 {
		t.Fatalf("zone entry count %d", counts["zone_enter"])
	}
	if counts["zone_exit"] != 2 {
		t.Fatalf("zone exit count %d", counts["zone_exit"])
	}
	if gotTelemetry == 0 {
		t.Fatal("worker did not publish telemetry")
	}
	// Restart the worker and replay the ended object. Its persisted tombstone must suppress it.
	if err := h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: deviceID}); err != nil {
		t.Fatal(err)
	}
	if err := h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: deviceID, DeviceConfig: cfg, AccessToken: "integration-token"}); err != nil {
		t.Fatal(err)
	}
	waitFor("restarted worker telemetry", func() bool { return telemetry >= gotTelemetry+1 })
	mu.Lock()
	before := len(received)
	mu.Unlock()
	publish(prefix+"/events", newEvent("new", 1, []string{"entry"}), false)
	time.Sleep(400 * time.Millisecond)
	mu.Lock()
	afterReplay := len(received)
	mu.Unlock()
	if afterReplay != before {
		t.Fatalf("restarted worker replayed ended object: before=%d after=%d", before, afterReplay)
	}
	// Removing binding stops worker delivery. Verify a subsequent event is not forwarded.
	if err := h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: deviceID}); err != nil {
		t.Fatal(err)
	}
	publish(prefix+"/events", eventPayload(t, "new", "after-delete", "cam", 4, nil, nil), false)
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	after := len(received)
	mu.Unlock()
	if after != afterReplay {
		t.Fatalf("events arrived after unbind: before=%d after=%d", afterReplay, after)
	}
}

func floatPtr(v float64) *float64 { return &v }
