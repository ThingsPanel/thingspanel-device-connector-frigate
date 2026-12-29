package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	sdk "github.com/thingspanel/device-connector-sdk-go"
)

func TestFrigateConfigAuthAndDiscoveryPagination(t *testing.T) {
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/config" {
			t.Errorf("path = %s", r.URL.Path)
		}
		auth = r.Header.Get("Authorization")
		fmt.Fprint(w, `{"cameras":{"cam-a":{"friendly_name":"A"},"cam-b":{"friendly_name":"B"},"cam-c":{"friendly_name":"C"}}}`)
	}))
	defer srv.Close()
	h := newHandler(sdk.ConnectorInfo{})
	baseCfg := map[string]any{"base_url": srv.URL, "api_token": "secret", "mqtt_broker": "tcp://127.0.0.1:1883"}
	resp, err := h.ListDevices(context.Background(), sdk.DeviceListRequest{Voucher: marshal(baseCfg), Page: 2, PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer secret" {
		t.Fatalf("auth header = %q", auth)
	}
	if resp.Total != 3 || len(resp.List) != 1 {
		t.Fatalf("page 2 response = total %d list %#v", resp.Total, resp.List)
	}
	resp2, err := h.ListDevices(context.Background(), sdk.DeviceListRequest{Voucher: marshal(baseCfg), Page: 2, PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if resp.List[0].DeviceNumber != resp2.List[0].DeviceNumber {
		t.Fatal("device number changed between identical discovery runs")
	}
	all, err := h.ListDevices(context.Background(), sdk.DeviceListRequest{Voucher: marshal(baseCfg), Page: 1, PageSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, d := range all.List {
		if seen[d.DeviceNumber] {
			t.Fatalf("device number collision %q", d.DeviceNumber)
		}
		seen[d.DeviceNumber] = true
	}
}

func TestFrigateEventEndLookup(t *testing.T) {
	var auth, method, requestedPath string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, method, requestedPath = r.Header.Get("Authorization"), r.Method, r.URL.Path
		switch r.URL.Path {
		case "/api/events/finished":
			fmt.Fprint(w, `{"camera":"front","end_time":42.5}`)
		case "/api/events/wrong-camera":
			fmt.Fprint(w, `{"camera":"back","end_time":42.5}`)
		case "/api/events/missing":
			w.WriteHeader(http.StatusNotFound)
		case "/api/events/unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
		case "/api/events/bad-json":
			fmt.Fprint(w, `no`)
		case "/api/events/redirect":
			http.Redirect(w, r, "/api/events/finished", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer s.Close()
	c, err := newServiceClient(map[string]any{"base_url": s.URL, "api_token": "lookup-secret"})
	if err != nil {
		t.Fatal(err)
	}
	end, err := c.eventEnd(context.Background(), "finished", "front")
	if err != nil || end == nil || *end != 42.5 {
		t.Fatalf("matching ended event lookup = %v, %v", end, err)
	}
	if auth != "Bearer lookup-secret" || method != http.MethodGet || requestedPath != "/api/events/finished" {
		t.Fatalf("lookup request method/path/auth = %q %q %q", method, requestedPath, auth)
	}
	end, err = c.eventEnd(context.Background(), "wrong-camera", "front")
	if err != nil || end != nil {
		t.Fatalf("camera mismatch must be ignored, got %v, %v", end, err)
	}
	end, err = c.eventEnd(context.Background(), "missing", "front")
	if err != nil || end != nil {
		t.Fatalf("404 should mean unavailable event, got %v, %v", end, err)
	}
	for _, id := range []string{"unauthorized", "bad-json", "redirect"} {
		if _, err = c.eventEnd(context.Background(), id, "front"); err == nil {
			t.Errorf("lookup %s should return an error", id)
		}
	}
}

func TestFrigateDiscoveryRejectsRedirect(t *testing.T) {
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("redirect destination received request") }))
	defer destination.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL+"/api/config", http.StatusFound)
	}))
	defer source.Close()
	c, err := newServiceClient(map[string]any{"base_url": source.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.devices(context.Background()); err == nil {
		t.Fatal("redirect response accepted")
	}
}

func TestFrigateConfigRejectsInvalidResponses(t *testing.T) {
	for name, body := range map[string]string{"bad_json": "not-json", "no_cameras": "{}"} {
		t.Run(name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) }))
			defer s.Close()
			c, err := newServiceClient(map[string]any{"base_url": s.URL})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = c.devices(context.Background()); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
}
