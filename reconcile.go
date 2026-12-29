package main

import (
	"context"
	"encoding/json"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"log/slog"
	"os"
	"strings"
	"time"
)

func getenv(key string) string { return strings.TrimSpace(os.Getenv(key)) }
func parseMap(input any) map[string]any {
	m := map[string]any{}
	switch x := input.(type) {
	case string:
		_ = json.Unmarshal([]byte(x), &m)
	case map[string]any:
		m = clone(x)
	}
	return m
}
func sameConfig(a, b map[string]any) bool { return marshal(a) == marshal(b) }
func reconcileOnce(ctx context.Context, p *sdk.PlatformClient, h *handler) error {
	raw, err := p.ServiceAccessList(ctx)
	if err != nil {
		return err
	}
	var accesses []struct {
		Voucher any `json:"voucher"`
		Devices []struct {
			ID      string `json:"id"`
			Number  string `json:"device_number"`
			Config  any    `json:"protocol_config"`
			Voucher any    `json:"voucher"`
		} `json:"devices"`
	}
	if err = json.Unmarshal(raw, &accesses); err != nil {
		return err
	}
	before, tokens := h.snapshot()
	retained := map[string]bool{}
	for _, access := range accesses {
		for _, device := range access.Devices {
			if device.ID == "" {
				continue
			}
			cfg := parseMap(access.Voucher)
			for k, v := range parseMap(device.Config) {
				cfg[k] = v
			}
			cfg["device_number"] = device.Number
			token := value(parseMap(device.Voucher), "username")
			if token == "" {
				continue
			}
			if old, exists := before[device.ID]; exists && tokens[device.ID] == token && sameConfig(old, cfg) {
				retained[device.ID] = true
				continue
			}
			if err = h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: device.ID, DeviceConfig: cfg, AccessToken: token}); err == nil {
				retained[device.ID] = true
			} else {
				slog.Warn("Frigate binding rejected", "device_id", device.ID)
			}
		}
	}
	for id := range before {
		if !retained[id] {
			_ = h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: id})
		}
	}
	return nil
}
func startReconciliation(ctx context.Context, p *sdk.PlatformClient, h *handler) {
	if h.info.BackendURL == "" {
		slog.Warn("Frigate managed reconciliation disabled: backend URL missing")
		return
	}
	interval := 60 * time.Second
	if d, err := time.ParseDuration(getenv("SERVICE_SYNC_INTERVAL")); err == nil && d >= 5*time.Second {
		interval = d
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := reconcileOnce(ctx, p, h); err != nil {
			if sdk.IsAuthFailure(err) {
				bindings, _ := h.snapshot()
				for id := range bindings {
					_ = h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: id})
				}
				slog.Error("Frigate runtime authorization rejected; all bindings stopped")
				return
			}
			slog.Warn("Frigate binding reconciliation failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-h.reconcile:
		}
	}
}
