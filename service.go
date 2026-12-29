package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"

	sdk "github.com/thingspanel/device-connector-sdk-go"
)

type camera struct {
	Name    string `json:"friendly_name"`
	Enabled *bool  `json:"enabled"`
}
type serviceClient struct {
	baseURL, token string
	http           *http.Client
}

func newServiceClient(cfg map[string]any) (*serviceClient, error) {
	base := strings.TrimRight(value(cfg, "base_url"), "/")
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("base_url must be an HTTP(S) URL without credentials, query or fragment")
	}
	return &serviceClient{baseURL: base, token: value(cfg, "api_token"), http: &http.Client{Timeout: httpTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *serviceClient) devices(ctx context.Context) (map[string]camera, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/config", nil)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("Frigate HTTP request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Frigate config returned HTTP %d", resp.StatusCode)
	}
	var out struct {
		Cameras map[string]camera `json:"cameras"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return nil, errors.New("invalid Frigate camera config")
	}
	if out.Cameras == nil {
		return nil, errors.New("Frigate config lacks cameras")
	}
	return out.Cameras, nil
}

type handler struct {
	info      sdk.ConnectorInfo
	mu        sync.RWMutex
	bound     map[string]map[string]any
	tokens    map[string]string
	workers   map[string]*worker
	reconcile chan struct{}
}

func newHandler(info sdk.ConnectorInfo) *handler {
	return &handler{info: info, bound: map[string]map[string]any{}, tokens: map[string]string{}, workers: map[string]*worker{}, reconcile: make(chan struct{}, 1)}
}
func (h *handler) FormConfig(context.Context) (sdk.FormConfig, error) {
	props := map[string]any{}
	for _, f := range []struct {
		k, t   string
		secret bool
	}{{"base_url", "Frigate HTTP 地址", false}, {"api_token", "HTTP Bearer JWT（受信内网可留空）", true}, {"mqtt_broker", "Frigate MQTT broker（tcp:// 或 ssl://）", false}, {"mqtt_username", "MQTT 用户名", false}, {"mqtt_password", "MQTT 密码", true}, {"topic_prefix", "Frigate topic_prefix（默认 frigate）", false}} {
		p := map[string]any{"type": "string", "title": f.t}
		if f.secret {
			p["inputType"] = "password"
		}
		props[f.k] = p
	}
	return sdk.FormConfig{Schema: map[string]any{"type": "object", "title": "Frigate 只读接入", "properties": props, "required": []string{"base_url", "mqtt_broker"}, "x-order": []string{"base_url", "api_token", "mqtt_broker", "mqtt_username", "mqtt_password", "topic_prefix"}}}, nil
}
func (h *handler) FormConfigFor(ctx context.Context, r sdk.FormConfigRequest) (sdk.FormConfig, error) {
	if r.FormType == "CFG" {
		return sdk.FormConfig{Schema: map[string]any{"type": "object", "title": "Frigate 摄像头", "properties": map[string]any{}}}, nil
	}
	return h.FormConfig(ctx)
}
func (h *handler) RawFormDataFor(_ context.Context, r sdk.FormConfigRequest) (any, bool, error) {
	if r.FormType == "VCRT" {
		return map[string]any{}, true, nil
	}
	return nil, false, nil
}
func (h *handler) ListDevices(ctx context.Context, req sdk.DeviceListRequest) (sdk.DeviceListResponse, error) {
	var cfg map[string]any
	if json.Unmarshal([]byte(req.Voucher), &cfg) != nil {
		return sdk.DeviceListResponse{}, errors.New("invalid access-point voucher")
	}
	c, err := newServiceClient(cfg)
	if err != nil {
		return sdk.DeviceListResponse{}, err
	}
	if _, _, err = upstreamConfig(cfg); err != nil {
		return sdk.DeviceListResponse{}, err
	}
	cams, err := c.devices(ctx)
	if err != nil {
		return sdk.DeviceListResponse{}, err
	}
	list := []sdk.DiscoveredDevice{}
	for id, cam := range cams {
		if !validName(id) || strings.ContainsAny(id, "/+#") {
			continue
		}
		name := cam.Name
		if name == "" {
			name = id
		}
		list = append(list, sdk.DiscoveredDevice{DeviceName: name, DeviceNumber: deviceNumber(c.baseURL + "/" + id), Description: "Frigate 摄像头识别事件（只读）", ProtocolConfig: marshal(map[string]any{"remote_id": id}), AdditionalInfo: marshal(map[string]any{"enabled": cam.Enabled})})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].DeviceNumber < list[j].DeviceNumber })
	page, size := req.Page, req.PageSize
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 10
	}
	if size > 1000 {
		size = 1000
	}
	start := len(list)
	if page <= (len(list)/size)+1 {
		start = (page - 1) * size
	}
	if start > len(list) {
		start = len(list)
	}
	end := start + size
	if end > len(list) {
		end = len(list)
	}
	return sdk.DeviceListResponse{Total: len(list), List: list[start:end]}, nil
}
func (h *handler) OnDeviceAdd(ctx context.Context, r sdk.DeviceAddRequest) error {
	return h.bind(ctx, r.DeviceID, r.DeviceConfig, r.AccessToken, true)
}
func (h *handler) OnConfigUpdate(ctx context.Context, r sdk.ConfigUpdateRequest) error {
	return h.bind(ctx, r.DeviceID, r.DeviceConfig, "", false)
}
func (h *handler) bind(_ context.Context, id string, cfg map[string]any, token string, replaceToken bool) error {
	if id == "" || !validName(value(cfg, "remote_id")) || strings.ContainsAny(value(cfg, "remote_id"), "/+#") {
		return errors.New("binding requires device and camera IDs")
	}
	if _, err := newServiceClient(cfg); err != nil {
		return err
	}
	if _, _, err := upstreamConfig(cfg); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if w := h.workers[id]; w != nil {
		w.cancel()
		<-w.done
		delete(h.workers, id)
	}
	h.bound[id] = clone(cfg)
	if replaceToken {
		h.tokens[id] = token
	}
	return nil
}
func (h *handler) OnDeviceDelete(_ context.Context, r sdk.DeviceDeleteRequest) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if w := h.workers[r.DeviceID]; w != nil {
		w.cancel()
		<-w.done
		delete(h.workers, r.DeviceID)
	}
	delete(h.bound, r.DeviceID)
	delete(h.tokens, r.DeviceID)
	return nil
}
func (h *handler) OnEvent(context.Context, sdk.EventNotification) error {
	select {
	case h.reconcile <- struct{}{}:
	default:
	}
	return nil
}
func (h *handler) snapshot() (map[string]map[string]any, map[string]string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	cfg := map[string]map[string]any{}
	tok := map[string]string{}
	for id, c := range h.bound {
		cfg[id] = clone(c)
		tok[id] = h.tokens[id]
	}
	return cfg, tok
}
func value(m map[string]any, k string) string { s, _ := m[k].(string); return strings.TrimSpace(s) }
func marshal(v any) string                    { b, _ := json.Marshal(v); return string(b) }
func clone(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = v
	}
	return out
}
func deviceNumber(id string) string { return "frigate-" + digest(id)[:24] }

// The event endpoint is used only to close known objects after a transport gap;
// it does not reconstruct unknown detections or zone crossings.
func (c *serviceClient) eventEnd(ctx context.Context, id, camera string) (*float64, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/events/"+url.PathEscape(id), nil)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("Frigate event lookup failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return nil, nil
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Frigate event lookup HTTP %d", resp.StatusCode)
	}
	var out struct {
		Camera  string   `json:"camera"`
		EndTime *float64 `json:"end_time"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 256<<10)).Decode(&out) != nil {
		return nil, errors.New("invalid Frigate event lookup")
	}
	if out.Camera != camera {
		return nil, nil
	}
	return out.EndTime, nil
}
