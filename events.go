package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Only metadata used by rules is decoded. Images, faces, plates and URLs are discarded.
type object struct {
	ID            string   `json:"id"`
	Camera        string   `json:"camera"`
	Label         string   `json:"label"`
	FrameTime     float64  `json:"frame_time"`
	StartTime     float64  `json:"start_time"`
	EndTime       *float64 `json:"end_time"`
	TopScore      float64  `json:"top_score"`
	FalsePositive bool     `json:"false_positive"`
	CurrentZones  []string `json:"current_zones"`
}

var errJournalWrite = errors.New("event journal write failed")
var errJournalCapacity = errors.New("event journal capacity exhausted")

type envelope struct {
	Recovered bool   `json:"recovered"`
	Type      string `json:"type"`
	Before    object `json:"before"`
	After     object `json:"after"`
}
type eventMessage struct {
	SourceID string         `json:"source_event_id"`
	Method   string         `json:"method"`
	Params   map[string]any `json:"params"`
}
type objectState struct {
	Object    object `json:"object"`
	Ended     bool   `json:"ended"`
	Signature string `json:"signature"`
	Updated   int64  `json:"updated"`
}
type journal struct {
	Objects map[string]objectState `json:"objects"`
	Pending []eventMessage         `json:"pending"`
}
type engine struct {
	mu    sync.Mutex
	path  string
	state journal
}

const maxJournalBytes = 8 << 20

func digest(s string) string { b := sha256.Sum256([]byte(s)); return hex.EncodeToString(b[:]) }
func openEngine(path string) (*engine, error) {
	e := &engine{path: path, state: journal{Objects: map[string]objectState{}}}

	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return e, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read event journal: %w", err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxJournalBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxJournalBytes {
		return nil, errors.New("journal exceeds byte limit")
	}
	if err = json.Unmarshal(b, &e.state); err != nil {
		return nil, errors.New("invalid event journal; restore from backup, do not discard silently")
	}
	if e.state.Objects == nil {
		e.state.Objects = map[string]objectState{}
	}
	return e, nil
}
func (e *engine) save(next journal) error {
	if err := os.MkdirAll(filepath.Dir(e.path), 0700); err != nil {
		return err
	}
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if len(b) > maxJournalBytes {
		return errJournalCapacity
	}
	f, err := os.CreateTemp(filepath.Dir(e.path), ".events-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, e.path); err != nil {
		return err
	}
	// Persist the directory rename before acknowledging the upstream callback.
	d, err := os.Open(filepath.Dir(e.path))
	if err == nil {
		err = d.Sync()
		d.Close()
	}
	if err != nil {
		return err
	}
	e.state = next
	return nil
}
func validName(s string) bool {
	return len(s) > 0 && len(s) <= 256 && !strings.ContainsAny(s, "\x00\r\n")
}
func zones(in []string) []string {
	m := map[string]bool{}
	for _, s := range in {
		if validName(s) {
			m[s] = true
		}
	}
	out := []string{}
	for s := range m {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
func supported(label string) bool {
	switch label {
	case "person", "car", "truck", "bus", "motorcycle", "bicycle":
		return true
	}
	return false
}
func (e *engine) apply(camera string, payload []byte) error {
	if len(payload) > 256<<10 {
		return errors.New("event exceeds 256 KiB")
	}
	var msg envelope
	if err := json.Unmarshal(payload, &msg); err != nil {
		return errors.New("invalid Frigate event JSON")
	}
	if msg.Type != "new" && msg.Type != "update" && msg.Type != "end" {
		return errors.New("unsupported Frigate event type")
	}
	a := msg.After
	if a.Camera != camera || !supported(a.Label) || a.FalsePositive {
		return nil
	}
	if !validName(a.ID) || !validName(camera) || len(a.CurrentZones) > 128 || a.FrameTime <= 0 || a.StartTime <= 0 || a.FrameTime < a.StartTime || (a.EndTime != nil && *a.EndTime < a.StartTime) || a.TopScore < 0 || a.TopScore > 1 {
		return errors.New("invalid object metadata")
	}
	a.CurrentZones = zones(a.CurrentZones)
	ended := msg.Type == "end" || a.EndTime != nil
	sig := digest(marshal(struct {
		Object object
		Ended  bool
	}{a, ended}))
	key := a.ID
	e.mu.Lock()
	defer e.mu.Unlock()
	old, exists := e.state.Objects[key]
	if exists && (old.Ended || (!ended && a.FrameTime <= old.Object.FrameTime) || (ended && a.FrameTime < old.Object.FrameTime && (a.EndTime == nil || *a.EndTime < old.Object.FrameTime)) || sig == old.Signature) {
		return nil
	}
	if exists && (a.Camera != old.Object.Camera || a.Label != old.Object.Label || a.StartTime != old.Object.StartTime) {
		return errors.New("object identity changed")
	}
	next := journal{Objects: make(map[string]objectState, len(e.state.Objects)+1), Pending: append([]eventMessage{}, e.state.Pending...)}
	now := time.Now().Unix()
	for k, v := range e.state.Objects {
		if now-v.Updated < 7*86400 {
			next.Objects[k] = v
		}
	}
	add := func(method, zone string) {
		id := digest(camera + "\x00" + a.ID + "\x00" + method + "\x00" + zone + "\x00" + sig)
		p := map[string]any{"event_id": a.ID, "camera": camera, "label": a.Label, "frame_time": a.FrameTime, "start_time": a.StartTime, "confidence": a.TopScore, "recovered": msg.Recovered || (!exists && msg.Type != "new")}
		if a.EndTime != nil {
			p["end_time"] = *a.EndTime
		}
		if zone != "" {
			p["zone"] = zone
		}
		next.Pending = append(next.Pending, eventMessage{SourceID: id, Method: method, Params: p})
	}
	if ended {
		add("object_end", "")
	} else if !exists && msg.Type == "new" {
		add("object_start", "")
	} else {
		add("object_update", "")
	}
	prev := []string{}
	if exists {
		prev = old.Object.CurrentZones
	} else if msg.Type == "update" {
		prev = zones(msg.Before.CurrentZones)
	}
	curr := a.CurrentZones
	if ended {
		curr = []string{}
	}
	has := func(ss []string, s string) bool {
		for _, x := range ss {
			if x == s {
				return true
			}
		}
		return false
	}
	for _, z := range curr {
		if !has(prev, z) {
			add("zone_enter", z)
		}
	}
	for _, z := range prev {
		if !has(curr, z) {
			add("zone_exit", z)
		}
	}
	next.Objects[key] = objectState{Object: a, Ended: ended, Signature: sig, Updated: now}
	if len(next.Objects) > 10000 || len(next.Pending) > 1024 {
		return errJournalCapacity
	}
	if err := e.save(next); err != nil {
		return fmt.Errorf("%w: %v", errJournalWrite, err)
	}
	return nil
}
func (e *engine) peek() (eventMessage, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.state.Pending) == 0 {
		return eventMessage{}, false
	}
	return e.state.Pending[0], true
}
func (e *engine) ack(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.state.Pending) == 0 || e.state.Pending[0].SourceID != id {
		return errors.New("outbox acknowledgement mismatch")
	}
	return e.save(journal{Objects: e.state.Objects, Pending: append([]eventMessage{}, e.state.Pending[1:]...)})
}

// active returns a bounded rotating window so an unreachable historical event
// cannot starve checks for all other objects.
func (e *engine) active(offset, limit int) ([]object, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := []string{}
	for id, s := range e.state.Objects {
		if !s.Ended {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if len(ids) == 0 {
		return nil, 0
	}
	offset = offset % len(ids)
	out := []object{}
	for n := 0; n < len(ids) && n < limit; n++ {
		out = append(out, e.state.Objects[ids[(offset+n)%len(ids)]].Object)
	}
	return out, (offset + len(out)) % len(ids)
}
