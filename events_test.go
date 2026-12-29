package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func eventPayload(t *testing.T, typ, id, camera string, frame float64, zones []string, end *float64) []byte {
	t.Helper()
	m := map[string]any{"type": typ, "after": map[string]any{"id": id, "camera": camera, "label": "person", "frame_time": frame, "start_time": 1.0, "top_score": .91, "current_zones": zones}}
	if end != nil {
		m["after"].(map[string]any)["end_time"] = *end
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func drain(t *testing.T, e *engine) []eventMessage {
	t.Helper()
	var got []eventMessage
	for {
		m, ok := e.peek()
		if !ok {
			return got
		}
		got = append(got, m)
		if err := e.ack(m.SourceID); err != nil {
			t.Fatal(err)
		}
	}
}

func TestObjectLifecycleDedupAndZones(t *testing.T) {
	e, err := openEngine(filepath.Join(t.TempDir(), "events.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err = e.apply("front", eventPayload(t, "new", "obj-1", "front", 11, []string{"porch", "porch"}, nil)); err != nil {
		t.Fatal(err)
	}
	first := drain(t, e)
	if len(first) != 2 || first[0].Method != "object_start" || first[1].Method != "zone_enter" {
		t.Fatalf("new events = %#v", first)
	}
	if err = e.apply("front", eventPayload(t, "new", "obj-1", "front", 11, []string{"porch"}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.peek(); ok {
		t.Fatal("duplicate new produced events")
	}
	if err = e.apply("front", eventPayload(t, "update", "obj-1", "front", 12, []string{"porch", "drive"}, nil)); err != nil {
		t.Fatal(err)
	}
	updated := drain(t, e)
	if len(updated) != 2 || updated[0].Method != "object_update" || updated[1].Method != "zone_enter" {
		t.Fatalf("update events = %#v", updated)
	}
	// Older broker replay must not revert the latest state.
	if err = e.apply("front", eventPayload(t, "update", "obj-1", "front", 11.5, []string{"porch"}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.peek(); ok {
		t.Fatal("out-of-order update emitted events")
	}
	end := 13.0
	if err = e.apply("front", eventPayload(t, "end", "obj-1", "front", 13, []string{}, &end)); err != nil {
		t.Fatal(err)
	}
	ended := drain(t, e)
	if len(ended) != 3 || ended[0].Method != "object_end" {
		t.Fatalf("end events = %#v", ended)
	}
	if ended[1].Method != "zone_exit" || ended[2].Method != "zone_exit" {
		t.Fatalf("zone exits missing on end: %#v", ended)
	}
	if err = e.apply("front", eventPayload(t, "update", "obj-1", "front", 14, []string{"porch"}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.peek(); ok {
		t.Fatal("ended object was resurrected")
	}
}

func TestFilteredAndMalformedEvents(t *testing.T) {
	e, _ := openEngine(filepath.Join(t.TempDir(), "e.json"))
	for _, raw := range [][]byte{[]byte("{"), []byte(`{"type":"bogus"}`)} {
		if err := e.apply("front", raw); err == nil {
			t.Fatalf("accepted malformed/unsupported payload %s", raw)
		}
	}
	wrong := eventPayload(t, "new", "x", "back", 1, nil, nil)
	if err := e.apply("front", wrong); err != nil {
		t.Fatal(err)
	}
	fp := []byte(`{"type":"new","after":{"id":"x","camera":"front","label":"person","frame_time":1,"start_time":1,"top_score":0.5,"false_positive":true}}`)
	if err := e.apply("front", fp); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.peek(); ok {
		t.Fatal("wrong camera or false positive generated events")
	}
}

func TestJournalRestartPreservesTombstoneAndOutbox(t *testing.T) {
	p := filepath.Join(t.TempDir(), "journal.json")
	e, err := openEngine(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.apply("front", eventPayload(t, "new", "persist", "front", 1, nil, nil)); err != nil {
		t.Fatal(err)
	}
	first, ok := e.peek()
	if !ok {
		t.Fatal("start event absent")
	}
	e2, err := openEngine(p)
	if err != nil {
		t.Fatal(err)
	}
	replayed, ok := e2.peek()
	if !ok || replayed.SourceID != first.SourceID {
		t.Fatal("pending event did not survive restart")
	}
	if err = e2.ack(first.SourceID); err != nil {
		t.Fatal(err)
	}
	end := 2.0
	if err = e2.apply("front", eventPayload(t, "end", "persist", "front", 2, nil, &end)); err != nil {
		t.Fatal(err)
	}
	e3, err := openEngine(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = e3.apply("front", eventPayload(t, "update", "persist", "front", 3, nil, nil)); err != nil {
		t.Fatal(err)
	}
	all := drain(t, e3)
	if len(all) != 1 || all[0].Method != "object_end" {
		t.Fatalf("restart tombstone failed, got %#v", all)
	}
}

func TestJournalWriteFailureDoesNotCommitMemory(t *testing.T) {
	d := t.TempDir()
	parent := filepath.Join(d, "journal-parent")
	if err := os.Mkdir(parent, 0700); err != nil {
		t.Fatal(err)
	}
	e, err := openEngine(filepath.Join(parent, "journal.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(parent); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(parent, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = e.apply("front", eventPayload(t, "new", "x", "front", 1, nil, nil)); err == nil {
		t.Fatal("expected journal persistence error")
	} else if !errors.Is(err, errJournalWrite) {
		t.Fatalf("write error does not preserve errJournalWrite identity: %v", err)
	}
	if _, ok := e.peek(); ok {
		t.Fatal("failed write mutated outbox")
	}
}

func TestActiveObjectWindowAndSevenDayRetention(t *testing.T) {
	e, err := openEngine(filepath.Join(t.TempDir(), "events.json"))
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"a", "b", "c"} {
		if err = e.apply("front", eventPayload(t, "new", id, "front", float64(i+1), nil, nil)); err != nil {
			t.Fatal(err)
		}
	}
	page1, next := e.active(0, 2)
	page2, next2 := e.active(next, 2)
	if len(page1) != 2 || len(page2) != 2 || next2 != 1 {
		t.Fatalf("active pagination lengths/cursor = %d/%d/%d", len(page1), len(page2), next2)
	}
	if page1[0].ID != "a" || page1[1].ID != "b" || page2[0].ID != "c" || page2[1].ID != "a" {
		t.Fatalf("active pages do not rotate in stable order: %#v then %#v", page1, page2)
	}
	// A finished object younger than seven days is retained, while stale active
	// and ended records are both pruned on the next successful journal write.
	end := 4.0
	if err = e.apply("front", eventPayload(t, "end", "a", "front", 4, nil, &end)); err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	for id, state := range e.state.Objects {
		if id == "a" {
			if !state.Ended {
				e.mu.Unlock()
				t.Fatal("ended state was not retained")
			}
			state.Updated = time.Now().Unix() - 7*86400 - 1
			e.state.Objects[id] = state
		} else {
			state.Updated = time.Now().Unix() - 7*86400 - 1
			e.state.Objects[id] = state
		}
	}
	e.mu.Unlock()
	if err = e.apply("front", eventPayload(t, "new", "fresh", "front", 10, nil, nil)); err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.state.Objects) != 1 || e.state.Objects["fresh"].Object.ID != "fresh" {
		t.Fatalf("stale active/ended records not pruned: %#v", e.state.Objects)
	}
}

func TestAckMismatchAndOversizeAreRejected(t *testing.T) {
	e, _ := openEngine(filepath.Join(t.TempDir(), "e.json"))
	if err := e.ack("wrong"); err == nil {
		t.Fatal("ack mismatch accepted")
	}
	if err := e.apply("front", make([]byte, 256<<10+1)); err == nil {
		t.Fatal("oversize event accepted")
	}
}

// A vehicle fixture verifies the public rule parameters independently of the
// person fixtures used for transport fault injection.
func TestVehicleRuleEventContract(t *testing.T) {
	e, err := openEngine(filepath.Join(t.TempDir(), "vehicle.json"))
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"type":"new","before":{"false_positive":true},"after":{"id":"synthetic-car-1","camera":"driveway","label":"car","frame_time":101,"start_time":100,"top_score":0.93,"false_positive":false,"current_zones":["gate"]}}`)
	if err = e.apply("driveway", raw); err != nil {
		t.Fatal(err)
	}
	got := drain(t, e)
	if len(got) != 2 || got[0].Method != "object_start" || got[1].Method != "zone_enter" {
		t.Fatalf("vehicle event methods = %#v", got)
	}
	for _, m := range got {
		if m.Params["label"] != "car" || m.Params["camera"] != "driveway" || m.Params["event_id"] != "synthetic-car-1" {
			t.Fatalf("vehicle rule parameters = %#v", m.Params)
		}
	}
	if got[1].Params["zone"] != "gate" {
		t.Fatalf("vehicle zone = %#v", got[1].Params)
	}
	if err = e.apply("driveway", raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.peek(); ok {
		t.Fatal("duplicate vehicle fixture emitted another rule event")
	}
}
