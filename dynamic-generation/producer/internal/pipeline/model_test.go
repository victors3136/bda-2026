package pipeline

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"
)

const fixture = `{"dataset":"victors3136/cluj-napoca-road-network","revision":"test-sha","split":"train","roads":[{"edge_id":"1_2_0","centroid_lat":46.77,"centroid_lon":23.62,"length":100,"baseline_free_flow_kmh":50,"maxspeed_kmh":30,"tt_current_speed":20,"has_tomtom_match":true,"tt_road_closure":false,"geometry_wkt":"LINESTRING (23.62 46.77, 23.63 46.78)","name":"Strada Test","lanes":null,"h3_res9":"891e0b39c87ffff"}]}`

func testSnapshot(t *testing.T) *Snapshot {
	t.Helper()
	snapshot, err := DecodeSnapshot([]byte(fixture))
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestGenerateAndEnrich(t *testing.T) {
	snapshot := testSnapshot(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	ids := map[string]bool{}
	for i := 0; i < 100; i++ {
		event, err := Generate(snapshot, now)
		if err != nil {
			t.Fatal(err)
		}
		if event.EdgeID != "1_2_0" || event.Latitude != 46.77 || event.Longitude != 23.62 || event.Timestamp != now.UnixMilli() || event.SpeedKmh <= 0 || event.SpeedKmh > 30 || ids[event.EventID] {
			t.Fatalf("invalid generated event: %+v", event)
		}
		if event.SegmentID != event.EdgeID {
			t.Fatal("Redis segment_id must be the dataset edge ID")
		}
		ids[event.EventID] = true
		source := KafkaSource{Topic: "raw", Partition: 2, Offset: 123}
		enriched, err := Enrich(snapshot, event, source, now)
		if err != nil {
			t.Fatal(err)
		}
		if enriched.KafkaSource != source || enriched.EventID != event.EventID || enriched.MatchMethod != "edge_id" || enriched.CongestionRatio < 0 || enriched.CongestionRatio > 1 {
			t.Fatalf("invalid enriched event: %+v", enriched)
		}
		if enriched.TravelTimeSeconds == nil || math.Abs(*enriched.TravelTimeSeconds-360/event.SpeedKmh) > 1e-9 {
			t.Fatal("wrong travel time units")
		}
		var metadata map[string]any
		if err := json.Unmarshal(enriched.Road, &metadata); err != nil {
			t.Fatal(err)
		}
		if metadata["geometry_wkt"] == nil || metadata["name"] != "Strada Test" || metadata["lanes"] != nil || metadata["h3_res9"] == nil {
			t.Fatal("lost dataset metadata")
		}
		record, err := EventRecord("raw", event)
		if err != nil || string(record.Key) != event.EdgeID || record.Topic != "raw" {
			t.Fatal("incorrect Kafka record")
		}
	}
}

func TestStoppedRoad(t *testing.T) {
	snapshot := testSnapshot(t)
	snapshot.Roads[0].RoadClosure = true
	event, err := Generate(snapshot, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	enriched, err := Enrich(snapshot, event, KafkaSource{}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if event.SpeedKmh != 0 || !enriched.IsStopped || enriched.TravelTimeSeconds != nil || enriched.DelaySeconds != nil {
		t.Fatal("stopped roads must have null, not infinite, travel times")
	}
	if _, err := json.Marshal(enriched); err != nil {
		t.Fatal(err)
	}
}

func TestScheduledRetryIsDeterministic(t *testing.T) {
	snapshot := testSnapshot(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	first, err := GenerateScheduled(snapshot, now, "eventbridge-id", 0)
	if err != nil {
		t.Fatal(err)
	}
	retried, err := GenerateScheduled(snapshot, now, "eventbridge-id", 0)
	if err != nil || first != retried {
		t.Fatal("retry must produce identical observations")
	}
	second, err := GenerateScheduled(snapshot, now, "eventbridge-id", 1)
	if err != nil || second.EventID == first.EventID {
		t.Fatal("different samples require distinct IDs")
	}
}

func TestRedisJSONContract(t *testing.T) {
	snapshot := testSnapshot(t)
	event, err := Generate(snapshot, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	// Compatibility with old producers omitting the optional segment_id.
	event.SegmentID = ""
	enriched, err := Enrich(snapshot, event, KafkaSource{}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(enriched)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"stream_id", "timestamp", "latitude", "longitude", "speed_kmh", "segment_id"} {
		if _, ok := payload[field]; !ok {
			t.Fatalf("missing Redis field: %s", field)
		}
	}
	if payload["segment_id"] != event.EdgeID || payload["timestamp"] != float64(event.Timestamp) {
		t.Fatal("segment ID or epoch-millisecond timestamp changed")
	}
	event.SegmentID = "conflicting-segment"
	if _, err := Enrich(snapshot, event, KafkaSource{}, time.Now()); err == nil {
		t.Fatal("conflicting segment ID accepted")
	}
}

func TestInvalidEvents(t *testing.T) {
	snapshot := testSnapshot(t)
	event, err := Generate(snapshot, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*TrafficEvent){
		"unknown edge":         func(e *TrafficEvent) { e.EdgeID = "unknown" },
		"schema":               func(e *TrafficEvent) { e.SchemaVersion = 2 },
		"id":                   func(e *TrafficEvent) { e.EventID = "" },
		"timestamp":            func(e *TrafficEvent) { e.Timestamp = 0 },
		"negative speed":       func(e *TrafficEvent) { e.SpeedKmh = -1 },
		"nan speed":            func(e *TrafficEvent) { e.SpeedKmh = math.NaN() },
		"extreme speed":        func(e *TrafficEvent) { e.SpeedKmh = 301 },
		"underflow speed":      func(e *TrafficEvent) { e.SpeedKmh = math.SmallestNonzeroFloat64 },
		"coordinates":          func(e *TrafficEvent) { e.Latitude = 99 },
		"conflicting location": func(e *TrafficEvent) { e.Longitude = 25 },
		"revision":             func(e *TrafficEvent) { e.DatasetRevision = "old-sha" },
		"source":               func(e *TrafficEvent) { e.Source = "live" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			invalid := event
			mutate(&invalid)
			if _, err := Enrich(snapshot, invalid, KafkaSource{}, time.Now()); err == nil {
				t.Fatal("invalid event accepted")
			}
		})
	}
}

func TestInvalidSnapshots(t *testing.T) {
	for _, data := range []string{`{}`, `null`, `{"dataset":"wrong","roads":[]}`, `not json`} {
		if _, err := DecodeSnapshot([]byte(data)); err == nil {
			t.Fatalf("invalid snapshot accepted: %s", data)
		}
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(fixture), &object); err != nil {
		t.Fatal(err)
	}
	roads := object["roads"].([]any)
	object["roads"] = append(roads, roads[0])
	data, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeSnapshot(data); err == nil {
		t.Fatal("duplicate edge accepted")
	}
	object["roads"] = roads
	roads[0].(map[string]any)["centroid_lat"] = nil
	data, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeSnapshot(data); err == nil {
		t.Fatal("missing centroid accepted")
	}
}

func TestPreparedDataset(t *testing.T) {
	path := os.Getenv("ROAD_SNAPSHOT_TEST_PATH")
	if path == "" {
		t.Skip("set ROAD_SNAPSHOT_TEST_PATH to test the actual prepared dataset")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := DecodeSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Roads) != 7427 {
		t.Fatalf("expected 7427 roads, got %d", len(snapshot.Roads))
	}
	for i := 0; i < 1000; i++ {
		event, err := Generate(snapshot, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Enrich(snapshot, event, KafkaSource{}, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
}
