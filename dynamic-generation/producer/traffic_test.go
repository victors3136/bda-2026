package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestGenerate(t *testing.T) {
	network, err := LoadNetwork(roadsJSON)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	previous := network.Generate(50, start)
	for minute := 1; minute < 10; minute++ {
		now := start.Add(time.Duration(minute) * time.Minute)
		current := network.Generate(50, now)
		for v, event := range current {
			if event.StreamID != previous[v].StreamID || event.SegmentID == "" || event.Timestamp != now.UnixMilli() {
				t.Fatalf("bad event: %+v", event)
			}
			if event.SpeedKmh < 0 || event.SpeedKmh > 150 {
				t.Fatalf("bad speed: %+v", event)
			}
		}
		previous = current
	}

	// The speed layer parses speed_kmh as an integer, so it must not be serialized as a float.
	var decoded map[string]any
	payload, _ := json.Marshal(previous[0])
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"stream_id", "timestamp", "latitude", "longitude", "speed_kmh", "segment_id"} {
		if decoded[field] == nil {
			t.Fatalf("missing %s in %s", field, payload)
		}
	}
	if speed := decoded["speed_kmh"].(float64); speed != float64(int(speed)) {
		t.Fatalf("speed_kmh is not an integer: %s", payload)
	}
}

func TestCarsFollowConnectedRoads(t *testing.T) {
	network, err := LoadNetwork(roadsJSON)
	if err != nil {
		t.Fatal(err)
	}
	minute := int64(tripMinutes * 1000) // vehicle 0 starts a trip here
	for step := int64(1); step < tripMinutes; step++ {
		before, after := network.Roads[network.position(0, minute+step-1)], network.Roads[network.position(0, minute+step)]
		if before.V != after.U && len(network.outgoing[before.V]) > 0 {
			t.Fatalf("car jumped from %s to %s mid-trip", before.EdgeID, after.EdgeID)
		}
	}
}
