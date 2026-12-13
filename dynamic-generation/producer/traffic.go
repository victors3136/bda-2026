package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
	_ "time/tzdata"
)

// Written by prepare_dataset.py from the Hugging Face road network dataset.
//
//go:embed roads.json
var roadsJSON []byte

// A vehicle keeps driving on connected roads for this long, then starts a new trip elsewhere.
const tripMinutes = 30

var cluj, _ = time.LoadLocation("Europe/Bucharest")

type Road struct {
	EdgeID      string  `json:"edge_id"`
	U           int64   `json:"u"`
	V           int64   `json:"v"`
	Name        string  `json:"name"`
	Highway     string  `json:"highway"`
	Lat         float64 `json:"lat"`
	Lon         float64 `json:"lon"`
	Length      float64 `json:"length"`
	FreeFlowKmh float64 `json:"free_flow_kmh"`
	MaxSpeedKmh float64 `json:"maxspeed_kmh"` // 0 = unknown
	CurrentKmh  float64 `json:"current_kmh"`  // 0 = no TomTom reading
	Closed      bool    `json:"closed"`
}

// Event is the message published to Kafka. The speed layer reads stream_id, timestamp,
// latitude, longitude, speed_kmh (integer) and segment_id; the rest is road context.
type Event struct {
	EventID         string  `json:"event_id"`
	StreamID        string  `json:"stream_id"`
	SegmentID       string  `json:"segment_id"`
	Timestamp       int64   `json:"timestamp"` // UTC epoch milliseconds
	Latitude        float64 `json:"latitude"`
	Longitude       float64 `json:"longitude"`
	SpeedKmh        int     `json:"speed_kmh"`
	RoadName        string  `json:"road_name"`
	Highway         string  `json:"highway"`
	LengthM         float64 `json:"length_m"`
	FreeFlowKmh     float64 `json:"free_flow_kmh"`
	CongestionRatio float64 `json:"congestion_ratio"`
}

type Network struct {
	Roads    []Road
	outgoing map[int64][]int // node -> indexes of roads starting there
}

func LoadNetwork(data []byte) (*Network, error) {
	var roads []Road
	if err := json.Unmarshal(data, &roads); err != nil {
		return nil, fmt.Errorf("decode roads: %w", err)
	}
	if len(roads) == 0 {
		return nil, fmt.Errorf("no roads")
	}
	n := &Network{Roads: roads, outgoing: map[int64][]int{}}
	for i, r := range roads {
		n.outgoing[r.U] = append(n.outgoing[r.U], i)
	}
	return n, nil
}

// position deterministically replays a vehicle's trip up to the given minute, so a
// stateless Lambda produces a continuous route for each car across invocations.
func (n *Network) position(vehicle int, minute int64) int {
	t := minute + int64(vehicle) // stagger trips so cars don't all jump at once
	rng := rand.New(rand.NewPCG(uint64(vehicle), uint64(t/tripMinutes)))
	road := rng.IntN(len(n.Roads))
	for step := t % tripMinutes; step > 0; step-- {
		current := n.Roads[road]
		var options []int
		for _, next := range n.outgoing[current.V] {
			if n.Roads[next].V != current.U { // avoid U-turns
				options = append(options, next)
			}
		}
		if len(options) == 0 {
			options = n.outgoing[current.V]
		}
		if len(options) == 0 {
			road = rng.IntN(len(n.Roads)) // dead end: start over somewhere else
			continue
		}
		road = options[rng.IntN(len(options))]
	}
	return road
}

func speed(r Road, now time.Time, rng *rand.Rand) int {
	if r.Closed {
		return 0
	}
	kmh := r.FreeFlowKmh
	if r.CurrentKmh > 0 {
		kmh = min(kmh, r.CurrentKmh)
	}
	if h := now.In(cluj).Hour(); (h >= 7 && h < 10) || (h >= 16 && h < 19) {
		kmh *= 0.7 // rush hour
	}
	kmh *= 0.8 + rng.Float64()*0.4
	kmh = min(kmh, r.FreeFlowKmh)
	if r.MaxSpeedKmh > 0 {
		kmh = min(kmh, r.MaxSpeedKmh)
	}
	return int(math.Round(kmh))
}

// Generate returns one observation per vehicle in the fleet for the given minute.
func (n *Network) Generate(fleet int, now time.Time) []Event {
	minute := now.Unix() / 60
	events := make([]Event, 0, fleet)
	for v := 0; v < fleet; v++ {
		r := n.Roads[n.position(v, minute)]
		s := speed(r, now, rand.New(rand.NewPCG(uint64(v), uint64(minute))))
		events = append(events, Event{
			EventID:         fmt.Sprintf("car_%d-%d", v, minute),
			StreamID:        fmt.Sprintf("car_%d", v),
			SegmentID:       r.EdgeID,
			Timestamp:       now.UnixMilli(),
			Latitude:        r.Lat,
			Longitude:       r.Lon,
			SpeedKmh:        s,
			RoadName:        r.Name,
			Highway:         r.Highway,
			LengthM:         math.Round(r.Length*10) / 10,
			FreeFlowKmh:     r.FreeFlowKmh,
			CongestionRatio: math.Round(min(1, float64(s)/r.FreeFlowKmh)*100) / 100,
		})
	}
	return events
}
