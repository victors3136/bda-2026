package pipeline

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const DatasetName = "victors3136/cluj-napoca-road-network"

// Road retains the complete dataset row, including nullable OSM/TomTom fields.
type Road struct {
	EdgeID              string          `json:"edge_id"`
	Latitude            *float64        `json:"centroid_lat"`
	Longitude           *float64        `json:"centroid_lon"`
	Length              *float64        `json:"length"`
	BaselineFreeFlowKmh *float64        `json:"baseline_free_flow_kmh"`
	MaxSpeedKmh         *float64        `json:"maxspeed_kmh"`
	CurrentSpeed        *float64        `json:"tt_current_speed"`
	HasTomTomMatch      bool            `json:"has_tomtom_match"`
	RoadClosure         bool            `json:"tt_road_closure"`
	Metadata            json.RawMessage `json:"-"`
}

func (r *Road) UnmarshalJSON(data []byte) error {
	type fields Road
	var decoded fields
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*r = Road(decoded)
	r.Metadata = append(json.RawMessage(nil), data...)
	return nil
}

type Snapshot struct {
	Dataset  string         `json:"dataset"`
	Revision string         `json:"revision"`
	Split    string         `json:"split"`
	Roads    []Road         `json:"roads"`
	ByID     map[string]int `json:"-"`
}

func DecodeSnapshot(data []byte) (*Snapshot, error) {
	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, fmt.Errorf("decode road snapshot: %w", err)
	}
	if snapshot.Dataset != DatasetName || snapshot.Revision == "" || snapshot.Split != "train" || len(snapshot.Roads) == 0 {
		return nil, fmt.Errorf("invalid dataset identity, revision, split, or empty roads")
	}
	snapshot.ByID = make(map[string]int, len(snapshot.Roads))
	for i, road := range snapshot.Roads {
		_, duplicate := snapshot.ByID[road.EdgeID]
		if road.EdgeID == "" || duplicate || !coordinate(road.Latitude, 90) || !coordinate(road.Longitude, 180) || !positive(road.Length) || !positive(road.BaselineFreeFlowKmh) {
			return nil, fmt.Errorf("invalid or duplicate road %q", road.EdgeID)
		}
		snapshot.ByID[road.EdgeID] = i
	}
	return &snapshot, nil
}

func positive(value *float64) bool { return value != nil && finite(*value) && *value > 0 }
func finite(value float64) bool    { return !math.IsNaN(value) && !math.IsInf(value, 0) }
func coordinate(value *float64, bound float64) bool {
	return value != nil && finite(*value) && math.Abs(*value) <= bound
}

type TrafficEvent struct {
	SchemaVersion   int     `json:"schema_version"`
	EventID         string  `json:"event_id"`
	StreamID        string  `json:"stream_id"`
	EdgeID          string  `json:"edge_id"`
	SegmentID       string  `json:"segment_id,omitempty"`
	Timestamp       int64   `json:"timestamp"` // UTC Unix milliseconds
	Latitude        float64 `json:"latitude"`
	Longitude       float64 `json:"longitude"`
	SpeedKmh        float64 `json:"speed_kmh"`
	Source          string  `json:"source"`
	DatasetRevision string  `json:"dataset_revision"`
}

func Generate(snapshot *Snapshot, now time.Time) (TrafficEvent, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return TrafficEvent{}, fmt.Errorf("generate event ID: %w", err)
	}
	return generate(snapshot, now, mathrand.New(mathrand.NewPCG(mathrand.Uint64(), mathrand.Uint64())), hex.EncodeToString(id[:]))
}

// EventBridge retries replay the same observations and stable IDs, even on another cold start.
func GenerateScheduled(snapshot *Snapshot, now time.Time, invocationID string, index int) (TrafficEvent, error) {
	if invocationID == "" || index < 0 {
		return TrafficEvent{}, fmt.Errorf("invocation ID and nonnegative index required")
	}
	seed := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", invocationID, index)))
	rng := mathrand.New(mathrand.NewPCG(binary.BigEndian.Uint64(seed[:8]), binary.BigEndian.Uint64(seed[8:16])))
	return generate(snapshot, now, rng, hex.EncodeToString(seed[:16]))
}

func generate(snapshot *Snapshot, now time.Time, rng *mathrand.Rand, eventID string) (TrafficEvent, error) {
	if snapshot == nil || len(snapshot.Roads) == 0 {
		return TrafficEvent{}, fmt.Errorf("no roads available")
	}
	road := snapshot.Roads[rng.IntN(len(snapshot.Roads))]
	// Historical snapshot values are simulation inputs, not live TomTom observations.
	speed := *road.BaselineFreeFlowKmh
	if road.HasTomTomMatch && road.CurrentSpeed != nil && finite(*road.CurrentSpeed) && *road.CurrentSpeed >= 0 {
		speed = math.Min(speed, *road.CurrentSpeed)
	}
	local := now.In(clujTimezone)
	if (local.Hour() >= 7 && local.Hour() < 10) || (local.Hour() >= 16 && local.Hour() < 19) {
		speed *= 0.7
	}
	speed *= 0.8 + rng.Float64()*0.4
	speed = math.Min(speed, *road.BaselineFreeFlowKmh)
	if positive(road.MaxSpeedKmh) {
		speed = math.Min(speed, *road.MaxSpeedKmh)
	}
	if road.RoadClosure {
		speed = 0
	}
	return TrafficEvent{
		SchemaVersion: 1, EventID: eventID,
		StreamID: fmt.Sprintf("car_%d", rng.IntN(1_000_000)), EdgeID: road.EdgeID, SegmentID: road.EdgeID,
		Timestamp: now.UnixMilli(), Latitude: *road.Latitude, Longitude: *road.Longitude,
		SpeedKmh: math.Round(speed*100) / 100, Source: "simulation", DatasetRevision: snapshot.Revision,
	}, nil
}

var clujTimezone = func() *time.Location {
	location, err := time.LoadLocation("Europe/Bucharest")
	if err != nil {
		panic(err)
	}
	return location
}()

type KafkaSource struct {
	Topic     string `json:"topic"`
	Partition int64  `json:"partition"`
	Offset    int64  `json:"offset"`
}

type EnrichedEvent struct {
	TrafficEvent
	Road              json.RawMessage `json:"road"`
	Dataset           string          `json:"dataset"`
	IngestedAt        int64           `json:"ingested_at"`
	MatchMethod       string          `json:"match_method"`
	CongestionRatio   float64         `json:"congestion_ratio"`
	TravelTimeSeconds *float64        `json:"travel_time_seconds"`
	DelaySeconds      *float64        `json:"delay_seconds"`
	IsStopped         bool            `json:"is_stopped"`
	KafkaSource       KafkaSource     `json:"kafka_source"`
}

func Enrich(snapshot *Snapshot, event TrafficEvent, source KafkaSource, now time.Time) (EnrichedEvent, error) {
	if event.SegmentID != "" && event.SegmentID != event.EdgeID {
		return EnrichedEvent{}, fmt.Errorf("segment_id conflicts with edge_id")
	}
	// Older raw producers may omit segment_id; downstream consumers always receive it.
	event.SegmentID = event.EdgeID
	if event.SchemaVersion != 1 || event.EventID == "" || event.StreamID == "" || event.Timestamp <= 0 || event.Source != "simulation" {
		return EnrichedEvent{}, fmt.Errorf("invalid event identity, version, timestamp, or source")
	}
	if event.DatasetRevision != snapshot.Revision {
		return EnrichedEvent{}, fmt.Errorf("event dataset revision does not match ingestion snapshot")
	}
	if !finite(event.SpeedKmh) || event.SpeedKmh < 0 || event.SpeedKmh > 300 || !coordinate(&event.Latitude, 90) || !coordinate(&event.Longitude, 180) {
		return EnrichedEvent{}, fmt.Errorf("invalid speed or coordinates")
	}
	index, ok := snapshot.ByID[event.EdgeID]
	if !ok {
		return EnrichedEvent{}, fmt.Errorf("unknown edge_id %q", event.EdgeID)
	}
	road := snapshot.Roads[index]
	if math.Abs(event.Latitude-*road.Latitude) > 0.00001 || math.Abs(event.Longitude-*road.Longitude) > 0.00001 {
		return EnrichedEvent{}, fmt.Errorf("coordinates do not match edge_id")
	}
	result := EnrichedEvent{
		TrafficEvent: event, Road: road.Metadata, Dataset: snapshot.Dataset,
		IngestedAt: now.UnixMilli(), MatchMethod: "edge_id", KafkaSource: source,
		CongestionRatio: math.Min(1, event.SpeedKmh / *road.BaselineFreeFlowKmh), IsStopped: event.SpeedKmh == 0,
	}
	if event.SpeedKmh > 0 {
		travel := *road.Length / (event.SpeedKmh / 3.6)
		// TomTom times can refer to a different segment: derive both times from OSM length.
		freeFlow := *road.Length / (*road.BaselineFreeFlowKmh / 3.6)
		delay := math.Max(0, travel-freeFlow)
		if !finite(travel) || !finite(delay) {
			return EnrichedEvent{}, fmt.Errorf("derived travel time is not finite")
		}
		result.TravelTimeSeconds, result.DelaySeconds = &travel, &delay
	}
	return result, nil
}

func EventRecord(topic string, event TrafficEvent) (*kgo.Record, error) {
	payload, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: topic, Key: []byte(event.EdgeID), Value: payload}, nil
}
