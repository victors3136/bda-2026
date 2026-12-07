package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/scram"
)

const (
	baseLat = 46.77320
	baseLon = 23.62222
)

type TrafficEvent struct {
	StreamID  string  `json:"stream_id"`
	Timestamp int64   `json:"timestamp"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	SpeedKmh  int     `json:"speed_kmh"`
}

type LambdaResponse struct {
	StatusCode int    `json:"statusCode"`
	Body       string `json:"body"`
}

var kafkaWriter *kafka.Writer

func init() {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	topic := os.Getenv("KAFKA_TOPIC")
	if brokersEnv == "" || topic == "" {
		log.Println("Warning: KAFKA_BROKERS or KAFKA_TOPIC not set during init")
		return
	}

	brokers := strings.Split(brokersEnv, ",")
	transport := &kafka.Transport{
		DialTimeout: 5 * time.Second,
	}

	username := os.Getenv("KAFKA_USERNAME")
	password := os.Getenv("KAFKA_PASSWORD")
	if username != "" && password != "" {
		mechanism, err := scram.Mechanism(scram.SHA512, username, password)
		if err != nil {
			log.Fatalf("Failed to create SCRAM mechanism: %v", err)
		}
		transport.SASL = mechanism
		transport.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	} else if os.Getenv("KAFKA_USE_TLS") == "true" {
		transport.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	kafkaWriter = &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		Transport:    transport,
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
	}
}

func triangular(low, high, mode float64) float64 {
	u := rand.Float64()
	c := (mode - low) / (high - low)
	if u <= c {
		return low + math.Sqrt(u*(high-low)*(mode-low))
	}
	return high - math.Sqrt((1-u)*(high-low)*(high-mode))
}

func round4(val float64) float64 {
	return math.Round(val*10000) / 10000
}

func generateClujEvent() TrafficEvent {
	lat := round4(baseLat + (rand.Float64()-0.3)*0.1)
	lon := round4(baseLon + (rand.Float64()-0.7)*0.1 - 0.01)
	speed := int(math.Round(triangular(1, 70, 25)))

	return TrafficEvent{
		StreamID:  fmt.Sprintf("car_%d", rand.IntN(1_000_001)),
		Timestamp: time.Now().UnixMilli(),
		Latitude:  lat,
		Longitude: lon,
		SpeedKmh:  speed,
	}
}

func HandleRequest(ctx context.Context) (LambdaResponse, error) {
	if kafkaWriter == nil {
		return LambdaResponse{
			StatusCode: 500,
			Body:       "Kafka writer is not initialized (check KAFKA_BROKERS and KAFKA_TOPIC)",
		}, fmt.Errorf("kafka writer uninitialized")
	}

	event := generateClujEvent()
	payload, err := json.Marshal(event)
	if err != nil {
		log.Printf("Error marshaling event: %v", err)
		return LambdaResponse{StatusCode: 500, Body: err.Error()}, err
	}

	err = kafkaWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.StreamID),
		Value: payload,
	})
	if err != nil {
		log.Printf("Error publishing event to Kafka: %v", err)
		return LambdaResponse{StatusCode: 500, Body: err.Error()}, err
	}

	bodyBytes, _ := json.Marshal("Radar event successfully published to Kafka.")
	return LambdaResponse{
		StatusCode: 200,
		Body:       string(bodyBytes),
	}, nil
}

func main() {
	lambda.Start(HandleRequest)
}