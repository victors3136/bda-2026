package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	network *Network
	kafka   *kgo.Client
	topic   = os.Getenv("KAFKA_TOPIC")
	fleet   = 200
)

// Invoked every minute by EventBridge: publishes one observation per simulated car.
func handler(ctx context.Context, trigger events.CloudWatchEvent) error {
	now := trigger.Time
	if now.IsZero() {
		now = time.Now()
	}
	records := make([]*kgo.Record, 0, fleet)
	for _, event := range network.Generate(fleet, now.UTC()) {
		value, err := json.Marshal(event)
		if err != nil {
			return err
		}
		records = append(records, &kgo.Record{Topic: topic, Key: []byte(event.SegmentID), Value: value})
	}
	if err := kafka.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return err
	}
	log.Printf("published=%d topic=%s", len(records), topic)
	return nil
}

func main() {
	var err error
	if network, err = LoadNetwork(roadsJSON); err != nil {
		log.Fatal(err)
	}
	if n, err := strconv.Atoi(os.Getenv("FLEET_SIZE")); err == nil && n > 0 {
		fleet = n
	}
	kafka, err = kgo.NewClient(
		kgo.SeedBrokers(strings.Split(os.Getenv("KAFKA_BROKERS"), ",")...),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatal(err)
	}
	lambda.Start(handler)
}
