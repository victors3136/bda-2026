package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"

	"cluj-traffic/internal/pipeline"

	"github.com/aws/aws-lambda-go/events"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/twmb/franz-go/pkg/kgo"
)

var runtimeCache pipeline.RuntimeCache

type Response struct {
	Published int    `json:"published"`
	Topic     string `json:"topic"`
}

func HandleRequest(ctx context.Context, trigger events.CloudWatchEvent) (Response, error) {
	if trigger.ID == "" || trigger.Time.IsZero() {
		return Response{}, fmt.Errorf("EventBridge id and time are required for reproducible batches")
	}
	app, err := runtimeCache.Get(ctx, true)
	if err != nil {
		return Response{}, err
	}
	count, err := strconv.Atoi(os.Getenv("EVENTS_PER_INVOCATION"))
	if err != nil || count < 1 || count > 1000 {
		return Response{}, fmt.Errorf("EVENTS_PER_INVOCATION must be between 1 and 1000")
	}
	topic := os.Getenv("KAFKA_RAW_TOPIC")
	if topic == "" {
		return Response{}, fmt.Errorf("KAFKA_RAW_TOPIC is required")
	}
	now := trigger.Time.UTC()
	records := make([]*kgo.Record, 0, count)
	for i := 0; i < count; i++ {
		event, err := pipeline.GenerateScheduled(app.Snapshot, now, trigger.ID, i)
		if err != nil {
			return Response{}, err
		}
		record, err := pipeline.EventRecord(topic, event)
		if err != nil {
			return Response{}, err
		}
		records = append(records, record)
	}
	if err := app.Kafka.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return Response{}, fmt.Errorf("publish raw events: %w", err)
	}
	log.Printf("published=%d topic=%s dataset_revision=%s", count, topic, app.Snapshot.Revision)
	return Response{Published: count, Topic: topic}, nil
}

func main() { lambda.Start(HandleRequest) }
