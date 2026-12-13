package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"cluj-traffic/internal/pipeline"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/twmb/franz-go/pkg/kgo"
)

var runtimeCache pipeline.RuntimeCache

type RejectedRecord struct {
	Source        pipeline.KafkaSource `json:"kafka_source"`
	Reason        string               `json:"reason"`
	ValueBase64   string               `json:"value_base64"`
	PayloadBucket string               `json:"payload_bucket,omitempty"`
	PayloadKey    string               `json:"payload_key,omitempty"`
}

func HandleRequest(ctx context.Context, batch events.KafkaEvent) error {
	app, err := runtimeCache.Get(ctx, true)
	if err != nil {
		return err
	}
	topic, queue := os.Getenv("KAFKA_ENRICHED_TOPIC"), os.Getenv("INVALID_EVENTS_QUEUE_URL")
	if topic == "" || queue == "" {
		return fmt.Errorf("enriched topic and invalid-events queue are required")
	}
	var output []*kgo.Record
	var rejected []RejectedRecord
	now := time.Now().UTC()
	for _, records := range batch.Records {
		for _, record := range records {
			source := pipeline.KafkaSource{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset}
			payload, err := base64.StdEncoding.DecodeString(record.Value)
			var event pipeline.TrafficEvent
			if err == nil {
				err = json.Unmarshal(payload, &event)
			}
			var enriched pipeline.EnrichedEvent
			if err == nil {
				enriched, err = pipeline.Enrich(app.Snapshot, event, source, now)
			}
			if err != nil {
				rejected = append(rejected, RejectedRecord{Source: source, Reason: err.Error(), ValueBase64: record.Value})
				continue
			}
			value, err := json.Marshal(enriched)
			if err != nil {
				rejected = append(rejected, RejectedRecord{Source: source, Reason: "serialize enriched event: " + err.Error(), ValueBase64: record.Value})
				continue
			}
			output = append(output, &kgo.Record{Topic: topic, Key: []byte(event.EdgeID), Value: value})
		}
	}
	if len(output) > 0 {
		if err := app.Kafka.ProduceSync(ctx, output...).FirstErr(); err != nil {
			return fmt.Errorf("publish enriched events: %w", err)
		}
	}
	// Permanent bad records must not poison the batch; infrastructure failures still retry.
	for _, record := range rejected {
		body, err := json.Marshal(record)
		if err != nil {
			return err
		}
		if len(body) > 240*1024 {
			bucket := os.Getenv("DATASET_BUCKET")
			key := fmt.Sprintf("rejected/%x.json", sha256.Sum256(body))
			if _, err := app.S3.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body), ContentType: aws.String("application/json")}); err != nil {
				return fmt.Errorf("archive oversized invalid record: %w", err)
			}
			record.ValueBase64 = ""
			record.PayloadBucket, record.PayloadKey = bucket, key
			body, err = json.Marshal(record)
			if err != nil {
				return err
			}
		}
		if _, err := app.SQS.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(queue), MessageBody: aws.String(string(body))}); err != nil {
			return fmt.Errorf("quarantine invalid record: %w", err)
		}
		log.Printf("rejected topic=%s partition=%d offset=%d reason=%s", record.Source.Topic, record.Source.Partition, record.Source.Offset, record.Reason)
	}
	log.Printf("enriched=%d rejected=%d dataset_revision=%s", len(output), len(rejected), app.Snapshot.Revision)
	return nil
}

func main() { lambda.Start(HandleRequest) }
