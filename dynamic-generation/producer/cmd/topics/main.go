package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"cluj-traffic/internal/pipeline"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

type Request struct {
	Topics            []string `json:"topics"`
	Partitions        int32    `json:"partitions"`
	RetentionMs       string   `json:"retention_ms"`
	ReplicationFactor int16    `json:"replication_factor"`
}

var runtimeCache pipeline.RuntimeCache

func HandleRequest(ctx context.Context, request Request) (map[string]string, error) {
	if len(request.Topics) != 2 || request.Partitions < 1 || request.RetentionMs == "" || request.ReplicationFactor != 1 {
		return nil, fmt.Errorf("two topics, positive partition count, and retention are required")
	}
	app, err := runtimeCache.Get(ctx, false)
	if err != nil {
		return nil, err
	}
	admin := kadm.NewClient(app.Kafka)
	// EC2 creation precedes cloud-init and broker readiness. Retry bounded metadata requests.
	deadline := time.Now().Add(8 * time.Minute)
	for {
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err = admin.BrokerMetadata(attempt)
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("broker startup deadline exceeded: %w", err)
		}
		log.Printf("waiting for private demo broker: %v", err)
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	responses, err := admin.CreateTopics(ctx, request.Partitions, request.ReplicationFactor, map[string]*string{"retention.ms": &request.RetentionMs}, request.Topics...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka topics: %w", err)
	}
	result := make(map[string]string)
	for _, topic := range request.Topics {
		response, exists := responses[topic]
		if !exists {
			return nil, fmt.Errorf("missing create response for %s", topic)
		}
		if response.Err != nil && response.Err != kerr.TopicAlreadyExists {
			return nil, fmt.Errorf("create topic %s: %w", topic, response.Err)
		}
		result[topic] = "ready"
	}
	return result, nil
}

func main() { lambda.Start(HandleRequest) }
