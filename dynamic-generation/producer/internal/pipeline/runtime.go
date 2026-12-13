package pipeline

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Runtime struct {
	Snapshot *Snapshot
	Kafka    *kgo.Client
	SQS      *sqs.Client
	S3       *s3.Client
}

// Cache only successful initialization: a transient S3 failure must recover on retry.
type RuntimeCache struct {
	mu  sync.Mutex
	app *Runtime
}

func (c *RuntimeCache) Get(ctx context.Context, loadRoads bool) (*Runtime, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.app != nil {
		return c.app, nil
	}
	app, err := NewRuntime(ctx, loadRoads)
	if err != nil {
		return nil, err
	}
	c.app = app
	return app, nil
}

func NewRuntime(ctx context.Context, loadRoads bool) (*Runtime, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		return nil, fmt.Errorf("KAFKA_BROKERS is required")
	}
	app := &Runtime{SQS: sqs.NewFromConfig(cfg), S3: s3.NewFromConfig(cfg)}
	if loadRoads {
		bucket, key := os.Getenv("DATASET_BUCKET"), os.Getenv("DATASET_KEY")
		if bucket == "" || key == "" {
			return nil, fmt.Errorf("DATASET_BUCKET and DATASET_KEY are required")
		}
		response, err := app.S3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			return nil, fmt.Errorf("download road snapshot: %w", err)
		}
		defer response.Body.Close()
		const maxBytes = 64 << 20
		data, err := io.ReadAll(io.LimitReader(response.Body, maxBytes+1))
		if err != nil {
			return nil, fmt.Errorf("read road snapshot: %w", err)
		}
		if len(data) > maxBytes {
			return nil, fmt.Errorf("road snapshot exceeds 64 MiB")
		}
		app.Snapshot, err = DecodeSnapshot(data)
		if err != nil {
			return nil, err
		}
	}
	options := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(40 * time.Second),
		kgo.ProducerLinger(10 * time.Millisecond),
	}
	switch os.Getenv("KAFKA_SECURITY_PROTOCOL") {
	case "PLAINTEXT": // Private university demo only; Terraform permits no public broker access.
	case "TLS":
		options = append(options, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	default:
		return nil, fmt.Errorf("KAFKA_SECURITY_PROTOCOL must be explicitly PLAINTEXT or TLS")
	}
	app.Kafka, err = kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka client: %w", err)
	}
	return app, nil
}
