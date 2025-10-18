package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"rootly-data-ingestion/internal/core/model"
	"rootly-data-ingestion/util/log"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// Publisher implements the MessagePublisher port using Apache Kafka
// This is an adapter in hexagonal architecture - it implements the port interface
type Publisher struct {
	writer *kafka.Writer
	topic  string
}

// NewPublisher creates a new Kafka publisher
func NewPublisher(brokers []string, topic string) (*Publisher, error) {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireOne, // Wait for leader to acknowledge
		AllowAutoTopicCreation: true,
		Compression:            kafka.Snappy,
	}

	return &Publisher{
		writer: writer,
		topic:  topic,
	}, nil
}

// Publish sends a measurement message to Kafka
func (p *Publisher) Publish(ctx context.Context, measurement *model.Measurement) error {
	// Serialize measurement to JSON
	messageBytes, err := json.Marshal(measurement)
	if err != nil {
		log.Logger.Error("Failed to serialize measurement to JSON",
			zap.String("controller_id", measurement.ControllerID),
			zap.Error(err))
		return fmt.Errorf("failed to serialize measurement: %w", err)
	}

	// Create Kafka message
	msg := kafka.Message{
		Key:   []byte(measurement.ControllerID), // Use controller ID as partition key
		Value: messageBytes,
	}

	// Publish message
	err = p.writer.WriteMessages(ctx, msg)
	if err != nil {
		log.Logger.Error("Failed to publish measurement to Kafka",
			zap.String("controller_id", measurement.ControllerID),
			zap.String("topic", p.topic),
			zap.Error(err))
		return fmt.Errorf("failed to publish message to Kafka: %w", err)
	}

	log.Logger.Info("Successfully published measurement to Kafka",
		zap.String("controller_id", measurement.ControllerID),
		zap.String("topic", p.topic))

	return nil
}

// Close closes the Kafka writer
func (p *Publisher) Close() error {
	if err := p.writer.Close(); err != nil {
		log.Logger.Error("Failed to close Kafka writer", zap.Error(err))
		return err
	}
	log.Logger.Info("Kafka writer closed successfully")
	return nil
}
