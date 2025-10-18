package ports

import (
	"context"
	"rootly-data-ingestion/internal/core/model"
)

// MessagePublisher defines the contract for publishing measurement messages
// This is a port (interface) in hexagonal architecture - the domain depends on this abstraction
type MessagePublisher interface {
	// Publish sends a measurement to the message broker
	// Returns error if publishing fails
	Publish(ctx context.Context, measurement *model.Measurement) error
}
