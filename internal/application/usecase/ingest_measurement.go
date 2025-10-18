package usecase

import (
	"context"
	"errors"
	"fmt"
	"rootly-data-ingestion/internal/core/model"
	"rootly-data-ingestion/internal/core/ports"
	"time"
)

// IngestMeasurementUseCaseInterface defines the interface for the ingest measurement use case
type IngestMeasurementUseCaseInterface interface {
	Execute(ctx context.Context, req *IngestMeasurementRequest) *IngestMeasurementResponse
}

// IngestMeasurementUseCase handles the business logic for ingesting sensor measurements
// This is the application layer in hexagonal architecture
type IngestMeasurementUseCase struct {
	messagePublisher ports.MessagePublisher
}

// NewIngestMeasurementUseCase creates a new instance of IngestMeasurementUseCase
func NewIngestMeasurementUseCase(publisher ports.MessagePublisher) *IngestMeasurementUseCase {
	return &IngestMeasurementUseCase{
		messagePublisher: publisher,
	}
}

// IngestMeasurementRequest represents the input for ingesting a measurement
type IngestMeasurementRequest struct {
	Measurement *model.Measurement
}

// IngestMeasurementResponse represents the output of ingesting a measurement
type IngestMeasurementResponse struct {
	Success bool
	Error   error
}

// Execute performs the measurement ingestion business logic
func (uc *IngestMeasurementUseCase) Execute(ctx context.Context, req *IngestMeasurementRequest) *IngestMeasurementResponse {
	// Validate input
	if req.Measurement == nil {
		return &IngestMeasurementResponse{
			Success: false,
			Error:   errors.New("measurement cannot be nil"),
		}
	}

	// Validate controller ID
	if req.Measurement.ControllerID == "" {
		return &IngestMeasurementResponse{
			Success: false,
			Error:   errors.New("controller ID cannot be empty"),
		}
	}

	// Validate timestamp
	if req.Measurement.Timestamp.IsZero() {
		return &IngestMeasurementResponse{
			Success: false,
			Error:   errors.New("timestamp cannot be zero"),
		}
	}

	// Validate timestamp format (should be valid time)
	if req.Measurement.Timestamp.After(time.Now().Add(time.Minute)) {
		return &IngestMeasurementResponse{
			Success: false,
			Error:   errors.New("timestamp cannot be in the future"),
		}
	}

	// Validate that at least one measurement is present
	if !req.Measurement.HasAtLeastOneMeasurement() {
		return &IngestMeasurementResponse{
			Success: false,
			Error:   errors.New("at least one measurement value must be provided"),
		}
	}

	// Publish the measurement
	err := uc.messagePublisher.Publish(ctx, req.Measurement)
	if err != nil {
		return &IngestMeasurementResponse{
			Success: false,
			Error:   fmt.Errorf("failed to publish measurement: %w", err),
		}
	}

	return &IngestMeasurementResponse{
		Success: true,
		Error:   nil,
	}
}
