package unit

import (
	"context"
	"errors"
	"rootly-data-ingestion/internal/application/usecase"
	"rootly-data-ingestion/internal/core/model"
	"rootly-data-ingestion/test/mocks"
	structuredlog "rootly-data-ingestion/util/log"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func init() {
	// Initialize logger for tests
	appLogger, _ := structuredlog.New()
	structuredlog.Logger = appLogger.Zap()
	structuredlog.SugaredLogger = appLogger.Sugar()
}

func TestIngestMeasurementUseCase_Execute_Success(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	measurement := &model.Measurement{
		ControllerID:   "sensor-001",
		SoilHumidity:   &[]float64{45.2}[0],
		AirHumidity:    &[]float64{60.1}[0],
		Temperature:    &[]float64{22.5}[0],
		LightIntensity: &[]float64{800.0}[0],
		Timestamp:      time.Now().UTC(),
	}

	req := &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	}

	ctx := context.Background()

	// Mock expectations
	mockPublisher.On("Publish", ctx, measurement).Return(nil).Once()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.True(t, result.Success)
	assert.NoError(t, result.Error)
	mockPublisher.AssertExpectations(t)
}

func TestIngestMeasurementUseCase_Execute_NilMeasurement(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	req := &usecase.IngestMeasurementRequest{
		Measurement: nil,
	}

	ctx := context.Background()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.False(t, result.Success)
	assert.Error(t, result.Error)
	assert.Contains(t, result.Error.Error(), "measurement cannot be nil")
	mockPublisher.AssertNotCalled(t, "Publish", mock.Anything, mock.Anything)
}

func TestIngestMeasurementUseCase_Execute_EmptyControllerID(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	measurement := &model.Measurement{
		ControllerID: "", // Empty controller ID
		Timestamp:    time.Now().UTC(),
	}

	req := &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	}

	ctx := context.Background()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.False(t, result.Success)
	assert.Error(t, result.Error)
	assert.Contains(t, result.Error.Error(), "controller ID cannot be empty")
	mockPublisher.AssertNotCalled(t, "Publish", mock.Anything, mock.Anything)
}

func TestIngestMeasurementUseCase_Execute_ZeroTimestamp(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	measurement := &model.Measurement{
		ControllerID: "sensor-001",
		Timestamp:    time.Time{}, // Zero timestamp
	}

	req := &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	}

	ctx := context.Background()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.False(t, result.Success)
	assert.Error(t, result.Error)
	assert.Contains(t, result.Error.Error(), "timestamp cannot be zero")
	mockPublisher.AssertNotCalled(t, "Publish", mock.Anything, mock.Anything)
}

func TestIngestMeasurementUseCase_Execute_FutureTimestamp(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	measurement := &model.Measurement{
		ControllerID: "sensor-001",
		SoilHumidity: &[]float64{45.2}[0],       // Include measurement to pass validation
		Timestamp:    time.Now().Add(time.Hour), // Clearly future timestamp
	}

	req := &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	}

	ctx := context.Background()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.False(t, result.Success)
	assert.Error(t, result.Error)
	assert.Contains(t, result.Error.Error(), "timestamp cannot be in the future")
	mockPublisher.AssertNotCalled(t, "Publish", mock.Anything, mock.Anything)
}

func TestIngestMeasurementUseCase_Execute_NoMeasurements(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	measurement := &model.Measurement{
		ControllerID: "sensor-001",
		Timestamp:    time.Now().UTC(),
		// No measurement values provided
	}

	req := &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	}

	ctx := context.Background()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.False(t, result.Success)
	assert.Error(t, result.Error)
	assert.Contains(t, result.Error.Error(), "at least one measurement value must be provided")
	mockPublisher.AssertNotCalled(t, "Publish", mock.Anything, mock.Anything)
}

func TestIngestMeasurementUseCase_Execute_PublisherError(t *testing.T) {
	// Arrange
	mockPublisher := &mocks.MessagePublisher{}
	useCase := usecase.NewIngestMeasurementUseCase(mockPublisher)

	measurement := &model.Measurement{
		ControllerID: "sensor-001",
		SoilHumidity: &[]float64{45.2}[0],
		Timestamp:    time.Now().UTC(),
	}

	req := &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	}

	ctx := context.Background()
	expectedError := errors.New("kafka connection failed")

	// Mock expectations
	mockPublisher.On("Publish", ctx, measurement).Return(expectedError).Once()

	// Act
	result := useCase.Execute(ctx, req)

	// Assert
	assert.False(t, result.Success)
	assert.Error(t, result.Error)
	assert.Contains(t, result.Error.Error(), "failed to publish measurement")
	mockPublisher.AssertExpectations(t)
}
