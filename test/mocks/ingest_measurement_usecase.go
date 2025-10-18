package mocks

import (
	"context"
	"rootly-data-ingestion/internal/application/usecase"

	"github.com/stretchr/testify/mock"
)

// IngestMeasurementUseCase is a mock implementation of the IngestMeasurementUseCaseInterface
type IngestMeasurementUseCase struct {
	mock.Mock
}

// Execute mocks the Execute method
func (m *IngestMeasurementUseCase) Execute(ctx context.Context, req *usecase.IngestMeasurementRequest) *usecase.IngestMeasurementResponse {
	args := m.Called(ctx, req)
	return args.Get(0).(*usecase.IngestMeasurementResponse)
}
