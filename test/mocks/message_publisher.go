package mocks

import (
	"context"
	"rootly-data-ingestion/internal/core/model"

	"github.com/stretchr/testify/mock"
)

// MessagePublisher is a mock implementation of the MessagePublisher port
type MessagePublisher struct {
	mock.Mock
}

// Publish mocks the Publish method
func (m *MessagePublisher) Publish(ctx context.Context, measurement *model.Measurement) error {
	args := m.Called(ctx, measurement)
	return args.Error(0)
}
