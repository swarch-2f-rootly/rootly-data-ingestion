package log

import (
	"context"

	"go.uber.org/zap"
)

// Helper provides helper methods for common logging patterns
type Helper struct {
	component string
}

// NewHelper creates a new log helper for a specific component
func NewHelper(component string) *Helper {
	return &Helper{
		component: component,
	}
}

// WithContext creates a log context with the given operation
func (h *Helper) WithContext(ctx context.Context, operation string) *Context {
	return NewContext().WithComponent(h.component).WithOperation(operation)
}

// Errorf logs an error with structured context
func (h *Helper) Errorf(ctx context.Context, operation, format string, args ...any) {
	h.WithContext(ctx, operation)
	SugaredLogger.Errorf(format, args...)
}

// Error logs an error with structured context
func (h *Helper) Error(ctx context.Context, operation string, err error) {
	if err == nil {
		return
	}
	h.WithContext(ctx, operation)
	SugaredLogger.Errorw("Operation failed",
		"component", h.component,
		"operation", operation,
		"error", err.Error(),
	)
}

// ErrorWithDetails logs an error with additional details
func (h *Helper) ErrorWithDetails(ctx context.Context, operation string, err error, details map[string]any) {
	if err == nil {
		return
	}

	fields := []zap.Field{
		zap.String("component", h.component),
		zap.String("operation", operation),
		zap.String("error", err.Error()),
	}

	for key, value := range details {
		fields = append(fields, zap.Any(key, value))
	}

	Logger.Error("Operation failed", fields...)
}

// TransactionError logs a transaction-related error
func (h *Helper) TransactionError(ctx context.Context, operation string, err error) {
	h.ErrorWithDetails(ctx, operation, err, map[string]any{
		"transaction_operation": operation,
	})
}

// DatabaseError logs a database-related error
func (h *Helper) DatabaseError(ctx context.Context, operation string, err error) {
	h.ErrorWithDetails(ctx, operation, err, map[string]any{
		"database_operation": operation,
	})
}

// CacheError logs a cache-related error
func (h *Helper) CacheError(ctx context.Context, operation string, err error) {
	h.ErrorWithDetails(ctx, operation, err, map[string]any{
		"cache_operation": operation,
	})
}

// ValidationError logs a validation-related error
func (h *Helper) ValidationError(ctx context.Context, operation string, err error) {
	h.ErrorWithDetails(ctx, operation, err, map[string]any{
		"validation_operation": operation,
	})
}

// Info logs an informational message
func (h *Helper) Info(ctx context.Context, operation, message string) {
	h.WithContext(ctx, operation)
	SugaredLogger.Infow(message,
		"component", h.component,
		"operation", operation,
	)
}

// Debug logs a debug message
func (h *Helper) Debug(ctx context.Context, operation, message string) {
	h.WithContext(ctx, operation)
	SugaredLogger.Debugw(message,
		"component", h.component,
		"operation", operation,
	)
}

// Warn logs a warning message
func (h *Helper) Warn(ctx context.Context, operation, message string) {
	h.WithContext(ctx, operation)
	SugaredLogger.Warnw(message,
		"component", h.component,
		"operation", operation,
	)
}

// Global helper functions for common use cases

// ExampleServiceLogger returns a log helper for the example service
func ExampleServiceLogger() *Helper {
	return NewHelper("example_service")
}

// TransactionLogger returns a log helper for transaction operations
func TransactionLogger() *Helper {
	return NewHelper("transaction")
}

// DatabaseLogger returns a log helper for database operations
func DatabaseLogger() *Helper {
	return NewHelper("database")
}

// CacheLogger returns a log helper for cache operations
func CacheLogger() *Helper {
	return NewHelper("cache")
}

// APILogger returns a log helper for API operations
func APILogger() *Helper {
	return NewHelper("api")
}
