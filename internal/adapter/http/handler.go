package http

import (
	"net/http"
	"rootly-data-ingestion/internal/api/dto"
	"rootly-data-ingestion/internal/application/usecase"
	"rootly-data-ingestion/util/log"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// HTTPHandler handles HTTP requests for the data ingestion service
// This is an adapter in hexagonal architecture - it adapts HTTP to the application layer
type HTTPHandler struct {
	ingestUseCase usecase.IngestMeasurementUseCaseInterface
}

// NewHTTPHandler creates a new HTTP handler
func NewHTTPHandler(ingestUseCase usecase.IngestMeasurementUseCaseInterface) *HTTPHandler {
	return &HTTPHandler{
		ingestUseCase: ingestUseCase,
	}
}

// SetupRoutes configures the HTTP routes for the Gin router
func (h *HTTPHandler) SetupRoutes(router *gin.Engine) {
	// Health check endpoint
	router.GET("/health", h.HealthCheck)

	// Data ingestion endpoint
	router.POST("/ingest", h.IngestMeasurement)
}

// HealthCheck handles GET /health requests
func (h *HTTPHandler) HealthCheck(c *gin.Context) {
	log.Logger.Info("Health check requested")

	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
	})
}

// IngestMeasurement handles POST /ingest requests
func (h *HTTPHandler) IngestMeasurement(c *gin.Context) {
	var req dto.MeasurementDTO

	// Bind JSON request body to DTO
	if err := c.ShouldBindJSON(&req); err != nil {
		log.Logger.Error("Failed to bind JSON request",
			zap.Error(err),
			zap.String("client_ip", c.ClientIP()),
			zap.String("user_agent", c.GetHeader("User-Agent")))

		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid JSON format",
		})
		return
	}

	log.Logger.Info("Received measurement ingestion request",
		zap.String("controller_id", req.ControllerID),
		zap.String("client_ip", c.ClientIP()))

	// Convert DTO to domain model
	measurement := req.ToDomain()

	// Execute use case
	result := h.ingestUseCase.Execute(c.Request.Context(), &usecase.IngestMeasurementRequest{
		Measurement: measurement,
	})

	if !result.Success {
		log.Logger.Error("Measurement ingestion failed",
			zap.String("controller_id", req.ControllerID),
			zap.Error(result.Error))

		// Return 503 Service Unavailable for Kafka-related errors
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "Service temporarily unavailable",
		})
		return
	}

	log.Logger.Info("Measurement ingested successfully",
		zap.String("controller_id", req.ControllerID))

	// Return 202 Accepted as per specification
	c.Status(http.StatusAccepted)
}
