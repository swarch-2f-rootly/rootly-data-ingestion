package unit

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	httpadapter "rootly-data-ingestion/internal/adapter/http"
	"rootly-data-ingestion/internal/api/dto"
	"rootly-data-ingestion/internal/application/usecase"
	"rootly-data-ingestion/test/mocks"
	structuredlog "rootly-data-ingestion/util/log"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func init() {
	// Initialize logger for tests
	appLogger, _ := structuredlog.New()
	structuredlog.Logger = appLogger.Zap()
	structuredlog.SugaredLogger = appLogger.Sugar()
}

func TestHTTPHandler_HealthCheck(t *testing.T) {
	// Arrange
	mockUseCase := &mocks.IngestMeasurementUseCase{}
	handler := httpadapter.NewHTTPHandler(mockUseCase)

	router := gin.New()
	handler.SetupRoutes(router)

	req, _ := http.NewRequest("GET", "/health", nil)
	w := httptest.NewRecorder()

	// Act
	router.ServeHTTP(w, req)

	// Assert
	assert.Equal(t, http.StatusOK, w.Code)

	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Equal(t, "ok", response["status"])
}

func TestHTTPHandler_IngestMeasurement_Success(t *testing.T) {
	// Arrange
	mockUseCase := &mocks.IngestMeasurementUseCase{}
	handler := httpadapter.NewHTTPHandler(mockUseCase)

	router := gin.New()
	handler.SetupRoutes(router)

	measurementDTO := dto.MeasurementDTO{
		ControllerID:   "sensor-001",
		SoilHumidity:   &[]float64{45.2}[0],
		AirHumidity:    &[]float64{60.1}[0],
		Temperature:    &[]float64{22.5}[0],
		LightIntensity: &[]float64{800.0}[0],
		Timestamp:      time.Now().UTC(),
	}

	body, _ := json.Marshal(measurementDTO)
	req, _ := http.NewRequest("POST", "/ingest", bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	ctx := context.Background()
	expectedResponse := &usecase.IngestMeasurementResponse{
		Success: true,
		Error:   nil,
	}

	// Mock expectations - convert DTO to domain model
	domainMeasurement := measurementDTO.ToDomain()
	mockUseCase.On("Execute", ctx, mock.MatchedBy(func(req *usecase.IngestMeasurementRequest) bool {
		return req.Measurement.ControllerID == domainMeasurement.ControllerID
	})).Return(expectedResponse).Once()

	// Act
	router.ServeHTTP(w, req)

	// Assert
	assert.Equal(t, http.StatusAccepted, w.Code)
	mockUseCase.AssertExpectations(t)
}

func TestHTTPHandler_IngestMeasurement_InvalidJSON(t *testing.T) {
	// Arrange
	mockUseCase := &mocks.IngestMeasurementUseCase{}
	handler := httpadapter.NewHTTPHandler(mockUseCase)

	router := gin.New()
	handler.SetupRoutes(router)

	invalidJSON := `{"invalid": json}`
	req, _ := http.NewRequest("POST", "/ingest", bytes.NewBufferString(invalidJSON))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	// Act
	router.ServeHTTP(w, req)

	// Assert
	assert.Equal(t, http.StatusBadRequest, w.Code)

	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Contains(t, response["error"], "Invalid JSON format")

	mockUseCase.AssertNotCalled(t, "Execute", mock.Anything, mock.Anything)
}

func TestHTTPHandler_IngestMeasurement_UseCaseError(t *testing.T) {
	// Arrange
	mockUseCase := &mocks.IngestMeasurementUseCase{}
	handler := httpadapter.NewHTTPHandler(mockUseCase)

	router := gin.New()
	handler.SetupRoutes(router)

	measurementDTO := dto.MeasurementDTO{
		ControllerID: "sensor-001",
		Timestamp:    time.Now().UTC(),
		// Missing required measurements
	}

	body, _ := json.Marshal(measurementDTO)
	req, _ := http.NewRequest("POST", "/ingest", bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	ctx := context.Background()
	expectedResponse := &usecase.IngestMeasurementResponse{
		Success: false,
		Error:   assert.AnError, // Some error from use case
	}

	// Mock expectations
	mockUseCase.On("Execute", ctx, mock.Anything).Return(expectedResponse).Once()

	// Act
	router.ServeHTTP(w, req)

	// Assert
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)

	var response map[string]string
	err := json.Unmarshal(w.Body.Bytes(), &response)
	assert.NoError(t, err)
	assert.Contains(t, response["error"], "Service temporarily unavailable")

	mockUseCase.AssertExpectations(t)
}

func TestHTTPHandler_IngestMeasurement_JSONValidation(t *testing.T) {
	tests := []struct {
		name           string
		requestBody    string
		expectedStatus int
		expectedError  string
	}{
		{
			name:           "Missing controller_id",
			requestBody:    `{"timestamp": "2024-06-15T10:30:00Z"}`,
			expectedStatus: http.StatusBadRequest,
			expectedError:  "Invalid JSON format",
		},
		{
			name:           "Missing timestamp",
			requestBody:    `{"id_controller": "sensor-001"}`,
			expectedStatus: http.StatusAccepted,
			expectedError:  "",
		},
		{
			name:           "Valid minimal request",
			requestBody:    `{"id_controller": "sensor-001", "timestamp": "2024-06-15T10:30:00Z", "soil_humidity": 45.2}`,
			expectedStatus: http.StatusAccepted,
			expectedError:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			mockUseCase := &mocks.IngestMeasurementUseCase{}
			
			if tt.expectedStatus == http.StatusAccepted {
				// Mock success response for valid requests
				mockUseCase.On("Execute", mock.Anything, mock.Anything).Return(&usecase.IngestMeasurementResponse{
					Success: true,
					Error:   nil,
				})
			}
			
			handler := httpadapter.NewHTTPHandler(mockUseCase)

			router := gin.New()
			handler.SetupRoutes(router)

			req, _ := http.NewRequest("POST", "/ingest", bytes.NewBufferString(tt.requestBody))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()

			// Act
			router.ServeHTTP(w, req)

			// Assert
			assert.Equal(t, tt.expectedStatus, w.Code)

			if tt.expectedError != "" {
				var response map[string]string
				err := json.Unmarshal(w.Body.Bytes(), &response)
				assert.NoError(t, err)
				assert.Contains(t, response["error"], tt.expectedError)
			}
			
			if tt.expectedStatus == http.StatusAccepted {
				mockUseCase.AssertExpectations(t)
			} else {
				mockUseCase.AssertNotCalled(t, "Execute", mock.Anything, mock.Anything)
			}
		})
	}
}
