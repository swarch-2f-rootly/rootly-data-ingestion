package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	httpadapter "rootly-data-ingestion/internal/adapter/http"
	kafkaadapter "rootly-data-ingestion/internal/adapter/kafka"
	"rootly-data-ingestion/internal/api/dto"
	"rootly-data-ingestion/internal/application/usecase"
	"rootly-data-ingestion/internal/core/model"
	"rootly-data-ingestion/util/log"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
)

func init() {
	// Initialize structured logger for tests
	appLogger, _ := log.New()
	log.Logger = appLogger.Zap()
	log.SugaredLogger = appLogger.Sugar()
}

type EndToEndTestSuite struct {
	suite.Suite
	httpServer *httptest.Server
	kafkaTopic string
}

func (suite *EndToEndTestSuite) SetupSuite() {
	// Set Gin to test mode
	gin.SetMode(gin.TestMode)

	suite.kafkaTopic = "test.raw.measurements"
}

func (suite *EndToEndTestSuite) TearDownSuite() {
	if suite.httpServer != nil {
		suite.httpServer.Close()
	}
}

func (suite *EndToEndTestSuite) waitForKafka() {
	maxRetries := 60 // Más tiempo para Kafka
	retryInterval := 2 * time.Second

	suite.T().Logf("Waiting for Kafka to be ready...")

	// First, wait for TCP connectivity
	for i := 0; i < maxRetries; i++ {
		conn, err := kafka.Dial("tcp", "queue-data-ingestion:9092")
		if err == nil {
			conn.Close()
			suite.T().Logf("Kafka TCP connection ready after %d attempts", i+1)
			break
		}

		if i == maxRetries-1 {
			suite.T().Fatalf("Kafka TCP connection not ready after %d attempts", maxRetries)
		}

		suite.T().Logf("Waiting for Kafka TCP connection (attempt %d/%d): %v", i+1, maxRetries, err)
		time.Sleep(retryInterval)
	}

	// Then, wait for Kafka to be operationally ready by trying to create a test topic
	testTopic := "test.kafka.readiness"
	for i := 0; i < maxRetries; i++ {
		conn, err := kafka.Dial("tcp", "queue-data-ingestion:9092")
		if err != nil {
			suite.T().Logf("Lost TCP connection during operational check, retrying...")
			time.Sleep(retryInterval)
			continue
		}

		// Try to create a test topic
		err = conn.CreateTopics(kafka.TopicConfig{
			Topic:             testTopic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		})

		conn.Close()

		if err == nil {
			suite.T().Logf("Kafka topic creation successful after %d attempts", i+1)

			// Try a complete publish/read operation to confirm full readiness
			publisher, pubErr := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, testTopic)
			if pubErr == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				testMeasurement := &model.Measurement{
					ControllerID: "test-readiness",
					Timestamp:    time.Now().UTC(),
				}

				// Try to publish
				if pubErr := publisher.Publish(ctx, testMeasurement); pubErr == nil {
					// Try to read the message back
					reader := kafka.NewReader(kafka.ReaderConfig{
						Brokers: []string{"queue-data-ingestion:9092"},
						Topic:   testTopic,
						GroupID: "test-readiness-group",
					})
					defer reader.Close()

					// Try to read the message
					msg, readErr := reader.ReadMessage(ctx)
					if readErr == nil {
						var receivedMeasurement model.Measurement
						if unmarshalErr := json.Unmarshal(msg.Value, &receivedMeasurement); unmarshalErr == nil {
							if receivedMeasurement.ControllerID == "test-readiness" {
								publisher.Close()
								suite.T().Logf("Kafka is fully operational and ready for read/write operations")
								return // Kafka is ready
							}
						}
					}
				}
				publisher.Close()
			}

			suite.T().Logf("Full publish/read test failed, continuing to wait...")
		} else {
			suite.T().Logf("Waiting for Kafka topic creation (attempt %d/%d): %v", i+1, maxRetries, err)
		}

		time.Sleep(retryInterval)
	}

	suite.T().Fatalf("Kafka is not operationally ready after %d attempts", maxRetries)
}

func (suite *EndToEndTestSuite) TestEndToEnd_IngestMeasurement_Success() {
	suite.T().Logf("Starting TestEndToEnd_IngestMeasurement_Success")
	// Create unique topic for this test
	testTopic := "test.raw.measurements.success"

	// Wait for Kafka to be ready
	suite.waitForKafka()

	// Create Kafka publisher for this test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, testTopic)
	suite.Require().NoError(err, "Failed to create Kafka publisher")
	suite.T().Logf("Created publisher for topic: %s", testTopic)

	// Create use case
	ingestUseCase := usecase.NewIngestMeasurementUseCase(publisher)

	// Create HTTP handler
	httpHandler := httpadapter.NewHTTPHandler(ingestUseCase)

	// Create Gin router
	router := gin.New()
	httpHandler.SetupRoutes(router)

	// Create test server
	httpServer := httptest.NewServer(router)
	defer httpServer.Close()
	suite.T().Logf("Created HTTP server for success test")

	// Create test measurement data
	soilHumidity := 45.2
	airHumidity := 60.1
	temperature := 22.5
	lightIntensity := 800.0

	measurementDTO := dto.MeasurementDTO{
		ControllerID:   "e2e-sensor-001",
		SoilHumidity:   &soilHumidity,
		AirHumidity:    &airHumidity,
		Temperature:    &temperature,
		LightIntensity: &lightIntensity,
		Timestamp:      time.Now().UTC(),
	}

	// Convert to JSON
	body, err := json.Marshal(measurementDTO)
	suite.Require().NoError(err)

	// Make HTTP POST request
	resp, err := http.Post(httpServer.URL+"/ingest", "application/json", bytes.NewBuffer(body))
	suite.Require().NoError(err)
	defer resp.Body.Close()

	// Assert HTTP response
	assert.Equal(suite.T(), http.StatusAccepted, resp.StatusCode)

	// Verify message was published to Kafka using a separate consumer
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   testTopic,
		GroupID: "e2e-success-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Read messages until we find the one with the correct controller ID
	var receivedMeasurement dto.MeasurementDTO
	var msg kafka.Message
	found := false
	for !found {
		var err error
		msg, err = reader.ReadMessage(ctx)
		if err != nil {
			suite.Require().NoError(err, "Should be able to read published message")
			break
		}

		// Parse received message
		err = json.Unmarshal(msg.Value, &receivedMeasurement)
		suite.Require().NoError(err, "Should be able to unmarshal received message")

		// Check if this is the message we sent
		if receivedMeasurement.ControllerID == measurementDTO.ControllerID {
			found = true
		}
	}

	// Assert measurement data matches
	assert.Equal(suite.T(), measurementDTO.ControllerID, receivedMeasurement.ControllerID)
	if measurementDTO.SoilHumidity != nil && receivedMeasurement.SoilHumidity != nil {
		assert.Equal(suite.T(), *measurementDTO.SoilHumidity, *receivedMeasurement.SoilHumidity)
	}
	if measurementDTO.AirHumidity != nil && receivedMeasurement.AirHumidity != nil {
		assert.Equal(suite.T(), *measurementDTO.AirHumidity, *receivedMeasurement.AirHumidity)
	}
	if measurementDTO.Temperature != nil && receivedMeasurement.Temperature != nil {
		assert.Equal(suite.T(), *measurementDTO.Temperature, *receivedMeasurement.Temperature)
	}
	if measurementDTO.LightIntensity != nil && receivedMeasurement.LightIntensity != nil {
		assert.Equal(suite.T(), *measurementDTO.LightIntensity, *receivedMeasurement.LightIntensity)
	}
	assert.Equal(suite.T(), measurementDTO.ControllerID, string(msg.Key))
}

func (suite *EndToEndTestSuite) TestEndToEnd_IngestMeasurement_MinimalData() {
	// Create unique topic for this test
	testTopic := "test.raw.measurements.minimal"

	// Wait for Kafka to be ready
	suite.waitForKafka()

	// Create Kafka publisher for this test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, testTopic)
	suite.Require().NoError(err, "Failed to create Kafka publisher")

	// Create use case
	ingestUseCase := usecase.NewIngestMeasurementUseCase(publisher)

	// Create HTTP handler
	httpHandler := httpadapter.NewHTTPHandler(ingestUseCase)

	// Create Gin router
	router := gin.New()
	httpHandler.SetupRoutes(router)

	// Create test server
	httpServer := httptest.NewServer(router)
	defer httpServer.Close()

	// Create minimal measurement data (only required fields)
	soilHumidity := 30.0

	measurementDTO := dto.MeasurementDTO{
		ControllerID: "e2e-sensor-002",
		SoilHumidity: &soilHumidity, // At least one measurement
		Timestamp:    time.Now().UTC(),
	}

	// Convert to JSON
	body, err := json.Marshal(measurementDTO)
	suite.Require().NoError(err)

	// Make HTTP POST request
	resp, err := http.Post(httpServer.URL+"/ingest", "application/json", bytes.NewBuffer(body))
	suite.Require().NoError(err)
	defer resp.Body.Close()

	// Assert HTTP response
	assert.Equal(suite.T(), http.StatusAccepted, resp.StatusCode)

	// Verify message was published to Kafka using a separate consumer
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   testTopic,
		GroupID: "e2e-minimal-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Read messages until we find the one with the correct controller ID
	var receivedMeasurement dto.MeasurementDTO
	var msg kafka.Message
	found := false
	for !found {
		var err error
		msg, err = reader.ReadMessage(ctx)
		if err != nil {
			suite.Require().NoError(err, "Should be able to read published message")
			break
		}

		// Parse received message
		err = json.Unmarshal(msg.Value, &receivedMeasurement)
		suite.Require().NoError(err, "Should be able to unmarshal received message")

		// Check if this is the message we sent
		if receivedMeasurement.ControllerID == measurementDTO.ControllerID {
			found = true
		}
	}

	// Assert measurement data matches
	assert.Equal(suite.T(), measurementDTO.ControllerID, receivedMeasurement.ControllerID)
	if measurementDTO.SoilHumidity != nil && receivedMeasurement.SoilHumidity != nil {
		assert.Equal(suite.T(), *measurementDTO.SoilHumidity, *receivedMeasurement.SoilHumidity)
	}
	assert.Equal(suite.T(), measurementDTO.ControllerID, string(msg.Key))
}

func (suite *EndToEndTestSuite) TestEndToEnd_IngestMeasurement_InvalidData() {
	// Create a minimal HTTP server for invalid data test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, "test.raw.measurements")
	suite.Require().NoError(err)

	ingestUseCase := usecase.NewIngestMeasurementUseCase(publisher)
	httpHandler := httpadapter.NewHTTPHandler(ingestUseCase)

	router := gin.New()
	httpHandler.SetupRoutes(router)

	httpServer := httptest.NewServer(router)
	defer httpServer.Close()

	// Create invalid measurement data (missing required fields)
	invalidDTO := map[string]interface{}{
		"soil_humidity": 45.2,
		// Missing controller_id and timestamp
	}

	// Convert to JSON
	body, err := json.Marshal(invalidDTO)
	suite.Require().NoError(err)

	// Make HTTP POST request
	resp, err := http.Post(httpServer.URL+"/ingest", "application/json", bytes.NewBuffer(body))
	suite.Require().NoError(err)
	defer resp.Body.Close()

	// Assert HTTP response is 400 Bad Request
	assert.Equal(suite.T(), http.StatusBadRequest, resp.StatusCode)

	// Verify no message was published to Kafka
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   "test.raw.measurements",
		GroupID: "e2e-invalid-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = reader.ReadMessage(ctx)
	assert.Error(suite.T(), err, "Should timeout because no message was sent")
}

func (suite *EndToEndTestSuite) TestEndToEnd_IngestMeasurement_NoMeasurements() {
	// Create a minimal HTTP server for no measurements test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, "test.raw.measurements")
	suite.Require().NoError(err)

	ingestUseCase := usecase.NewIngestMeasurementUseCase(publisher)
	httpHandler := httpadapter.NewHTTPHandler(ingestUseCase)

	router := gin.New()
	httpHandler.SetupRoutes(router)

	httpServer := httptest.NewServer(router)
	defer httpServer.Close()

	// Create measurement with no sensor data (should fail validation)
	measurementDTO := dto.MeasurementDTO{
		ControllerID: "e2e-sensor-003",
		Timestamp:    time.Now().UTC(),
		// No measurements provided
	}

	// Convert to JSON
	body, err := json.Marshal(measurementDTO)
	suite.Require().NoError(err)

	// Make HTTP POST request
	resp, err := http.Post(httpServer.URL+"/ingest", "application/json", bytes.NewBuffer(body))
	suite.Require().NoError(err)
	defer resp.Body.Close()

	// Assert HTTP response is 503 Service Unavailable (business logic error)
	assert.Equal(suite.T(), http.StatusServiceUnavailable, resp.StatusCode)

	// Verify no message was published to Kafka
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   "test.raw.measurements",
		GroupID: "e2e-no-measurements-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = reader.ReadMessage(ctx)
	assert.Error(suite.T(), err, "Should timeout because no message was sent")
}

func (suite *EndToEndTestSuite) TestEndToEnd_HealthCheck() {
	// Create a minimal HTTP server for health check
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, "test.raw.measurements")
	suite.Require().NoError(err)

	ingestUseCase := usecase.NewIngestMeasurementUseCase(publisher)
	httpHandler := httpadapter.NewHTTPHandler(ingestUseCase)

	router := gin.New()
	httpHandler.SetupRoutes(router)

	httpServer := httptest.NewServer(router)
	defer httpServer.Close()

	// Make HTTP GET request to health endpoint
	resp, err := http.Get(httpServer.URL + "/health")
	suite.Require().NoError(err)
	defer resp.Body.Close()

	// Assert HTTP response is 200 OK
	assert.Equal(suite.T(), http.StatusOK, resp.StatusCode)
}

func TestEndToEndTestSuite(t *testing.T) {
	suite.Run(t, new(EndToEndTestSuite))
}
