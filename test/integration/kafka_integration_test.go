package integration

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	kafkaadapter "rootly-data-ingestion/internal/adapter/kafka"
	"rootly-data-ingestion/internal/core/model"
	"rootly-data-ingestion/util/log"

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

type KafkaIntegrationTestSuite struct {
	suite.Suite
	publisher *kafkaadapter.Publisher
	reader    *kafka.Reader
	topic     string
}

func (suite *KafkaIntegrationTestSuite) SetupSuite() {
	// Use the existing Kafka instance from Docker environment
	suite.topic = "test.raw.measurements"

	// Initialize publisher - connect to existing Kafka at queue-data-ingestion:9092
	var err error
	suite.publisher, err = kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, suite.topic)
	suite.Require().NoError(err, "Failed to create Kafka publisher")

	// Initialize reader for verification
	suite.reader = kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   suite.topic,
		GroupID: "test-suite-group",
	})

	// Create topic if it doesn't exist
	suite.createTopicIfNotExists()
}

func (suite *KafkaIntegrationTestSuite) TearDownSuite() {
	if suite.reader != nil {
		suite.reader.Close()
	}

	if suite.publisher != nil {
		suite.publisher.Close()
	}
}

func (suite *KafkaIntegrationTestSuite) createTopicIfNotExists() {
	// Try to connect to Kafka and create topic if it doesn't exist
	conn, err := kafka.DialLeader(context.Background(), "tcp", "queue-data-ingestion:9092", suite.topic, 0)
	if err != nil {
		// Topic might not exist, try to create it
		conn, err = kafka.Dial("tcp", "queue-data-ingestion:9092")
		if err != nil {
			suite.T().Logf("Could not connect to Kafka: %v", err)
			return
		}
		defer conn.Close()

		// Try to create the topic
		err = conn.CreateTopics(kafka.TopicConfig{
			Topic:             suite.topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		})
		if err != nil {
			suite.T().Logf("Could not create topic: %v", err)
		}
	} else {
		conn.Close()
	}
}

func (suite *KafkaIntegrationTestSuite) createTopicIfNotExistsForTest(topic string) {
	// Try to connect to Kafka
	conn, err := kafka.Dial("tcp", "queue-data-ingestion:9092")
	if err != nil {
		suite.T().Logf("Could not connect to Kafka: %v", err)
		return
	}
	defer conn.Close()

	// Try to create the topic
	err = conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	})
	if err != nil {
		suite.T().Logf("Could not create topic %s: %v", topic, err)
	} else {
		suite.T().Logf("Created topic: %s", topic)
		// Wait a bit for topic creation to propagate
		time.Sleep(2 * time.Second)
	}
}

func (suite *KafkaIntegrationTestSuite) TestKafkaPublisher_Publish_Success() {
	ctx := context.Background()

	// Use unique topic for this test
	testTopic := "test.raw.measurements.kafka.success"

	// Create topic if it doesn't exist
	suite.createTopicIfNotExistsForTest(testTopic)

	// Create publisher for this test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, testTopic)
	suite.Require().NoError(err, "Failed to create Kafka publisher")
	defer publisher.Close()

	// Create test measurement
	soilHumidity := 45.2
	airHumidity := 60.1
	temperature := 22.5
	lightIntensity := 800.0

	measurement := &model.Measurement{
		ControllerID:   "sensor-001",
		SoilHumidity:   &soilHumidity,
		AirHumidity:    &airHumidity,
		Temperature:    &temperature,
		LightIntensity: &lightIntensity,
		Timestamp:      time.Now().UTC(),
	}

	// Publish measurement
	err = publisher.Publish(ctx, measurement)
	suite.Require().NoError(err, "Publishing measurement should succeed")

	// Verify message was received using a separate consumer
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   testTopic,
		GroupID: "test-kafka-success-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Read messages until we find the one with the correct controller ID
	var receivedMeasurement model.Measurement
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
		if receivedMeasurement.ControllerID == measurement.ControllerID {
			found = true
		}
	}

	// Assert measurement data
	assert.Equal(suite.T(), measurement.ControllerID, receivedMeasurement.ControllerID)
	if measurement.SoilHumidity != nil && receivedMeasurement.SoilHumidity != nil {
		assert.Equal(suite.T(), *measurement.SoilHumidity, *receivedMeasurement.SoilHumidity)
	}
	if measurement.AirHumidity != nil && receivedMeasurement.AirHumidity != nil {
		assert.Equal(suite.T(), *measurement.AirHumidity, *receivedMeasurement.AirHumidity)
	}
	if measurement.Temperature != nil && receivedMeasurement.Temperature != nil {
		assert.Equal(suite.T(), *measurement.Temperature, *receivedMeasurement.Temperature)
	}
	if measurement.LightIntensity != nil && receivedMeasurement.LightIntensity != nil {
		assert.Equal(suite.T(), *measurement.LightIntensity, *receivedMeasurement.LightIntensity)
	}
	assert.Equal(suite.T(), measurement.ControllerID, string(msg.Key))
}

func (suite *KafkaIntegrationTestSuite) TestKafkaPublisher_Publish_MultipleMeasurements() {
	ctx := context.Background()

	// Use unique topic for this test
	testTopic := "test.raw.measurements.kafka.multi"

	// Create topic if it doesn't exist
	suite.createTopicIfNotExistsForTest(testTopic)

	// Create publisher for this test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, testTopic)
	suite.Require().NoError(err, "Failed to create Kafka publisher")
	defer publisher.Close()

	// Create test measurements
	soilHumidity1 := 50.0
	temperature2 := 25.0

	measurements := []*model.Measurement{
		{
			ControllerID: "sensor-002",
			SoilHumidity: &soilHumidity1,
			Timestamp:    time.Now().UTC(),
		},
		{
			ControllerID: "sensor-003",
			Temperature:  &temperature2,
			Timestamp:    time.Now().UTC(),
		},
	}

	// Publish all measurements
	for _, measurement := range measurements {
		err = publisher.Publish(ctx, measurement)
		suite.Require().NoError(err, "Publishing measurement should succeed")
	}

	// Verify messages were published by checking that we can read them
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   testTopic,
		GroupID: "test-multi-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	receivedCount := 0
	controllerIDs := make(map[string]bool)

	// Try to read messages until we get at least the number we sent
	for receivedCount < len(measurements) {
		select {
		case <-ctx.Done():
			suite.T().Fatalf("Timeout waiting for messages. Received %d, expected %d", receivedCount, len(measurements))
		default:
			msg, err := reader.ReadMessage(ctx)
			if err != nil {
				continue // Try again
			}

			var receivedMeasurement model.Measurement
			if err := json.Unmarshal(msg.Value, &receivedMeasurement); err != nil {
				continue // Skip invalid messages
			}

			// Only count messages that match our expected controller IDs
			if receivedMeasurement.ControllerID == "sensor-002" || receivedMeasurement.ControllerID == "sensor-003" {
				controllerIDs[receivedMeasurement.ControllerID] = true
				receivedCount++

				// Break if we've received all expected messages
				if receivedCount >= len(measurements) {
					break
				}
			}
		}
	}

	// Check that all controller IDs are present
	assert.Contains(suite.T(), controllerIDs, "sensor-002")
	assert.Contains(suite.T(), controllerIDs, "sensor-003")
	assert.GreaterOrEqual(suite.T(), receivedCount, len(measurements))
}

func (suite *KafkaIntegrationTestSuite) TestKafkaPublisher_Publish_JSONStructure() {
	ctx := context.Background()

	// Use unique topic for this test
	testTopic := "test.raw.measurements.kafka.json"

	// Create topic if it doesn't exist
	suite.createTopicIfNotExistsForTest(testTopic)

	// Create publisher for this test
	publisher, err := kafkaadapter.NewPublisher([]string{"queue-data-ingestion:9092"}, testTopic)
	suite.Require().NoError(err, "Failed to create Kafka publisher")
	defer publisher.Close()

	// Create test measurement with optional fields
	soilHumidity := 42.5
	lightIntensity := 750.0

	measurement := &model.Measurement{
		ControllerID:   "sensor-004",
		SoilHumidity:   &soilHumidity,
		AirHumidity:    nil, // Test optional fields
		Temperature:    nil,
		LightIntensity: &lightIntensity,
		Timestamp:      time.Now().UTC(),
	}

	// Publish measurement
	err = publisher.Publish(ctx, measurement)
	suite.Require().NoError(err, "Publishing measurement should succeed")

	// Verify message structure using a separate consumer
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"queue-data-ingestion:9092"},
		Topic:   testTopic,
		GroupID: "test-json-group",
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Read messages until we find the one with the correct controller ID
	var rawJSON map[string]interface{}
	var msg kafka.Message
	found := false
	for !found {
		var err error
		msg, err = reader.ReadMessage(ctx)
		if err != nil {
			suite.Require().NoError(err, "Should be able to read published message")
			break
		}

		// Parse as raw JSON to verify structure
		err = json.Unmarshal(msg.Value, &rawJSON)
		suite.Require().NoError(err, "Should be able to unmarshal JSON")

		// Check if this is the message we sent
		if rawJSON["id_controller"] == "sensor-004" {
			found = true
		}
	}

	// Verify required fields are present
	assert.Equal(suite.T(), "sensor-004", rawJSON["id_controller"])
	assert.NotNil(suite.T(), rawJSON["timestamp"])

	// Verify optional fields
	assert.Equal(suite.T(), 42.5, rawJSON["soil_humidity"])
	assert.Equal(suite.T(), 750.0, rawJSON["light_intensity"])

	// Verify nil fields are not present in JSON
	assert.NotContains(suite.T(), rawJSON, "air_humidity")
	assert.NotContains(suite.T(), rawJSON, "temperature")
}

func TestKafkaIntegrationTestSuite(t *testing.T) {
	suite.Run(t, new(KafkaIntegrationTestSuite))
}
