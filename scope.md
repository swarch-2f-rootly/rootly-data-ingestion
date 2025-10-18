# **Scope: Data Ingestion Service**

## **1. Service Purpose**

The **Data Ingestion Service** is a minimal, high-throughput microservice whose **only responsibility** is to:

1. Receive raw sensor measurements via a dedicated HTTP endpoint.
2. Publish the unmodified payload to a Kafka topic.
3. Expose a health check endpoint for orchestration systems.

It performs **no validation**, **no transformation**, **no storage**, and **no business logic**. All data is treated as opaque. The service acts as a secure, reliable entry point into the event-driven data pipeline.

---

## **2. Architectural Principles**

### **2.1. Hexagonal Architecture (Ports & Adapters)**

The service strictly follows **Hexagonal Architecture** to decouple core logic from external concerns:

- **Domain/Core Layer (`internal/core`)**  
  Contains only the `Measurement` data structure and the `MessagePublisher` port (interface). No external dependencies.

- **Application Layer (`internal/application`)**  
  Implements the `IngestMeasurementUseCase`, which coordinates the single operation: receive → publish.

- **Adapter Layer (`internal/adapter`)**  
  - `http/`: HTTP handlers for `/health` and `/ingest` (using **Gin** web framework).
  - `kafka/`: Concrete implementation of `MessagePublisher` using kafka-go client.

- **API Layer (`internal/api`)**  
  Handles HTTP request parsing, JSON deserialization, and response formatting. Transforms HTTP payloads into domain objects.

Dependencies flow **inward**: outer layers depend on abstractions defined in inner layers. The domain layer has **zero dependencies** on frameworks, databases, or infrastructure.

### **2.2. Dependency Inversion Principle (DIP)**

- High-level modules (e.g., `IngestMeasurementUseCase`) depend **only** on the `MessagePublisher` interface (abstraction).
- Low-level modules (e.g., `KafkaPublisher`) implement this interface.
- This enables:
  - Full unit testability via mocks.
  - Replacement of Kafka with another message broker without changing core logic.
  - Clear separation between policy (what to do) and mechanism (how to do it).

### **2.3. Clean Code & Single Responsibility**

- Each component has **one reason to change**.
- No cross-cutting concerns (e.g., logging, metrics) leak into domain logic.
- All code is **self-documenting**; comments explain *why*, not *what*.
- HTTP handlers **only** handle HTTP concerns (status codes, headers, JSON).
- Kafka adapter **only** handles message publishing.

---

## **3. Project Structure**

/cmd/data-ingestion/
└── main.go # Entry point: wires dependencies, starts HTTP server

/internal/
├── core/
│ ├── model/
│ │ └── measurement.go # Measurement struct (domain model)
│ └── ports/
│ └── message_publisher.go # MessagePublisher interface (port)
│
├── application/
│ └── usecase/
│ └── ingest_measurement.go # IngestMeasurementUseCase
│
├── adapter/
│ ├── http/
│ │ └── handler.go # HTTP handlers for /health and /ingest
│ └── kafka/
│ └── publisher.go # Implements MessagePublisher using Kafka
│
├── api/
│ └── dto/
│ └── measurement_dto.go # DTO for HTTP request body (mirrors Measurement)
│
/config/
└── config.go # Configuration loading (e.g., Kafka bootstrap servers)

/pkg/
└── logger/
└── logger.go # Structured logging (Zap)

/Dockerfile
/go.mod
/go.sum

---

## **4. Domain Model**

The core domain model is defined as follows in `internal/core/model/measurement.go`:

```go
type Measurement struct {
    // ControllerID uniquely identifies the sensor controller device
    ControllerID string `json:"id_controller"`

    // SoilHumidity represents soil moisture percentage (0-100%)
    // Nil if not measured by this controller
    SoilHumidity *float64 `json:"soil_humidity,omitempty"`

    // AirHumidity represents air humidity percentage (0-100%)
    // Nil if not measured by this controller
    AirHumidity *float64 `json:"air_humidity,omitempty"`

    // Temperature represents air temperature in Celsius (-50°C to 60°C)
    // Nil if not measured by this controller
    Temperature *float64 `json:"temperature,omitempty"`

    // LightIntensity represents light intensity in lux (0-100,000+)
    // Nil if not measured by this controller
    LightIntensity *float64 `json:"light_intensity,omitempty"`

    // Timestamp indicates when the measurement was taken (UTC)
    Timestamp time.Time `json:"timestamp"`
}
```

---

## **5. Endpoints**

### **5.1. Health Check**

- **Method**: GET
- **Path**: `/health`
- **Response**: 200 OK with body `{"status":"ok"}`
- **Purpose**: Used by Docker Compose, Kubernetes, and monitoring systems to verify service liveness.

### **5.2. Data Ingestion**

- **Method**: POST
- **Path**: `/ingest`
- **Request Body (JSON)**:

  ```json
  {
    "id_controller": "sensor-001",
    "soil_humidity": 45.2,
    "air_humidity": 60.1,
    "temperature": 22.5,
    "light_intensity": 800.0,
    "timestamp": "2024-06-15T10:30:00Z"
  }
  ```

- **Validation**: None. All fields except `id_controller` and `timestamp` are optional (nullable). The service does not validate ranges, but it should validate the presence of at least one measurement, and the timestamp format.

- **Response**:
  - 202 Accepted on successful Kafka publish.
  - 503 Service Unavailable if Kafka is unreachable or the publisher fails.
- **Behavior**:
  - Deserializes JSON into a Measurement struct.
  - Passes the struct to the IngestMeasurementUseCase.
  - Use case calls MessagePublisher.Publish(measurement).
  - Returns immediately after Kafka acknowledgment (fire-and-forget semantics are not used; at-least-once delivery is assumed via Kafka acks).

---

## **6. Data Flow**

HTTP POST /ingest → HTTPHandler.Ingest
Handler deserializes JSON → MeasurementDTO → Measurement (domain model)
Handler calls IngestMeasurementUseCase.Execute(measurement)
Use case calls MessagePublisher.Publish(measurement)
Kafka adapter serializes Measurement to JSON and publishes to topic raw.measurements
Handler returns 202 Accepted

**Note**: The service does not wait for downstream processing. It only guarantees the message was accepted by Kafka.

---

## **7. Configuration**

All configuration is loaded via environment variables (injected by `rootly-deployment`). **All environment variables must be prefixed with `DATA_INGESTION_`**.

| Variable | Description | Required | Default |
|----------|-------------|----------|---------|
| `DATA_INGESTION_KAFKA_BROKERS` | Comma-separated Kafka broker list | Yes | localhost:9092 |
| `DATA_INGESTION_KAFKA_TOPICS` | Comma-separated Kafka topic list | Yes | raw.measurements |
| `DATA_INGESTION_HTTP_SERVER_ADDR` | HTTP server address (host:port) | Yes | :8080 |

Configuration is loaded in `config/config.go` using the existing `KafkaConfig` and `HttpServerConfig` structures. All variables follow the established naming convention with the `DATA_INGESTION_` prefix. Dependency injection is done manually in the main function.

---

## **8. Testing Strategy**

### **8.1. Unit Tests**

- **Domain**: Minimal; Measurement is a data structure.
- **Use Case**: Mock MessagePublisher; verify Publish is called with correct payload.
- **HTTP Handler**: Mock use case; verify:
  - 202 on success.
  - 503 on use case error.
  - Proper JSON deserialization (including optional fields).

### **8.2. Integration Tests**

- **Kafka Adapter**: Use testcontainers-go to spin up a Kafka container; verify messages are published to the correct topic with correct JSON structure.
- **End-to-End**: Send HTTP request → consume from Kafka topic → assert payload matches input.
- **Note**: All tests must run inside containers as defined in `rootly-deployment`.

### **8.3. Test Structure**
```
test/
├── unit/                    # Tests unitarios con mocks
│   ├── ingest_measurement_usecase_test.go
│   └── http_handler_test.go
├── integration/            # Tests de integración
│   ├── kafka_integration_test.go
│   └── end_to_end_test.go
└── mocks/                  # Mocks generados con testify
    ├── message_publisher.go
    └── ingest_measurement_usecase.go
```

### **8.4. Test Execution**
- **Unit Tests**: `make test-data-ingestion` (ejecuta dentro del contenedor del servicio)
- **Integration Tests**: `make test-data-ingestion-integration` (ejecuta dentro del contenedor del servicio)
- **All Tests**: `make test-data-ingestion-all` (ejecuta dentro del contenedor del servicio)
- **With Coverage**: `make test-data-ingestion-coverage` (ejecuta dentro del contenedor del servicio)
- **Local Development**: `make test` (ejecuta localmente, solo para desarrollo)
- **CI/CD**: Tests must pass with zero failures in the build pipeline using Docker containers.

---

## **9. Non-Functional Requirements**

- **Throughput**: Optimized for high write volume (10k+ req/sec).
- **Latency**: < 10ms p99 for `/ingest` (excluding network).
- **Fault Tolerance**: Returns 503 if Kafka is unavailable; no retries or queuing in this service.
- **Observability**: Structured logging (Zap) with request IDs; no custom metrics or distributed tracing in this service (handled downstream).

---

## **10. Prohibited Practices**

❌ No GraphQL, gRPC, WebSockets, or additional endpoints.  
❌ No validation, transformation, enrichment, or business rules.  
❌ No direct dependencies on Kafka client in domain/application layers.  
❌ No .env files, hardcoded configs, or global variables.
❌ No terminal scripts, documentation files, or markdown beyond code comments.

---

## **10.1. Code Quality Standards**

All code **must** pass the following quality checks with **zero errors** or **zero warnings**:

- **`go fmt`**: Code must be properly formatted. Run `go fmt ./...` before any commit.
- **`golint`**: Code must pass golint checks. Run `golint ./...` and fix all issues.
- **Build verification**: Code must compile successfully with `go build ./...`
- **Test execution**: All tests must pass with `go test ./...`

**CI/CD Requirement**: The build pipeline **must fail** if any of these checks produce errors or warnings. No exceptions allowed.

### **10.2. Logging Standards**

All logging **must** use the structured logger provided in `util/log`. **Never use** basic `zap` loggers or standard library `log` package directly.

- ✅ **Use**: `util/log` package with `log.New()` for initialization
- ✅ **Use**: `log.Logger` and `log.SugaredLogger` global instances
- ❌ **Never use**: `zap.NewProduction()`, `zap.NewDevelopment()`, or direct `zap` imports
- ❌ **Never use**: Standard library `log` package for application logging

The logging system provides structured logging with context support, caller information, and proper configuration through environment variables.

---

## **11. Deployment**

- **Dockerfile**: Lives in this service's root; builds a minimal Go binary with multi-stage build.
- **Orchestration**: All deployment artifacts (Docker Compose, env files, health checks, startup scripts) reside exclusively in `rootly-deployment`.
- **Startup**: Service starts only after Kafka is confirmed healthy (via `rootly-deployment` health checks). The HTTP server binds to `0.0.0.0:$HTTP_PORT`.
