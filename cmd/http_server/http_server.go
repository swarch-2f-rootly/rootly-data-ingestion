package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	structuredlog "rootly-data-ingestion/util/log"
	"syscall"
	"time"

	"rootly-data-ingestion/config"
	httpadapter "rootly-data-ingestion/internal/adapter/http"
	"rootly-data-ingestion/internal/adapter/kafka"
	"rootly-data-ingestion/internal/application/usecase"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func main() {
	// Initialize logger using the structured logger from util/log
	appLogger, err := structuredlog.New()
	if err != nil {
		panic("Failed to initialize logger: " + err.Error())
	}

	// Set global logger variables
	structuredlog.Logger = appLogger.Zap()
	structuredlog.SugaredLogger = appLogger.Sugar()

	logger := structuredlog.Logger

	// Load configuration
	cfg, err := config.Load(".", "config")
	if err != nil {
		logger.Fatal("Failed to load configuration", zap.Error(err))
	}

	logger.Info("Starting Data Ingestion Service",
		zap.String("version", cfg.App.Version),
		zap.String("env", string(cfg.Env)))

	// Set Gin mode based on environment
	if cfg.Env.IsProd() {
		gin.SetMode(gin.ReleaseMode)
	} else {
		gin.SetMode(gin.DebugMode)
	}

	// Initialize Kafka publisher (adapter)
	// Use the first topic from the Kafka topics configuration
	kafkaTopic := "raw.measurements" // default
	if len(cfg.Kafka.Topics) > 0 {
		kafkaTopic = cfg.Kafka.Topics[0]
	}

	kafkaPublisher, err := kafka.NewPublisher(
		cfg.Kafka.Brokers,
		kafkaTopic,
	)
	if err != nil {
		logger.Fatal("Failed to create Kafka publisher", zap.Error(err))
	}
	defer kafkaPublisher.Close()

	logger.Info("Connected to Kafka",
		zap.Strings("brokers", cfg.Kafka.Brokers),
		zap.String("topic", kafkaTopic))

	// Initialize use case (application layer)
	ingestUseCase := usecase.NewIngestMeasurementUseCase(kafkaPublisher)

	// Initialize HTTP handler (adapter)
	httpHandler := httpadapter.NewHTTPHandler(ingestUseCase)

	// Initialize Gin router
	router := gin.New()

	// Add middleware
	router.Use(gin.Logger())
	router.Use(gin.Recovery())

	// Setup routes
	httpHandler.SetupRoutes(router)

	// Create HTTP server
	server := &http.Server{
		Addr:    cfg.HTTPServer.Addr,
		Handler: router,
	}

	// Start server in a goroutine
	go func() {
		logger.Info("Starting HTTP server",
			zap.String("address", cfg.HTTPServer.Addr))

		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("Failed to start HTTP server", zap.Error(err))
		}
	}()

	// Wait for interrupt signal to gracefully shutdown the server
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down Data Ingestion Service...")

	// Graceful shutdown with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		logger.Error("Server forced to shutdown", zap.Error(err))
	}

	logger.Info("Data Ingestion Service stopped")
}
