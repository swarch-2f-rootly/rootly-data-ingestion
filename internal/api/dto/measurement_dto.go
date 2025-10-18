package dto

import (
	"rootly-data-ingestion/internal/core/model"
	"time"
)

// MeasurementDTO represents the HTTP request body for measurement ingestion
// Mirrors the Measurement domain model but adapted for HTTP communication
type MeasurementDTO struct {
	// ControllerID uniquely identifies the sensor controller device
	ControllerID string `json:"id_controller" binding:"required"`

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
	Timestamp time.Time `json:"timestamp,omitempty"`
}

// ToDomain converts the DTO to a domain Measurement model
func (dto *MeasurementDTO) ToDomain() *model.Measurement {
	timestamp := dto.Timestamp
	// If timestamp is zero, use current time
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}

	return &model.Measurement{
		ControllerID:   dto.ControllerID,
		SoilHumidity:   dto.SoilHumidity,
		AirHumidity:    dto.AirHumidity,
		Temperature:    dto.Temperature,
		LightIntensity: dto.LightIntensity,
		Timestamp:      timestamp,
	}
}
