package model

import "time"

// Measurement represents sensor measurement data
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

// HasAtLeastOneMeasurement returns true if the measurement contains at least one sensor reading
func (m *Measurement) HasAtLeastOneMeasurement() bool {
	return m.SoilHumidity != nil ||
		m.AirHumidity != nil ||
		m.Temperature != nil ||
		m.LightIntensity != nil
}
