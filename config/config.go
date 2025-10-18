package config

import (
	"flag"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cast"
	"github.com/spf13/viper"
)

// Constants
const (
	TrueStr = "true" // String representation of boolean true value
)

type Env string

func (e Env) IsProd() bool {
	return e == "prod"
}

var GlobalConfig *Config
var configMutex sync.RWMutex
var lastConfigChangeTime time.Time

// GetLastConfigChangeTime returns the time when the config was last changed
func GetLastConfigChangeTime() time.Time {
	configMutex.RLock()
	defer configMutex.RUnlock()
	return lastConfigChangeTime
}

type Config struct {
	Env           Env               `yaml:"env" mapstructure:"env"`
	App           *AppConfig        `yaml:"app" mapstructure:"app"`
	HTTPServer    *HttpServerConfig `yaml:"http_server" mapstructure:"http_server"`
	MetricsServer *MetricsConfig    `yaml:"metrics_server" mapstructure:"metrics_server"`
	Log           *LogConfig        `yaml:"log" mapstructure:"log"`
	Kafka         *KafkaConfig      `yaml:"kafka" mapstructure:"kafka"`
	MigrationDir  string            `yaml:"migration_dir" mapstructure:"migration_dir"`
}

type AppConfig struct {
	Name    string `yaml:"name" mapstructure:"name"`
	Debug   bool   `yaml:"debug" mapstructure:"debug"`
	Version string `yaml:"version" mapstructure:"version"`
}

type HttpServerConfig struct {
	Addr            string `yaml:"addr" mapstructure:"addr"`
	Pprof           bool   `yaml:"pprof" mapstructure:"pprof"`
	DefaultPageSize int    `yaml:"default_page_size" mapstructure:"default_page_size"`
	MaxPageSize     int    `yaml:"max_page_size" mapstructure:"max_page_size"`
	ReadTimeout     string `yaml:"read_timeout" mapstructure:"read_timeout"`
	WriteTimeout    string `yaml:"write_timeout" mapstructure:"write_timeout"`
}

type MetricsConfig struct {
	Addr    string `yaml:"addr" mapstructure:"addr"`
	Enabled bool   `yaml:"enabled" mapstructure:"enabled"`
	Path    string `yaml:"path" mapstructure:"path"`
}

type LogConfig struct {
	SavePath         string `yaml:"save_path" mapstructure:"save_path"`
	FileName         string `yaml:"file_name" mapstructure:"file_name"`
	MaxSize          int    `yaml:"max_size" mapstructure:"max_size"`
	MaxAge           int    `yaml:"max_age" mapstructure:"max_age"`
	LocalTime        bool   `yaml:"local_time" mapstructure:"local_time"`
	Compress         bool   `yaml:"compress" mapstructure:"compress"`
	Level            string `yaml:"level" mapstructure:"level"`
	EnableConsole    bool   `yaml:"enable_console" mapstructure:"enable_console"`
	EnableColor      bool   `yaml:"enable_color" mapstructure:"enable_color"`
	EnableCaller     bool   `yaml:"enable_caller" mapstructure:"enable_caller"`
	EnableStacktrace bool   `yaml:"enable_stacktrace" mapstructure:"enable_stacktrace"`
}

type KafkaConfig struct {
	Brokers           []string `yaml:"brokers" mapstructure:"brokers"`
	Topics            []string `yaml:"topics" mapstructure:"topics"`
	GroupID           string   `yaml:"group_id" mapstructure:"group_id"`
	ClientID          string   `yaml:"client_id" mapstructure:"client_id"`
	SessionTimeout    string   `yaml:"session_timeout" mapstructure:"session_timeout"`
	HeartbeatInterval string   `yaml:"heartbeat_interval" mapstructure:"heartbeat_interval"`
	AutoOffsetReset   string   `yaml:"auto_offset_reset" mapstructure:"auto_offset_reset"`
	EnableAutoCommit  bool     `yaml:"enable_auto_commit" mapstructure:"enable_auto_commit"`
	SecurityProtocol  string   `yaml:"security_protocol" mapstructure:"security_protocol"`
	SASLMechanism     string   `yaml:"sasl_mechanism" mapstructure:"sasl_mechanism"`
	SASLUsername      string   `yaml:"sasl_username" mapstructure:"sasl_username"`
	SASLPassword      string   `yaml:"sasl_password" mapstructure:"sasl_password"`
	SSLCertLocation   string   `yaml:"ssl_cert_location" mapstructure:"ssl_cert_location"`
	SSLKeyLocation    string   `yaml:"ssl_key_location" mapstructure:"ssl_key_location"`
	SSLKeyPassword    string   `yaml:"ssl_key_password" mapstructure:"ssl_key_password"`
	SSLCA             string   `yaml:"ssl_ca" mapstructure:"ssl_ca"`
}

func Load(configPath string, configFile string) (*Config, error) {
	conf := &Config{}
	vip := viper.New()

	// Configure environment variables with DATA_INGESTION prefix
	vip.SetEnvPrefix("DATA_INGESTION")
	vip.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	vip.AutomaticEnv()

	// Unmarshal configuration from environment variables
	err := vip.Unmarshal(conf)
	if err != nil {
		return nil, err
	}

	// Apply environment variable overrides
	applyEnvOverrides(conf)

	return conf, nil
}

// applyEnvOverrides applies environment variable overrides to the configuration
func applyEnvOverrides(conf *Config) {
	// Apply config overrides by category
	applyAppEnvOverrides(conf)
	applyHTTPServerEnvOverrides(conf)
	applyMetricsServerEnvOverrides(conf)
	applyKafkaEnvOverrides(conf)
	applyLogEnvOverrides(conf)

	// Migration directory
	if migrationDir := os.Getenv("DATA_INGESTION_MIGRATION_DIR"); migrationDir != "" {
		conf.MigrationDir = migrationDir
	}
}

// applyAppEnvOverrides applies App related environment variables
func applyAppEnvOverrides(conf *Config) {
	// Environment
	if env := os.Getenv("DATA_INGESTION_ENV"); env != "" {
		conf.Env = Env(env)
	}

	// Initialize App config if it doesn't exist
	if conf.App == nil {
		conf.App = &AppConfig{}
	}

	// App config
	if name := os.Getenv("DATA_INGESTION_APP_NAME"); name != "" {
		conf.App.Name = name
	}
	if debug := os.Getenv("DATA_INGESTION_APP_DEBUG"); debug != "" {
		conf.App.Debug = debug == TrueStr
	}
	if version := os.Getenv("DATA_INGESTION_APP_VERSION"); version != "" {
		conf.App.Version = version
	}
}

// applyHTTPServerEnvOverrides applies HTTP server related environment variables
func applyHTTPServerEnvOverrides(conf *Config) {
	// Initialize default values if HTTPServer config doesn't exist
	if conf.HTTPServer == nil {
		conf.HTTPServer = &HttpServerConfig{
			Addr: ":8080", // default port
		}
	}

	if addr := os.Getenv("DATA_INGESTION_HTTP_SERVER_ADDR"); addr != "" {
		conf.HTTPServer.Addr = addr
	}
	if pprof := os.Getenv("DATA_INGESTION_HTTP_SERVER_PPROF"); pprof != "" {
		conf.HTTPServer.Pprof = pprof == TrueStr
	}
	if pageSize := os.Getenv("DATA_INGESTION_HTTP_SERVER_DEFAULT_PAGE_SIZE"); pageSize != "" {
		if val, err := strconv.Atoi(pageSize); err == nil {
			conf.HTTPServer.DefaultPageSize = val
		}
	}
	if maxPageSize := os.Getenv("DATA_INGESTION_HTTP_SERVER_MAX_PAGE_SIZE"); maxPageSize != "" {
		if val, err := strconv.Atoi(maxPageSize); err == nil {
			conf.HTTPServer.MaxPageSize = val
		}
	}
	if readTimeout := os.Getenv("DATA_INGESTION_HTTP_SERVER_READ_TIMEOUT"); readTimeout != "" {
		conf.HTTPServer.ReadTimeout = readTimeout
	}
	if writeTimeout := os.Getenv("DATA_INGESTION_HTTP_SERVER_WRITE_TIMEOUT"); writeTimeout != "" {
		conf.HTTPServer.WriteTimeout = writeTimeout
	}
}

// applyMetricsServerEnvOverrides applies metrics server related environment variables
func applyMetricsServerEnvOverrides(conf *Config) {
	// Initialize MetricsServer if it doesn't exist
	if conf.MetricsServer == nil {
		conf.MetricsServer = &MetricsConfig{
			Addr:    ":9090",
			Enabled: true,
			Path:    "/metrics",
		}
	}

	if addr := os.Getenv("DATA_INGESTION_METRICS_SERVER_ADDR"); addr != "" {
		conf.MetricsServer.Addr = addr
	}
	if enabled := os.Getenv("DATA_INGESTION_METRICS_SERVER_ENABLED"); enabled != "" {
		conf.MetricsServer.Enabled = enabled == TrueStr
	}
	if path := os.Getenv("DATA_INGESTION_METRICS_SERVER_PATH"); path != "" {
		conf.MetricsServer.Path = path
	}
}

// applyKafkaEnvOverrides applies Kafka related environment variables
func applyKafkaEnvOverrides(conf *Config) {
	// Initialize Kafka config if it doesn't exist
	if conf.Kafka == nil {
		conf.Kafka = &KafkaConfig{
			Brokers:           []string{"localhost:9092"},
			Topics:            []string{"raw.measurements"},
			GroupID:           "default-consumer-group",
			ClientID:          "default-client",
			SessionTimeout:    "10s",
			HeartbeatInterval: "3s",
			AutoOffsetReset:   "earliest",
			EnableAutoCommit:  true,
		}

	}

	if brokers := os.Getenv("DATA_INGESTION_KAFKA_BROKERS"); brokers != "" {
		conf.Kafka.Brokers = strings.Split(brokers, ",")
	}
	if topics := os.Getenv("DATA_INGESTION_KAFKA_TOPICS"); topics != "" {
		conf.Kafka.Topics = strings.Split(topics, ",")
	}
	if groupID := os.Getenv("DATA_INGESTION_KAFKA_GROUP_ID"); groupID != "" {
		conf.Kafka.GroupID = groupID
	}
	if clientID := os.Getenv("DATA_INGESTION_KAFKA_CLIENT_ID"); clientID != "" {
		conf.Kafka.ClientID = clientID
	}
	if sessionTimeout := os.Getenv("DATA_INGESTION_KAFKA_SESSION_TIMEOUT"); sessionTimeout != "" {
		conf.Kafka.SessionTimeout = sessionTimeout
	}
	if heartbeatInterval := os.Getenv("DATA_INGESTION_KAFKA_HEARTBEAT_INTERVAL"); heartbeatInterval != "" {
		conf.Kafka.HeartbeatInterval = heartbeatInterval
	}
	if autoOffsetReset := os.Getenv("DATA_INGESTION_KAFKA_AUTO_OFFSET_RESET"); autoOffsetReset != "" {
		conf.Kafka.AutoOffsetReset = autoOffsetReset
	}
	if enableAutoCommit := os.Getenv("DATA_INGESTION_KAFKA_ENABLE_AUTO_COMMIT"); enableAutoCommit != "" {
		conf.Kafka.EnableAutoCommit = enableAutoCommit == TrueStr
	}
	if securityProtocol := os.Getenv("DATA_INGESTION_KAFKA_SECURITY_PROTOCOL"); securityProtocol != "" {
		conf.Kafka.SecurityProtocol = securityProtocol
	}
	if saslMechanism := os.Getenv("DATA_INGESTION_KAFKA_SASL_MECHANISM"); saslMechanism != "" {
		conf.Kafka.SASLMechanism = saslMechanism
	}
	if saslUsername := os.Getenv("DATA_INGESTION_KAFKA_SASL_USERNAME"); saslUsername != "" {
		conf.Kafka.SASLUsername = saslUsername
	}
	if saslPassword := os.Getenv("DATA_INGESTION_KAFKA_SASL_PASSWORD"); saslPassword != "" {
		conf.Kafka.SASLPassword = saslPassword
	}
	if sslCertLocation := os.Getenv("DATA_INGESTION_KAFKA_SSL_CERT_LOCATION"); sslCertLocation != "" {
		conf.Kafka.SSLCertLocation = sslCertLocation
	}
	if sslKeyLocation := os.Getenv("DATA_INGESTION_KAFKA_SSL_KEY_LOCATION"); sslKeyLocation != "" {
		conf.Kafka.SSLKeyLocation = sslKeyLocation
	}
	if sslKeyPassword := os.Getenv("DATA_INGESTION_KAFKA_SSL_KEY_PASSWORD"); sslKeyPassword != "" {
		conf.Kafka.SSLKeyPassword = sslKeyPassword
	}
	if sslCA := os.Getenv("DATA_INGESTION_KAFKA_SSL_CA"); sslCA != "" {
		conf.Kafka.SSLCA = sslCA
	}
}

// applyLogEnvOverrides applies Log related environment variables
func applyLogEnvOverrides(conf *Config) {
	// Initialize Log config if it doesn't exist
	if conf.Log == nil {
		conf.Log = &LogConfig{}
	}

	if savePath := os.Getenv("DATA_INGESTION_LOG_SAVE_PATH"); savePath != "" {
		conf.Log.SavePath = savePath
	}
	if fileName := os.Getenv("DATA_INGESTION_LOG_FILE_NAME"); fileName != "" {
		conf.Log.FileName = fileName
	}
	if maxSize := os.Getenv("DATA_INGESTION_LOG_MAX_SIZE"); maxSize != "" {
		if val, err := strconv.Atoi(maxSize); err == nil {
			conf.Log.MaxSize = val
		}
	}
	if maxAge := os.Getenv("DATA_INGESTION_LOG_MAX_AGE"); maxAge != "" {
		if val, err := strconv.Atoi(maxAge); err == nil {
			conf.Log.MaxAge = val
		}
	}
	if localTime := os.Getenv("DATA_INGESTION_LOG_LOCAL_TIME"); localTime != "" {
		conf.Log.LocalTime = localTime == TrueStr
	}
	if compress := os.Getenv("DATA_INGESTION_LOG_COMPRESS"); compress != "" {
		conf.Log.Compress = compress == TrueStr
	}
	if level := os.Getenv("DATA_INGESTION_LOG_LEVEL"); level != "" {
		conf.Log.Level = level
	}
	if enableConsole := os.Getenv("DATA_INGESTION_LOG_ENABLE_CONSOLE"); enableConsole != "" {
		conf.Log.EnableConsole = enableConsole == TrueStr
	}
	if enableColor := os.Getenv("DATA_INGESTION_LOG_ENABLE_COLOR"); enableColor != "" {
		conf.Log.EnableColor = enableColor == TrueStr
	}
	if enableCaller := os.Getenv("DATA_INGESTION_LOG_ENABLE_CALLER"); enableCaller != "" {
		conf.Log.EnableCaller = enableCaller == TrueStr
	}
	if enableStacktrace := os.Getenv("DATA_INGESTION_LOG_ENABLE_STACKTRACE"); enableStacktrace != "" {
		conf.Log.EnableStacktrace = enableStacktrace == TrueStr
	}
}

func Init(path, file string) {
	configPath := flag.String("config-path", path, "path to configuration path")
	configFile := flag.String("config-file", file, "name of configuration file (without extension)")
	flag.Parse()

	conf, err := Load(*configPath, *configFile)
	if err != nil {
		panic("Load config fail : " + err.Error())
	}
	GlobalConfig = conf
}

// GetDuration converts a duration string to time.Duration
func GetDuration(durationStr string) time.Duration {
	return cast.ToDuration(durationStr)
}
