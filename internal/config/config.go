package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ArmanKarapetyanG/error-inspector/internal/auth"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/conf"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/diag"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/pgpool"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/tracing"
)

// AppConfig holds application settings loaded from YAML and environment variables.
type AppConfig struct {
	AppName  string         `yaml:"appName" env:"APP_NAME"`
	Env      string         `yaml:"env" env:"ENV"`
	LogMode  string         `yaml:"logMode" env:"LOG_MODE"`
	LogLevel string         `yaml:"logLevel" env:"LOG_LEVEL"`
	HTTP     HTTPConfig     `yaml:"http" envPrefix:"HTTP_"`
	Diag     diag.Config    `yaml:"diag" envPrefix:"DIAG_"`
	Trace    tracing.Config `yaml:"trace" envPrefix:"TRACE_"`
	Postgres pgpool.Config  `yaml:"postgres" envPrefix:"POSTGRES_"`
	Kafka    KafkaConfig    `yaml:"kafka"`
	Workers  WorkerConfig   `yaml:"workers" envPrefix:"WORKERS_"`
	Auth     auth.Config    `yaml:"auth" envPrefix:"AUTH_"`
	Runtime  RuntimeConfig  `yaml:"runtime" envPrefix:"RUNTIME_"`
	UI       UIConfig       `yaml:"ui" envPrefix:"UI_"`
}

// HTTPConfig controls the API listener, static files, and request shutdown deadlines.
type HTTPConfig struct {
	Address             string        `yaml:"address" env:"ADDRESS"`
	WebDirectory        string        `yaml:"webDirectory" env:"WEB_DIRECTORY"`
	RequestTimeout      time.Duration `yaml:"requestTimeout" env:"REQUEST_TIMEOUT"`
	ShutdownTimeout     time.Duration `yaml:"shutdownTimeout" env:"SHUTDOWN_TIMEOUT"`
	ReadHeaderTimeout   time.Duration `yaml:"readHeaderTimeout" env:"READ_HEADER_TIMEOUT"`
	ReadTimeout         time.Duration `yaml:"readTimeout" env:"READ_TIMEOUT"`
	ResponseGracePeriod time.Duration `yaml:"responseGracePeriod" env:"RESPONSE_GRACE_PERIOD"`
	IdleTimeout         time.Duration `yaml:"idleTimeout" env:"IDLE_TIMEOUT"`
	MaxHeaderBytes      int           `yaml:"maxHeaderBytes" env:"MAX_HEADER_BYTES"`
	MaxRequestBodyBytes int64         `yaml:"maxRequestBodyBytes" env:"MAX_REQUEST_BODY_BYTES"`
	DefaultPageLimit    int           `yaml:"defaultPageLimit" env:"DEFAULT_PAGE_LIMIT"`
	MaxPageLimit        int           `yaml:"maxPageLimit" env:"MAX_PAGE_LIMIT"`
	HistoryPageLimit    int           `yaml:"historyPageLimit" env:"HISTORY_PAGE_LIMIT"`
	MaxHistoryPageLimit int           `yaml:"maxHistoryPageLimit" env:"MAX_HISTORY_PAGE_LIMIT"`
	SummaryGroupLimit   int           `yaml:"summaryGroupLimit" env:"SUMMARY_GROUP_LIMIT"`
}

type RuntimeConfig struct {
	HealthCheckTimeout time.Duration `yaml:"healthCheckTimeout" env:"HEALTH_CHECK_TIMEOUT"`
	StartupTimeout     time.Duration `yaml:"startupTimeout" env:"STARTUP_TIMEOUT"`
}

type UIConfig struct {
	PollInterval            time.Duration `yaml:"pollInterval" env:"POLL_INTERVAL"`
	MaxPreviousHistoryPages int           `yaml:"maxPreviousHistoryPages" env:"MAX_PREVIOUS_HISTORY_PAGES"`
}

// New loads YAML configuration, applies environment overrides, and validates it.
func New() (*AppConfig, error) {
	cfg := &AppConfig{}

	if err := conf.Load(cfg, ""); err != nil {
		return nil, fmt.Errorf("load configuration: %w", err)
	}

	return cfg, nil
}

// Validate checks settings shared by the inspector's components.
func (c *AppConfig) Validate() error {
	if strings.TrimSpace(c.AppName) == "" {
		return errors.New("appName is required")
	}
	if !c.Trace.Disabled && strings.TrimSpace(c.Trace.ServerURL) == "" {
		return errors.New("trace.serverURL is required when tracing is enabled")
	}
	if c.Runtime.HealthCheckTimeout <= 0 || c.Runtime.StartupTimeout <= 0 {
		return errors.New("runtime.healthCheckTimeout and startupTimeout must be positive")
	}
	if c.UI.PollInterval < time.Millisecond || c.UI.PollInterval.Milliseconds() > math.MaxInt32 {
		return errors.New("ui.pollInterval must fit a positive browser timer in milliseconds")
	}
	if c.UI.MaxPreviousHistoryPages < 1 {
		return errors.New("ui.maxPreviousHistoryPages must be positive")
	}

	return errors.Join(
		ValidatePostgres(c.Postgres),
		c.Kafka.validate(),
		c.HTTP.validate(),
		c.validateWorkers(),
	)
}

// ValidatePostgres checks database connection settings for the inspector and migrator.
func ValidatePostgres(pg pgpool.Config) error {
	if err := pg.Validate(); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	if pg.MaxOpenConns < 0 || pg.MaxOpenConns > math.MaxInt32 {
		return errors.New("postgres.maxOpenConns must fit a nonnegative pgx int32 connection count")
	}
	if pg.ConnMaxLifeTime < 0 || pg.ConnMaxIdleTime < 0 {
		return errors.New("postgres connection lifetimes must not be negative")
	}

	return nil
}

func (c *HTTPConfig) validate() error {
	if c.Address == "" {
		return errors.New("http.address is required")
	}
	if c.RequestTimeout <= 0 || c.ResponseGracePeriod <= 0 {
		return errors.New("http.requestTimeout and responseGracePeriod must be positive")
	}
	if c.ReadHeaderTimeout <= 0 || c.ReadTimeout <= 0 {
		return errors.New("http.readHeaderTimeout and readTimeout must be positive")
	}
	responseTimeout := c.RequestTimeout + c.ResponseGracePeriod
	if responseTimeout < time.Millisecond || responseTimeout.Milliseconds() > math.MaxInt32 {
		return errors.New("http response deadline must fit a positive browser timer in milliseconds")
	}
	if c.ShutdownTimeout <= responseTimeout {
		return errors.New("http.shutdownTimeout must exceed the HTTP response deadline")
	}
	if c.MaxRequestBodyBytes < 1 {
		return errors.New("http.maxRequestBodyBytes must be positive")
	}
	if c.DefaultPageLimit < 1 || c.MaxPageLimit < c.DefaultPageLimit {
		return errors.New("http.defaultPageLimit must be positive and not exceed maxPageLimit")
	}
	if c.HistoryPageLimit < 1 || c.MaxHistoryPageLimit < c.HistoryPageLimit {
		return errors.New("http.historyPageLimit must be positive and not exceed maxHistoryPageLimit")
	}
	if c.SummaryGroupLimit < 1 {
		return errors.New("http.summaryGroupLimit must be positive")
	}

	return nil
}
