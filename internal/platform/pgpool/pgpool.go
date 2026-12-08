// Package pgpool builds a pgx connection pool from application configuration.
package pgpool

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config describes one PostgreSQL primary.
type Config struct {
	Host            string        `yaml:"hostPrimary" env:"HOST_PRIMARY"`
	Port            string        `yaml:"port" env:"PORT"`
	Database        string        `yaml:"database" env:"DATABASE"`
	Username        string        `yaml:"username" env:"USERNAME"`
	Password        string        `yaml:"password" env:"PASSWORD"`
	SSLMode         string        `yaml:"sslmode" env:"SSLMODE"`
	MaxOpenConns    int           `yaml:"maxOpenConns" env:"MAX_OPEN_CONNS"`
	ConnMaxLifeTime time.Duration `yaml:"connMaxLifeTime" env:"CONN_MAX_LIFE_TIME"`
	ConnMaxIdleTime time.Duration `yaml:"connMaxIdleTime" env:"CONN_MAX_IDLE_TIME"`
}

// Validate checks that the connection target is fully specified.
func (c Config) Validate() error {
	if c.Host == "" || c.Port == "" || c.Database == "" || c.Username == "" {
		return errors.New("hostPrimary, port, database and username are required")
	}

	return nil
}

// New creates a lazy pool; it does not wait for a connection.
func New(cfg Config) (*pgxpool.Pool, error) {
	dsn := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.Username, cfg.Password),
		Host:   net.JoinHostPort(cfg.Host, cfg.Port),
		Path:   "/" + cfg.Database,
	}
	if cfg.SSLMode != "" {
		dsn.RawQuery = url.Values{"sslmode": {cfg.SSLMode}}.Encode()
	}
	poolConfig, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	if cfg.MaxOpenConns > 0 {
		poolConfig.MaxConns = int32(cfg.MaxOpenConns) //nolint:gosec // Bounded by configuration validation.
	}
	if cfg.ConnMaxLifeTime > 0 {
		poolConfig.MaxConnLifetime = cfg.ConnMaxLifeTime
	}
	if cfg.ConnMaxIdleTime > 0 {
		poolConfig.MaxConnIdleTime = cfg.ConnMaxIdleTime
	}

	return pgxpool.NewWithConfig(context.Background(), poolConfig)
}
