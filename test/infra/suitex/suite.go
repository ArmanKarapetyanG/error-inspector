//go:build integration

// Package suitex connects isolation tests to a running inspector, PostgreSQL, and Kafka.
package suitex

import (
	"cmp"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/pgpool"
)

// Suite owns the clients used by one isolation test.
type Suite struct {
	*testing.T
	Config   *config.AppConfig
	DB       *pgxpool.Pool
	HTTP     *http.Client
	BaseURL  string
	Producer *kgo.Client
	Actor    string
}

// New starts a parallel test with a bounded context and connects to CONFIG_PATH's services.
func New(t *testing.T) (context.Context, *Suite) {
	t.Helper()
	t.Parallel()

	const timeout = time.Minute

	require.NotEmpty(t, os.Getenv("CONFIG_PATH"), "CONFIG_PATH must point to the running isolation environment")
	cfg, err := config.New()
	require.NoError(t, err, "load isolation configuration")

	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)

	host, port, err := net.SplitHostPort(cfg.HTTP.Address)
	require.NoError(t, err)
	switch host {
	case "", "0.0.0.0", "::":
		host = "127.0.0.1"
	}
	s := &Suite{
		T:       t,
		Config:  cfg,
		HTTP:    &http.Client{Transport: &http.Transport{}, Timeout: cfg.HTTP.RequestTimeout},
		BaseURL: "http://" + net.JoinHostPort(host, port),
	}
	t.Cleanup(s.HTTP.CloseIdleConnections)
	s.connectDatabase(ctx)
	s.Producer = s.NewKafkaClient()
	s.Eventually(ctx, func() bool { return s.Producer.Ping(ctx) == nil }, "Kafka is reachable")
	s.loadSession(ctx)

	return ctx, s
}

// NewKafkaClient creates a client using the application's connection settings and closes it after the test.
func (s *Suite) NewKafkaClient(opts ...kgo.Opt) *kgo.Client {
	s.Helper()

	tlsConfig, err := s.Config.Kafka.Connection.TLS()
	require.NoError(s, err, "configure Kafka client")
	options := []kgo.Opt{
		kgo.SeedBrokers(s.Config.Kafka.Connection.Brokers()...),
		kgo.ClientID("error-inspector-isolation"),
		kgo.RecordDeliveryTimeout(s.Config.Kafka.Producers.Resend.DeliveryTimeout),
	}
	if tlsConfig != nil {
		options = append(options, kgo.DialTLSConfig(tlsConfig))
	}
	options = append(options, opts...)
	client, err := kgo.NewClient(options...)
	require.NoError(s, err, "create Kafka client")
	s.Cleanup(client.Close)

	return client
}

// Eventually polls on the test goroutine so checks can safely use require and stop at ctx's deadline.
func (s *Suite) Eventually(ctx context.Context, check func() bool, message string) {
	s.Helper()

	const interval = 100 * time.Millisecond

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			s.Fatalf("%s: %v", message, err)
		}
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			s.Fatalf("%s: %v", message, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *Suite) connectDatabase(ctx context.Context) {
	s.Helper()

	db, err := pgpool.New(s.Config.Postgres)
	require.NoError(s, err, "open PostgreSQL")
	s.DB = db
	s.Cleanup(db.Close)
	s.Eventually(ctx, func() bool { return db.Ping(ctx) == nil }, "PostgreSQL is reachable")
}

func (s *Suite) loadSession(ctx context.Context) {
	s.Helper()

	var session oapi.Session
	s.Eventually(ctx, func() bool {
		request, err := http.NewRequestWithContext(
			ctx,
			http.MethodGet,
			s.BaseURL+"/api/session",
			nil,
		)
		require.NoError(s, err)
		response, err := s.HTTP.Do(request)
		if err != nil {
			return false
		}
		defer func() { require.NoError(s, response.Body.Close()) }()
		require.Equal(
			s,
			http.StatusOK,
			response.StatusCode,
			"isolation environment must allow access without a token",
		)
		require.NoError(s, json.NewDecoder(response.Body).Decode(&session))

		return true
	}, "inspector session is available at "+s.BaseURL)
	require.True(s, session.CanWrite, "isolation environment must permit writes")
	s.Actor = cmp.Or(session.Email, session.Username, session.Subject)
	require.NotEmpty(s, s.Actor, "inspector session has no audit actor")
}

type queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func Rows[T any](ctx context.Context, t testing.TB, db queryer, scan pgx.RowToFunc[T], query string, args ...any) []T {
	t.Helper()
	rows, err := db.Query(ctx, query, args...)
	require.NoError(t, err)
	result, err := pgx.CollectRows(rows, scan)
	require.NoError(t, err)

	return result
}

func One[T any](ctx context.Context, t testing.TB, db queryer, query string, args ...any) T {
	t.Helper()
	rows, err := db.Query(ctx, query, args...)
	require.NoError(t, err)
	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[T])
	require.NoError(t, err)

	return row
}
