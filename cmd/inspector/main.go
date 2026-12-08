package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/ArmanKarapetyanG/error-inspector/internal/app"
	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/diag"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/tracing"
)

const version = "development"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}
	os.Exit(run())
}

// healthcheck lets a container without a shell probe its own readiness endpoint.
func healthcheck() int {
	cfg, err := config.New()
	if err != nil {
		log.Printf("creating config: %s", err)
		return 1
	}
	client := http.Client{Timeout: cfg.Runtime.HealthCheckTimeout}
	response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/ready", cfg.Diag.Port))
	if err != nil {
		log.Printf("readiness: %s", err)
		return 1
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		log.Printf("readiness: %s", response.Status)
		return 1
	}

	return 0
}

func run() int {
	ctx, cancel := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
		syscall.SIGQUIT,
		syscall.SIGHUP,
	)
	defer cancel()

	cfg, err := config.New()
	if err != nil {
		log.Printf("creating config: %s", err)
		return 1
	}

	logger, err := logx.New(cfg.LogMode, cfg.LogLevel)
	if err != nil {
		log.Printf("creating logger: %s", err)
		return 1
	}
	defer func() {
		if err = logger.Close(); err != nil {
			log.Printf("closing logger: %s", err)
		}
	}()

	stopTracing, err := tracing.Setup(ctx, cfg.Trace, tracing.Service{
		Name: cfg.AppName, Version: version, Environment: cfg.Env,
	})
	if err != nil {
		logger.ErrorCtx(ctx, "create trace provider", logx.Error(err))
		return 1
	}
	defer func() {
		if err = stopTracing(context.WithoutCancel(ctx)); err != nil {
			logger.Error("flush traces", logx.Error(err))
		}
	}()

	diagnostics := diag.NewServer(cfg.Diag, cfg.Runtime.HealthCheckTimeout)
	components, err := app.New(ctx, logger, cfg, diagnostics)
	if err != nil {
		logger.ErrorCtx(ctx, "create application", logx.Error(err))
		return 1
	}
	components = append(
		[]lifecycle.Component{app.HTTPComponent("diagnostics", diagnostics.HTTP(), cfg.HTTP.ShutdownTimeout)},
		components...,
	)

	err = lifecycle.Run(ctx, lifecycle.Options{
		StartTimeout: cfg.Runtime.StartupTimeout,
		StopTimeout:  max(cfg.HTTP.ShutdownTimeout, cfg.Workers.ShutdownTimeout) + cfg.Runtime.StartupTimeout,
	}, components...)
	if err != nil {
		logger.Error("lifecycle error", logx.Error(fmt.Errorf("run: %w", err)))
		return 1
	}

	return 0
}
