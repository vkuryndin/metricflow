package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vkuryndin/metricflow/internal/config"
	"github.com/vkuryndin/metricflow/internal/engine"
	"github.com/vkuryndin/metricflow/internal/httpapi"
	"github.com/vkuryndin/metricflow/internal/redisstore"
	"github.com/vkuryndin/metricflow/internal/telemetry"
)

var version = "dev"

func main() {
	if len(os.Args) == 2 && os.Args[1] == "-healthcheck" {
		if err := healthcheck(); err != nil {
			os.Exit(1)
		}
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("service stopped", "error", err)
		os.Exit(1)
	}
}
func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	metrics := telemetry.New()
	metrics.SetCacheEnabled(cfg.CacheEnabled)
	metrics.SetAnomalyLogger(logger)
	store := redisstore.New(redisstore.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, Prefix: cfg.RedisPrefix, DB: cfg.RedisDB, PoolSize: cfg.RedisPool, Timeout: cfg.RedisTimeout, Observe: metrics.Redis})
	defer store.Close()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.RequestTimeout)
	err = store.Ping(ctx)
	cancel()
	if err != nil {
		logger.Warn("Redis unavailable at startup; readiness will be false", "error", err)
	}
	svc := engine.New(store, metrics, engine.Options{Workers: cfg.Workers, Queue: cfg.Queue, CASRetries: cfg.CASRetries, CacheEnabled: cfg.CacheEnabled, CacheTTL: cfg.CacheTTL})
	defer svc.Close()
	metrics.RegisterQueue(svc.QueueLength)
	var limiter *httpapi.Limiter
	if cfg.RateLimitEnabled {
		limiter = httpapi.NewLimiter(float64(cfg.RateLimitRPS), cfg.RateLimitBurst)
	}
	server := &http.Server{Addr: cfg.HTTPAddr, Handler: httpapi.NewLimited(svc, metrics, metrics.Handler(), cfg.RequestTimeout, logger, limiter), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: cfg.RequestTimeout + 5*time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	defer listener.Close()
	// Profiling stays on a separate listener; never add its port to the public Service/Ingress.
	var profile *http.Server
	if cfg.PprofAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		profile = &http.Server{Addr: cfg.PprofAddr, Handler: mux, ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second}
		pl, err := net.Listen("tcp", cfg.PprofAddr)
		if err != nil {
			return err
		}
		defer pl.Close()
		go func() {
			if err := profile.Serve(pl); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("pprof listener stopped", "error", err)
			}
		}()
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	logger.Info("MetricFlow started", "version", version, "http", listener.Addr().String(), "workers", cfg.Workers, "cache", cfg.CacheEnabled, "pprof", cfg.PprofAddr, "rate_limit_enabled", cfg.RateLimitEnabled, "rate_limit_rps", cfg.RateLimitRPS, "rate_limit_burst", cfg.RateLimitBurst)
	stop, cancelStop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancelStop()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-stop.Done():
	}
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	err = server.Shutdown(shutdown)
	if err != nil {
		_ = server.Close()
	}
	if profile != nil {
		_ = profile.Close()
	}
	logger.Info("MetricFlow stopped")
	return err
}
