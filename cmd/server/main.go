package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"high-load-ai-service/configs"
	"high-load-ai-service/internal/analytics"
	"high-load-ai-service/internal/cache"
	_ "net/http/pprof"
)

// Глобальные метрики Prometheus
var (
	httpRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests.",
		},
		[]string{"path", "method"},
	)

	metricsProcessed = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "analytics_metrics_processed_total",
			Help: "Total number of metrics processed by analytics.",
		},
	)

	// Текущий rolling average (для Grafana).
	// Обновляется фоновой горутиной раз в секунду (см. main),
	// чтобы Grafana видела актуальное значение даже без вызовов /analyze.
	currentRollingAverage = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "analytics_rolling_average",
			Help: "Current rolling average of RPS.",
		},
	)

	// Количество аномалий (для Grafana).
	// Аналогично — обновляется фоновой горутиной.
	anomaliesTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "analytics_anomalies_total",
			Help: "Total number of detected anomalies.",
		},
	)

	// Гистограмма времени ответа HTTP (latency)
	httpRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "Duration of HTTP requests in seconds.",
			Buckets: prometheus.DefBuckets, // Стандартные бакеты prometheus.DefBuckets включают 0.05 (50 мс),
			// что соответствует требованию задания latency < 50 мс.
		},
		[]string{"path", "method"},
	)
)

func init() {
	prometheus.MustRegister(httpRequestsTotal)
	prometheus.MustRegister(metricsProcessed)
	prometheus.MustRegister(currentRollingAverage)
	prometheus.MustRegister(anomaliesTotal)
	prometheus.MustRegister(httpRequestDuration)
}

// middleware для измерения latency
func withMetrics(next http.HandlerFunc, path, method string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next(w, r)
		duration := time.Since(start).Seconds()
		httpRequestDuration.WithLabelValues(path, method).Observe(duration)
	}
}

func main() {
	cfg := configs.Load()

	logger := slog.New(slog.NewTextHandler(
		os.Stdout,
		&slog.HandlerOptions{
			Level: slog.LevelInfo,
		},
	))

	// Запуск pprof на отдельном порту (для профилирования)
	go func() {
		logger.Info("pprof server started", "address", ":6060")
		if err := http.ListenAndServe(":6060", nil); err != nil {
			logger.Error("pprof server failed", "error", err)
		}
	}()

	// Инициализация Redis
	redisClient := cache.NewRedisClient(
		cfg.RedisAddr,
		cfg.RedisPassword,
		cfg.RedisDB,
		cfg.RedisPoolSize,
	)
	defer redisClient.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := redisClient.Ping(ctx)
	cancel()

	if err != nil {
		logger.Error("Redis connection failed", "error", err)
		os.Exit(1)
	}

	logger.Info("Redis connected", "address", cfg.RedisAddr)

	// Инициализация аналитики
	anal := analytics.NewAnalytics(
		cfg.AnalyticsWindowSize,
		cfg.AnomalyThreshold,
		cfg.AnalyticsChannelSize,
		cfg.AnalyticsWarmupFraction,
	)

	// Фоновая горутина: единственный источник обновления gauges аналитики.
	// Prometheus скрейпит GET /metrics (promhttp), а не GET /analyze,
	// поэтому без фонового обновления gauges оставались бы 0 при отсутствии
	// вызовов /analyze, и график "rolling average" в Grafana был бы плоским.

	reportedAnomalies := 0

	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			avg, anomalies, _ := anal.GetStats()

			currentRollingAverage.Set(avg)

			if anomalies > reportedAnomalies {
				anomaliesTotal.Add(
					float64(anomalies - reportedAnomalies),
				)
				reportedAnomalies = anomalies
			}
		}
	}()

	mux := http.NewServeMux()

	// 1. Healthcheck
	mux.HandleFunc("GET /health", withMetrics(func(w http.ResponseWriter, r *http.Request) {
		httpRequestsTotal.WithLabelValues("/health", "GET").Inc()
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}, "/health", "GET"))

	// 2. Readiness
	mux.HandleFunc("GET /ready", withMetrics(func(w http.ResponseWriter, r *http.Request) {
		httpRequestsTotal.WithLabelValues("/ready", "GET").Inc()
		ctx, cancel := context.WithTimeout(r.Context(), cfg.RedisPingTimeout)
		defer cancel()

		if err := redisClient.Ping(ctx); err != nil {
			http.Error(w, "Redis unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("READY"))
	}, "/ready", "GET"))

	// 3. Прием метрик (POST /metrics)
	mux.HandleFunc("POST /metrics", withMetrics(func(w http.ResponseWriter, r *http.Request) {
		httpRequestsTotal.WithLabelValues("/metrics", "POST").Inc()

		var metric analytics.Metric
		if err := json.NewDecoder(r.Body).Decode(&metric); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}

		select {
		case anal.MetricsCh <- metric:
			metricsProcessed.Inc()
		default:
			logger.Warn("Analytics channel is full, dropping metric")
		}

		redisCtx, cancel := context.WithTimeout(r.Context(), cfg.RedisOpTimeout)
		defer cancel()

		metricJSON, _ := json.Marshal(metric)
		key := "metric:" + time.Unix(metric.Timestamp, 0).Format(time.RFC3339Nano)

		if err := redisClient.Set(redisCtx, key, metricJSON, cfg.MetricTTL); err != nil {
			logger.Warn("Failed to save metric to Redis", "error", err)
		}

		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte("Metric accepted"))
	}, "/metrics", "POST"))

	// 4. Получение аналитики (GET /analyze)
	// currentRollingAverage (Gauge) и anomaliesTotal (Counter)
	// обновляются фоновой горутиной.
	// (см. выше). Здесь только читаем GetStats() и возвращаем JSON —
	// без дублирующего Set, чтобы был один источник истины для gauges.
	mux.HandleFunc("GET /analyze", withMetrics(func(w http.ResponseWriter, r *http.Request) {
		httpRequestsTotal.WithLabelValues("/analyze", "GET").Inc()

		avg, anomalies, count := anal.GetStats()

		response := map[string]interface{}{
			"rolling_average": avg,
			"anomalies_count": anomalies,
			"window_fill":     count,
			"window_size":     cfg.AnalyticsWindowSize,
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
	}, "/analyze", "GET"))

	// 5. Экспорт метрик для Prometheus (GET /metrics)
	// promhttp.Handler() не обёрнут в withMetrics — чтобы scrape Prometheus
	// не учитывался в httpRequestsTotal и не искажал RPS.
	mux.Handle("GET /metrics", promhttp.Handler())

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("HTTP server started", "address", cfg.HTTPAddr)
		serverErrors <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server failed", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("Shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("Graceful shutdown failed", "error", err)
		if closeErr := server.Close(); closeErr != nil {
			logger.Error("Server close failed", "error", closeErr)
		}
	}

	logger.Info("Application stopped")
}
