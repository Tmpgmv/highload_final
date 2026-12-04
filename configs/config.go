package configs

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr        string // Адрес и порт, на котором Go-сервер слушает входящие HTTP-запросы.
	RedisAddr       string // Адрес сервера Redis.
	RedisPassword   string // Пароль для подключения к Redis (пустая строка, если пароль не задан).
	RedisDB         int    // Номер базы данных Redis (0-15).
	RedisPoolSize   int    // Размер пула соединений Redis. Должен быть > 0.

	ShutdownTimeout time.Duration // Максимальное время, которое ваш сервис готов ждать при корректном (graceful) завершении работы.

	AnalyticsWindowSize  int     // AnalyticsWindowSize — размер скользящего окна (количество последних событий), по которому считается среднее и стандартное отклонение.
	AnomalyThreshold     float64 // AnomalyThreshold — порог Z-score для детекции аномалий. Если отклонение текущего значения от среднего превышает этот порог (в единицах стандартных отклонений σ), событие считается аномалией.
	AnalyticsChannelSize int     // AnalyticsChannelSize — размер буфера канала для передачи метрик в аналитику.

	MetricTTL time.Duration // MetricTTL — время жизни (TTL) метрик в Redis.

	HTTPReadTimeout  time.Duration // HTTPReadTimeout — таймаут чтения HTTP-запроса.
	HTTPWriteTimeout time.Duration // HTTPWriteTimeout — таймаут записи HTTP-ответа.
	HTTPIdleTimeout  time.Duration // HTTPIdleTimeout — таймаут keep-alive соединений.

	RedisOpTimeout   time.Duration // RedisOpTimeout — таймаут операций с Redis (например, Set).
	RedisPingTimeout time.Duration // RedisPingTimeout — таймаут ping Redis (для readiness probe).
	AnalyticsWarmupFraction float64 // Доля окна для прогрева перед детекцией аномалий (0.0–1.0).
}

func Load() Config {
	return Config{
		HTTPAddr:        getEnv("HTTP_ADDR", ":8080"),
		RedisAddr:       getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:   getEnv("REDIS_PASSWORD", ""),
		RedisDB:         getEnvIntAllowZero("REDIS_DB", 0),
		RedisPoolSize:   getEnvInt("REDIS_POOL_SIZE", 20),

		ShutdownTimeout: time.Duration(getEnvInt("SHUTDOWN_TIMEOUT_SECONDS", 10)) * time.Second,

		AnalyticsWindowSize:  getEnvInt("ANALYTICS_WINDOW_SIZE", 50),
		AnomalyThreshold:     getEnvFloat("ANOMALY_THRESHOLD", 2.0),
		AnalyticsChannelSize: getEnvInt("ANALYTICS_CHANNEL_SIZE", 10000),

		MetricTTL: time.Duration(getEnvInt("METRIC_TTL_SECONDS", 300)) * time.Second,

		HTTPReadTimeout:  time.Duration(getEnvInt("HTTP_READ_TIMEOUT_SECONDS", 10)) * time.Second,
		HTTPWriteTimeout: time.Duration(getEnvInt("HTTP_WRITE_TIMEOUT_SECONDS", 10)) * time.Second,
		HTTPIdleTimeout:  time.Duration(getEnvInt("HTTP_IDLE_TIMEOUT_SECONDS", 60)) * time.Second,

		RedisOpTimeout:   time.Duration(getEnvInt("REDIS_OP_TIMEOUT_SECONDS", 1)) * time.Second,
		RedisPingTimeout: time.Duration(getEnvInt("REDIS_PING_TIMEOUT_SECONDS", 2)) * time.Second,
		AnalyticsWarmupFraction: getEnvFloat("ANALYTICS_WARMUP_FRACTION", 0.5),
	}
}

func getEnv(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}

func getEnvInt(key string, fallback int) int {
	// Для переменных, которые НЕ могут содержать 0.
	// Пример: REDIS_POOL_SIZE.
	// Ср. getEnvIntAllowZero.

	value := os.Getenv(key)
	if value == "" {
		return fallback
	}

	result, err := strconv.Atoi(value)
	if err != nil || result <= 0 {
		return fallback
	}

	return result
}

func getEnvIntAllowZero(key string, fallback int) int {
	// Для переменных, которые могут содержать 0.
	// Пример: REDIS_DB по умолчанию имеет значение 0.
	// 0 в Redis — это тоже валидная база.
	// В реальных проектах часто используют разные базы для разных задач:
	// DB 0 — кэш сессий или пользовательских данных.
	// DB 1 — метрики, аналитика или очереди задач.
	// Вывод: не отказываемся от нуля, но только для части переменных.
	// Это позволяет, например, безопасно очистить базу аналитики (FLUSHDB в DB 1), не затронув кэш в DB 0.
	// Ср. getEnvInt.

	value := os.Getenv(key)
	if value == "" {
		return fallback
	}

	result, err := strconv.Atoi(value)
	if err != nil || result < 0 { // Мягкая проверка: 0 допустим, отрицательные - нет
		return fallback
	}

	return result
}

func getEnvFloat(key string, fallback float64) float64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	result, err := strconv.ParseFloat(value, 64)
	if err != nil || result <= 0 {
		return fallback
	}
	return result
}