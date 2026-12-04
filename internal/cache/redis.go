package cache

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisClient struct {
	client *redis.Client
}

func NewRedisClient(
	addr string,
	password string,
	db int,
	poolSize int,
) *RedisClient {
	// Защита от некорректного конфига
	if poolSize <= 0 {
		poolSize = 20
	}

	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		PoolSize:     poolSize,      // ← из конфига
		MinIdleConns: poolSize / 4,  // ← пропорционально размеру пула
		DialTimeout:  3 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	return &RedisClient{
		client: client,
	}
}

func (r *RedisClient) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Set сохраняет значение по ключу с указанным временем жизни (TTL).
// Используется для кэширования метрик, чтобы они не занимали память бесконечно.
// Если TTL равен 0, ключ будет храниться бессрочно.
func (r *RedisClient) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	return r.client.Set(ctx, key, value, expiration).Err()
}

func (r *RedisClient) Close() error {
	return r.client.Close()
}