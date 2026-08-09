package coord

import (
	"os"

	"github.com/redis/go-redis/v9"
)

// NewClient builds a Redis client for the coordination layer. addr falls back
// to REDIS_ADDR then localhost:6380 (the compose mapping).
func NewClient(addr string) *redis.Client {
	if addr == "" {
		addr = os.Getenv("REDIS_ADDR")
	}

	if addr == "" {
		addr = "localhost:6380"
	}

	return redis.NewClient(&redis.Options{Addr: addr})
}
