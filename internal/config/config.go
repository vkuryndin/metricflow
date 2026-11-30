package config

import (
	"fmt"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr, PprofAddr, RedisAddr, RedisPassword, RedisPrefix string
	RedisDB, RedisPool, Workers, Queue, CASRetries             int
	RedisTimeout, RequestTimeout, CacheTTL                     time.Duration
	CacheEnabled, RateLimitEnabled                             bool
	RateLimitRPS, RateLimitBurst                               int
}

func Parse(lookup func(string) (string, bool)) (Config, error) {
	get := func(k, d string) string {
		if v, ok := lookup(k); ok {
			return v
		}
		return d
	}
	c := Config{HTTPAddr: get("HTTP_ADDR", ":8080"), PprofAddr: get("PPROF_ADDR", "127.0.0.1:6060"), RedisAddr: get("REDIS_ADDR", "127.0.0.1:6379"), RedisPassword: get("REDIS_PASSWORD", ""), RedisPrefix: get("REDIS_PREFIX", "metricflow:v1:"), CacheEnabled: true}
	for _, v := range []struct {
		k           string
		p           *int
		d, min, max int
	}{{"REDIS_DB", &c.RedisDB, 0, 0, 15}, {"REDIS_POOL_SIZE", &c.RedisPool, 32, 1, 512}, {"WORKERS", &c.Workers, 16, 1, 512}, {"QUEUE_SIZE", &c.Queue, 2048, 1, 100000}, {"CAS_RETRIES", &c.CASRetries, 32, 1, 256}, {"RATE_LIMIT_RPS", &c.RateLimitRPS, 1000, 0, 10000000}, {"RATE_LIMIT_BURST", &c.RateLimitBurst, 5000, 1, 10000000}} {
		n, e := strconv.Atoi(get(v.k, strconv.Itoa(v.d)))
		if e != nil || n < v.min || n > v.max {
			return c, fmt.Errorf("%s must be an integer in [%d,%d]", v.k, v.min, v.max)
		}
		*v.p = n
	}
	for _, v := range []struct {
		k           string
		p           *time.Duration
		d, min, max time.Duration
	}{{"REDIS_TIMEOUT", &c.RedisTimeout, 500 * time.Millisecond, 10 * time.Millisecond, 30 * time.Second}, {"REQUEST_TIMEOUT", &c.RequestTimeout, 3 * time.Second, 100 * time.Millisecond, 2 * time.Minute}, {"CACHE_TTL", &c.CacheTTL, 60 * time.Second, time.Second, 24 * time.Hour}} {
		n, e := time.ParseDuration(get(v.k, v.d.String()))
		if e != nil || n < v.min || n > v.max {
			return c, fmt.Errorf("%s must be in [%s,%s]", v.k, v.min, v.max)
		}
		*v.p = n
	}
	b, e := strconv.ParseBool(get("CACHE_ENABLED", "true"))
	if e != nil {
		return c, fmt.Errorf("CACHE_ENABLED: %w", e)
	}
	c.CacheEnabled = b
	b, e = strconv.ParseBool(get("RATE_LIMIT_ENABLED", "false"))
	if e != nil {
		return c, fmt.Errorf("RATE_LIMIT_ENABLED: %w", e)
	}
	c.RateLimitEnabled = b
	if c.RateLimitEnabled && c.RateLimitRPS == 0 {
		return c, fmt.Errorf("RATE_LIMIT_RPS must be positive when RATE_LIMIT_ENABLED is true")
	}
	if c.HTTPAddr == "" || c.RedisAddr == "" || c.RedisPrefix == "" {
		return c, fmt.Errorf("HTTP_ADDR, REDIS_ADDR and REDIS_PREFIX must not be empty")
	}
	return c, nil
}
