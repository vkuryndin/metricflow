package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
)

// File configuration uses the same defaults and validation as container environment configuration.
// A present JSON file is authoritative; environment variables are only a fallback when absent.
const DefaultPath = "config.json"

type fileConfig struct {
	HTTPAddr       string `json:"http_addr"`
	PprofAddr      string `json:"pprof_addr"`
	RequestTimeout string `json:"request_timeout"`
	Redis          struct {
		Addr     string `json:"addr"`
		Password string `json:"password"`
		Prefix   string `json:"prefix"`
		DB       int    `json:"db"`
		PoolSize int    `json:"pool_size"`
		Timeout  string `json:"timeout"`
	} `json:"redis"`
	Processing struct {
		Workers    int `json:"workers"`
		QueueSize  int `json:"queue_size"`
		CASRetries int `json:"cas_retries"`
	} `json:"processing"`
	Cache struct {
		Enabled bool   `json:"enabled"`
		TTL     string `json:"ttl"`
	} `json:"cache"`
	RateLimit struct {
		Enabled bool `json:"enabled"`
		RPS     int  `json:"rps"`
		Burst   int  `json:"burst"`
	} `json:"rate_limit"`
}

func fileDefaults() fileConfig {
	c, _ := Parse(func(string) (string, bool) { return "", false })
	var f fileConfig
	f.HTTPAddr, f.PprofAddr, f.RequestTimeout = c.HTTPAddr, c.PprofAddr, c.RequestTimeout.String()
	f.Redis.Addr, f.Redis.Password, f.Redis.Prefix = c.RedisAddr, c.RedisPassword, c.RedisPrefix
	f.Redis.DB, f.Redis.PoolSize, f.Redis.Timeout = c.RedisDB, c.RedisPool, c.RedisTimeout.String()
	f.Processing.Workers, f.Processing.QueueSize, f.Processing.CASRetries = c.Workers, c.Queue, c.CASRetries
	f.Cache.Enabled, f.Cache.TTL = c.CacheEnabled, c.CacheTTL.String()
	f.RateLimit.Enabled, f.RateLimit.RPS, f.RateLimit.Burst = c.RateLimitEnabled, c.RateLimitRPS, c.RateLimitBurst
	return f
}

func LoadFile(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer file.Close()
	return decodeFile(file)
}

func decodeFile(r io.Reader) (Config, error) {
	f := fileDefaults()
	p := &f
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Config{}, fmt.Errorf("invalid config JSON: %w", err)
	}
	if p == nil {
		return Config{}, errors.New("config must be a JSON object")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return Config{}, errors.New("config must contain exactly one JSON object")
	}
	m := map[string]string{
		"HTTP_ADDR": f.HTTPAddr, "PPROF_ADDR": f.PprofAddr, "REQUEST_TIMEOUT": f.RequestTimeout,
		"REDIS_ADDR": f.Redis.Addr, "REDIS_PASSWORD": f.Redis.Password, "REDIS_PREFIX": f.Redis.Prefix,
		"REDIS_DB": strconv.Itoa(f.Redis.DB), "REDIS_POOL_SIZE": strconv.Itoa(f.Redis.PoolSize), "REDIS_TIMEOUT": f.Redis.Timeout,
		"WORKERS": strconv.Itoa(f.Processing.Workers), "QUEUE_SIZE": strconv.Itoa(f.Processing.QueueSize), "CAS_RETRIES": strconv.Itoa(f.Processing.CASRetries),
		"CACHE_ENABLED": strconv.FormatBool(f.Cache.Enabled), "CACHE_TTL": f.Cache.TTL,
		"RATE_LIMIT_ENABLED": strconv.FormatBool(f.RateLimit.Enabled), "RATE_LIMIT_RPS": strconv.Itoa(f.RateLimit.RPS), "RATE_LIMIT_BURST": strconv.Itoa(f.RateLimit.Burst),
	}
	return Parse(func(k string) (string, bool) { v, ok := m[k]; return v, ok })
}

func Load() (Config, error) {
	c, err := LoadFile(DefaultPath)
	if errors.Is(err, os.ErrNotExist) {
		return Parse(os.LookupEnv)
	}
	return c, err
}
