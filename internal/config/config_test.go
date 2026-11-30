package config

import (
	"testing"
	"time"
)

func parse(m map[string]string) (Config, error) {
	return Parse(func(k string) (string, bool) { v, ok := m[k]; return v, ok })
}
func TestDefaults(t *testing.T) {
	c, e := parse(nil)
	if e != nil || c.Workers != 16 || c.RedisAddr != "127.0.0.1:6379" || !c.CacheEnabled || c.CacheTTL != time.Minute || c.PprofAddr != "127.0.0.1:6060" {
		t.Fatal(c, e)
	}
}
func TestOverrides(t *testing.T) {
	c, e := parse(map[string]string{"REDIS_ADDR": "192.168.179.129:6379", "CACHE_ENABLED": "false", "CACHE_TTL": "2m", "WORKERS": "4", "PPROF_ADDR": "", "REDIS_DB": "3", "REDIS_PASSWORD": "example"})
	if e != nil || c.RedisAddr != "192.168.179.129:6379" || c.CacheEnabled || c.CacheTTL != 2*time.Minute || c.Workers != 4 || c.PprofAddr != "" || c.RedisDB != 3 || c.RedisPassword != "example" {
		t.Fatal(c, e)
	}
}
func TestInvalid(t *testing.T) {
	for k, v := range map[string]string{"REDIS_DB": "16", "WORKERS": "0", "QUEUE_SIZE": "0", "CAS_RETRIES": "-1", "REDIS_POOL_SIZE": "bad", "CACHE_ENABLED": "yes", "CACHE_TTL": "0s", "REDIS_TIMEOUT": "abc", "REQUEST_TIMEOUT": "1ms", "HTTP_ADDR": "", "REDIS_ADDR": "", "REDIS_PREFIX": ""} {
		t.Run(k, func(t *testing.T) {
			if _, e := parse(map[string]string{k: v}); e == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}

func TestRateLimitConfig(t *testing.T) {
	for _, tc := range []struct {
		name       string
		env        map[string]string
		enabled    bool
		rps, burst int
	}{
		{"defaults", nil, false, 1000, 5000},
		{"enabled", map[string]string{"RATE_LIMIT_ENABLED": "true", "RATE_LIMIT_RPS": "100000", "RATE_LIMIT_BURST": "1000"}, true, 100000, 1000},
		{"disabled with positive rate", map[string]string{"RATE_LIMIT_ENABLED": "false", "RATE_LIMIT_RPS": "500"}, false, 500, 5000},
		{"legacy zero", map[string]string{"RATE_LIMIT_RPS": "0"}, false, 0, 5000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := parse(tc.env)
			if err != nil || c.RateLimitEnabled != tc.enabled || c.RateLimitRPS != tc.rps || c.RateLimitBurst != tc.burst {
				t.Fatal(c, err)
			}
		})
	}
	for _, env := range []map[string]string{
		{"RATE_LIMIT_RPS": "-1"}, {"RATE_LIMIT_BURST": "0"}, {"RATE_LIMIT_ENABLED": "yes"}, {"RATE_LIMIT_ENABLED": "true", "RATE_LIMIT_RPS": "0"},
	} {
		if _, err := parse(env); err == nil {
			t.Fatal(env)
		}
	}
}
