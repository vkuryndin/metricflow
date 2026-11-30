package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFileConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	data := `{"http_addr":":8088","pprof_addr":"","redis":{"addr":"192.168.179.129:6379","password":"sample","db":3},"processing":{"workers":4},"cache":{"enabled":false,"ttl":"2m"},"rate_limit":{"enabled":true,"rps":1000}}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != ":8088" || c.PprofAddr != "" || c.RedisAddr != "192.168.179.129:6379" || c.RedisPassword != "sample" || c.RedisDB != 3 || c.Workers != 4 || c.Queue != 2048 || c.CacheEnabled || c.CacheTTL != 2*time.Minute || !c.RateLimitEnabled || c.RateLimitRPS != 1000 || c.RateLimitBurst != 5000 {
		t.Fatal("incorrect JSON configuration")
	}
}
func TestFileDefaults(t *testing.T) {
	c, err := decodeFile(strings.NewReader(`{}`))
	d, _ := Parse(func(string) (string, bool) { return "", false })
	if err != nil || c != d {
		t.Fatal("file and environment defaults differ", err)
	}
}
func TestFileInvalid(t *testing.T) {
	for _, data := range []string{`null`, `[]`, `{} {}`, `{"unknown":1}`, `{"redis":{"unknown":1}}`, `{"redis":{"db":16}}`, `{"cache":{"ttl":"bad"}}`, `{"processing":{"workers":0}}`, `{"rate_limit":{"rps":-1}}`, `{"rate_limit":{"enabled":"true"}}`, `{"rate_limit":{"enabled":true,"rps":0}}`, `{"redis":{"password":42}}`} {
		if _, err := decodeFile(strings.NewReader(data)); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}
func TestFileMissing(t *testing.T) {
	if _, err := LoadFile(filepath.Join(t.TempDir(), "missing.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}
func TestExampleConfig(t *testing.T) {
	c, err := LoadFile(filepath.Join("..", "..", "config.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	if c.RedisPassword != "" || c.RedisAddr == "" || c.RateLimitEnabled || c.RateLimitRPS != 1000 || c.RateLimitBurst != 5000 {
		t.Fatal("invalid example")
	}
}

func TestFileRateLimitDisabled(t *testing.T) {
	for _, data := range []string{`{"rate_limit":{"enabled":false,"rps":1000,"burst":5000}}`, `{"rate_limit":{"rps":0}}`} {
		c, err := decodeFile(strings.NewReader(data))
		if err != nil || c.RateLimitEnabled {
			t.Fatal(c, err)
		}
	}
}
