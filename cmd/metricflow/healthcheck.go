package main

import (
	"fmt"
	"github.com/vkuryndin/metricflow/internal/config"
	"net"
	"net/http"
	"time"
)

func healthcheck() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	addr := cfg.HTTPAddr
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	return checkReady("http://127.0.0.1:"+port+"/readyz", &http.Client{Timeout: 2 * time.Second})
}
func checkReady(url string, c *http.Client) error {
	r, err := c.Get(url)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("readiness status %d", r.StatusCode)
	}
	return nil
}
