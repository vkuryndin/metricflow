package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCheckReady(t *testing.T) {
	for _, code := range []int{200, 503, 504} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code) }))
		err := checkReady(s.URL, s.Client())
		s.Close()
		if (err == nil) != (code == 200) {
			t.Fatalf("code %d, error %v", code, err)
		}
	}
}
func TestCheckReadyNetworkError(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	s.Close()
	if checkReady(s.URL, s.Client()) == nil {
		t.Fatal("expected failure")
	}
}
