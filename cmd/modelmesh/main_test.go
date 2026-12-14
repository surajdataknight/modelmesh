package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProbe(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			w.WriteHeader(http.StatusServiceUnavailable) // like /readyz while draining
		}
	}))
	if err := probeURL(ts.URL + "/readyz"); err != nil {
		t.Fatalf("200: %v", err)
	}
	if err := probeURL(ts.URL + "/draining"); err == nil {
		t.Fatal("503 should fail the probe")
	}
	ts.Close()
	if err := probeURL(ts.URL + "/readyz"); err == nil {
		t.Fatal("a closed port should fail the probe")
	}
}
