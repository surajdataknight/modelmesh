// Command modelmesh runs the ModelMesh LLM gateway.
//
//	MODELMESH_API_KEYS=dev:sk-dev-local-key modelmesh -config configs/local.json
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/gateway"
	"github.com/surajdataknight/modelmesh/internal/metrics"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "modelmesh:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "configs/local.json", "path to the JSON config file")
	check := flag.Bool("check", false, "validate the config and exit")
	showVersion := flag.Bool("version", false, "print the version and exit")
	probe := flag.String("probe", "", "GET this URL and exit 0 if it answers 200, else 1 (container health checks)")
	flag.Parse()

	if *showVersion {
		fmt.Printf("modelmesh %s (%s)\n", version, runtime.Version())
		return nil
	}
	if *probe != "" {
		return probeURL(*probe)
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	if *check {
		fmt.Printf("config %s is valid: %d providers, %d models\n", *cfgPath, len(cfg.Providers), len(cfg.Models))
		for _, w := range cfg.Warnings() {
			fmt.Println("warning:", w)
		}
		return nil
	}

	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.LogLevel))
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	reg := metrics.NewRegistry()
	metrics.RegisterRuntime(reg)
	gw, err := gateway.New(cfg, log, reg)
	if err != nil {
		return err
	}
	srv := gateway.NewServer(gw)
	pub, adm, err := srv.Listen()
	if err != nil {
		return err
	}

	for _, w := range cfg.Warnings() {
		log.Warn(w)
	}
	if cfg.Auth.Mode == "none" {
		log.Warn("authentication is disabled (auth.mode = none); do not expose this listener")
	}
	if cfg.AdminListen != "" && !config.IsLoopback(cfg.AdminListen) {
		log.Warn("admin listener is not bound to loopback; metrics and pprof are exposed", "admin_listen", cfg.AdminListen)
	}
	log.Info("modelmesh started", "version", version, "listen", pub.Addr().String(),
		"admin", cfg.AdminListen, "providers", len(cfg.Providers), "models", len(cfg.Models), "tls", cfg.TLS.Enabled())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(pub, adm) }()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	stop() // a second signal now terminates immediately
	log.Info("shutdown started", "delay", cfg.Timeouts.ShutdownDelay.D().String(),
		"grace", cfg.Timeouts.ShutdownGrace.D().String())
	if err := srv.Shutdown(context.Background()); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	if err := <-errc; err != nil {
		return err
	}
	log.Info("shutdown complete")
	return nil
}

// probeURL is the health check for images that have no shell or curl.
func probeURL(url string) error {
	c := &http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("probe %s: HTTP %d", url, resp.StatusCode)
	}
	return nil
}
