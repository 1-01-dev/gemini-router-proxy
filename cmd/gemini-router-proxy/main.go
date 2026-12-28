// Command gemini-router-proxy serves virtual Gemini models with fallback across
// models and Google Cloud projects.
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
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/1-01-dev/gemini-router-proxy/internal/router"
	"github.com/1-01-dev/gemini-router-proxy/internal/server"
)

var version = "dev"

func main() {
	configPath := flag.String("config", "config.yaml", "path to the YAML config")
	check := flag.Bool("check", false, "validate the config and exit")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println(version)
		return
	}
	if err := run(*configPath, *check); err != nil {
		slog.Error("gemini-router-proxy", "error", err)
		os.Exit(1)
	}
}

func run(configPath string, check bool) error {
	cfg, err := server.LoadConfig(configPath)
	if err != nil {
		return err
	}
	engine, err := router.NewEngine(cfg.Router, nil)
	if err != nil {
		return err
	}
	if check {
		for _, route := range engine.Settings() {
			fmt.Printf("%s (%s)\n", route.Name, route.Kind)
			for _, model := range route.Models {
				state := "off"
				if model.Enabled {
					state = "on"
				}
				fmt.Printf("  %-3s %s\n", state, model.ID)
			}
		}
		return nil
	}
	if cfg.StateFile != "" {
		if err := engine.UseStateFile(cfg.StateFile); err != nil {
			return err
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	background, stopBackground := context.WithCancel(context.Background())
	saved := make(chan struct{})
	go func() { engine.Background(background); close(saved) }()

	httpServer := &http.Server{
		Addr:              cfg.Listen,
		Handler:           server.New(cfg, engine),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	failed := make(chan error, 1)
	go func() { failed <- httpServer.ListenAndServe() }()
	slog.Info("listening", "address", cfg.Listen, "version", version)

	select {
	case err = <-failed:
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err = httpServer.Shutdown(shutdown); errors.Is(err, context.DeadlineExceeded) {
			err = httpServer.Close()
		}
	}
	stopBackground()
	<-saved
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}
