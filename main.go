package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	sdk "github.com/thingspanel/device-connector-sdk-go"
)

func main() {
	info := sdk.FromEnv()
	if info.InstanceID == "" || info.ServiceIdentifier == "" {
		slog.Error("connector instance and service identifier are required")
		os.Exit(1)
	}
	if err := checkStateDir(); err != nil {
		slog.Error("persistent writable FRIGATE_STATE_DIR is required")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	h := newHandler(info)
	server := sdk.NewServer(info, h)
	var jobs sync.WaitGroup
	jobs.Add(2)
	go func() { defer jobs.Done(); h.runTelemetry(ctx) }()
	go func() { defer jobs.Done(); startReconciliation(ctx, server.Platform(), h) }()
	err := server.Run(ctx)
	stop()
	jobs.Wait()
	if err != nil {
		slog.Error("Frigate connector stopped")
		os.Exit(1)
	}
}
