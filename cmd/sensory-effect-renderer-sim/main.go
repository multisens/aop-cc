// Command sensory-effect-renderer-sim is a simulated local renderer of
// sensory effects (ABNT NBR 25608, A.4.8.1), with no physical device: it
// registers itself with aop-sensory-effect-manager on the broker and answers
// its commands.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/multisens/aop-cc/internal/broker"
	"github.com/multisens/aop-cc/internal/config"
	"github.com/multisens/aop-cc/internal/renderersim"
	"github.com/multisens/aop-cc/internal/topics"
)

const shutdownTimeout = 2 * time.Second

func main() {
	settings, err := config.LoadRenderer()
	if err != nil {
		slog.Error("invalid environment", "error", err)
		os.Exit(1)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: settings.LogLevel})))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// The connection outlives the signal, to clear the registration.
	connection, closeConnection := context.WithCancel(context.Background())
	defer closeConnection()

	client := broker.New(settings.MQTTURL, "sensory-effect-renderer-"+settings.DriverID)
	client.ClearOnDisconnect(topics.LocalEffectRegistration(settings.DriverID))
	renderer := renderersim.New(client, settings.DriverID, settings.Types)
	for _, filter := range renderer.Filters() {
		client.Subscribe(broker.Subscription{Filter: filter, Receive: renderer.Receive})
	}
	if err := client.Connect(connection); err != nil {
		slog.Error("MQTT client not started", "error", err)
		os.Exit(1)
	}
	if err := client.AwaitConnection(ctx); err != nil {
		slog.Info("stopped before connecting to the MQTT broker")
		return
	}
	if err := renderer.Register(ctx); err != nil {
		slog.Error("registration not published", "error", err)
		os.Exit(1)
	}
	slog.Info("simulated renderer registered", "driverId", settings.DriverID)
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := renderer.Unregister(shutdownCtx); err != nil {
		slog.Error("registration not cleared", "error", err)
	}
	if err := client.Disconnect(shutdownCtx); err != nil {
		slog.Error("MQTT disconnection failed", "error", err)
	}
	slog.Info("simulated renderer stopped")
}
