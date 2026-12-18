// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package server holds the shared wiring for petasos' HTTP servers, and the
// module for its administrative servers: health, metrics and pprof.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/felixge/httpsnoop"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rdkcentral/arrange"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/rdkcentral/arrange/arrangehttp"
	"github.com/rdkcentral/touchstone"
	"github.com/spf13/viper"

	"github.com/rdkcentral/petasos/internal/viperfx"
)

const primaryServerName = "server_primary"

// ErrNoPrimaryAddress reports that the required primary server is disabled.
var ErrNoPrimaryAddress = errors.New("No primary address configured")

// serialShutdowner lets several goroutines ask the application to shut down
// at once.
//
// arrangehttp has every server report its exit through the application's
// fx.Shutdowner, with an exit code.  When the application stops, all of the
// servers do that together, and fx records the exit code without
// synchronization.
type serialShutdowner struct {
	lock     sync.Mutex
	delegate fx.Shutdowner
}

func (s *serialShutdowner) Shutdown(opts ...fx.ShutdownOption) error {
	s.lock.Lock()
	defer s.lock.Unlock()

	return s.delegate.Shutdown(opts...)
}

func serializeShutdown(sh fx.Shutdowner) fx.Shutdowner {
	return &serialShutdowner{delegate: sh}
}

// Shutdown makes concurrent shutdown requests from servers safe.  Any
// application that runs servers built with Provide includes it once at the
// application scope, outside any fx.Module.
var Shutdown = fx.Decorate(serializeShutdown)

// Provide wires one HTTP server into the application.  It unmarshals the
// server's configuration from key, and binds the server to the application
// lifecycle so that it starts and stops with it.  The handler is built by
// newHandler, a constructor whose dependencies fx supplies.  name is the
// prefix of the components arrangehttp builds the server from.
func Provide(name, key string, newHandler any) fx.Option {
	bindServer := func(
		lifecycle fx.Lifecycle,
		shutdowner fx.Shutdowner,
		config arrangehttp.ServerConfig,
		handler http.Handler,
		logger *zap.Logger,
		factory *touchstone.Factory,
		options []arrangehttp.Option[http.Server],
		listenerMiddleware []arrangehttp.ListenerMiddleware,
	) {
		var server *http.Server
		lifecycle.Append(fx.Hook{
			OnStart: func(ctx context.Context) error {
				config = applyServerTimeoutDefaults(key, config)
				if config.Address == "" {
					if key == "servers.primary" {
						return ErrNoPrimaryAddress
					}
					return nil
				}

				var err error
				server, err = arrangehttp.NewServer(config, handler, options...)
				if err != nil {
					return fmt.Errorf("unable to create the %s server: %w", name, err)
				}
				if name == primaryServerName {
					if err := setConnectionMetrics(factory, server); err != nil {
						return fmt.Errorf("unable to configure %s connection metrics: %w", name, err)
					}
				}

				listener, err := config.Listen(ctx, server)
				if err != nil {
					return fmt.Errorf("unable to listen for the %s server: %w", name, err)
				}
				listener = arrangehttp.ApplyMiddleware(listener, listenerMiddleware...)

				go func() {
					err := arrange.ShutdownWhenDone(shutdowner, func(err error) int {
						if errors.Is(err, http.ErrServerClosed) {
							return 0
						}
						logger.Error("server stopped unexpectedly", zap.String("server", name), zap.Error(err))
						return arrangehttp.ServerAbnormalExitCode
					}, func() error {
						return server.Serve(listener)
					})
					if err != nil {
						logger.Error("unable to stop application after server exit", zap.String("server", name), zap.Error(err))
					}
				}()
				return nil
			},
			OnStop: func(ctx context.Context) error {
				if server == nil {
					return nil
				}
				if err := server.Shutdown(ctx); err != nil {
					return fmt.Errorf("unable to stop the %s server: %w", name, err)
				}
				return nil
			},
		})
	}

	return fx.Options(
		fx.Provide(
			fx.Annotated{Name: name + ".handler", Target: newHandler},
			fx.Annotate(
				viperfx.Unmarshal(key, serverConfigDefaults(key)),
				fx.ResultTags(fmt.Sprintf(`name:"%s.config"`, name)),
			),
		),
		fx.Invoke(fx.Annotate(
			bindServer,
			fx.ParamTags(
				"",
				"",
				fmt.Sprintf(`name:"%s.config"`, name),
				fmt.Sprintf(`name:"%s.handler"`, name),
				"",
				"",
				fmt.Sprintf(`group:"%s.options"`, name),
				fmt.Sprintf(`group:"%s.listener.middleware"`, name),
			),
		)),
	)
}

func serverConfigDefaults(key string) arrangehttp.ServerConfig {
	config := arrangehttp.ServerConfig{
		WriteTimeout: 30 * time.Minute,
		IdleTimeout:  15 * time.Second,
	}
	switch key {
	case "servers.primary":
		config.Address = ":8080"
		config.ReadTimeout = 5 * time.Second
	case "servers.health":
		config.Address = ":8081"
	case "servers.metrics":
		config.Address = ":8082"
	case "servers.pprof":
		config.Address = ":6060"
		config.ReadTimeout = 5 * time.Second
	}
	return config
}

// SetAddressDefaults registers the legacy listener addresses as Viper defaults.
func SetAddressDefaults(v *viper.Viper) {
	for _, key := range []string{
		"servers.primary",
		"servers.health",
		"servers.metrics",
		"servers.pprof",
	} {
		v.SetDefault(key+".address", serverConfigDefaults(key).Address)
	}
}

func applyServerTimeoutDefaults(key string, config arrangehttp.ServerConfig) arrangehttp.ServerConfig {
	defaults := serverConfigDefaults(key)
	if config.ReadTimeout <= 0 {
		config.ReadTimeout = defaults.ReadTimeout
	}
	if config.WriteTimeout <= 0 {
		config.WriteTimeout = defaults.WriteTimeout
	}
	if config.IdleTimeout <= 0 {
		config.IdleTimeout = defaults.IdleTimeout
	}
	return config
}

// Instrument wraps a server's handler so that its requests are measured.
func Instrument(factory *touchstone.Factory, server string, handler http.Handler) (http.Handler, error) {
	if server != primaryServerName {
		return handler, nil
	}

	metrics, err := newLegacyRequestMetrics(factory)
	if err != nil {
		return nil, fmt.Errorf("unable to instrument the %s server: %w", server, err)
	}
	return metrics.instrument(handler), nil
}

func setConnectionMetrics(factory *touchstone.Factory, server *http.Server) error {
	active, err := factory.NewGaugeVec(prometheus.GaugeOpts{
		Name: "active_connections",
		Help: "The number of active connections associated with a listener",
	}, "server")
	if err != nil {
		return err
	}
	rejected, err := factory.NewCounterVec(prometheus.CounterOpts{
		Name: "rejected_connections",
		Help: "The total number of connections rejected due to exceeding the limit",
	}, "server")
	if err != nil {
		return err
	}

	activeConnections := active.WithLabelValues("primary")
	rejected.WithLabelValues("primary")
	previousConnState := server.ConnState
	server.ConnState = func(conn net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			activeConnections.Inc()
		case http.StateClosed, http.StateHijacked:
			activeConnections.Dec()
		}
		if previousConnState != nil {
			previousConnState(conn, state)
		}
	}
	return nil
}

type legacyRequestMetrics struct {
	requests          *prometheus.CounterVec
	inFlight          prometheus.Gauge
	duration          prometheus.ObserverVec
	requestSize       prometheus.ObserverVec
	responseSize      prometheus.ObserverVec
	timeWritingHeader prometheus.ObserverVec
}

func newLegacyRequestMetrics(factory *touchstone.Factory) (*legacyRequestMetrics, error) {
	var metrics legacyRequestMetrics
	var err error
	if metrics.requests, err = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "api_requests_total",
		Help: "A counter for requests to the handler",
	}, "code", "method"); err != nil {
		return nil, err
	}
	if metrics.inFlight, err = factory.NewGauge(prometheus.GaugeOpts{
		Name: "in_flight_requests",
		Help: "A gauge of requests currently being served by the handler.",
	}); err != nil {
		return nil, err
	}
	if metrics.duration, err = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "request_duration_seconds",
		Help:    "A histogram of latencies for requests.",
		Buckets: []float64{0.0625, 0.125, 0.25, 0.5, 1, 5, 10, 20, 40, 80, 160},
	}); err != nil {
		return nil, err
	}
	if metrics.requestSize, err = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "request_size_bytes",
		Help:    "A histogram of request sizes for requests.",
		Buckets: []float64{200, 500, 900, 1500},
	}); err != nil {
		return nil, err
	}
	if metrics.responseSize, err = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "response_size_bytes",
		Help:    "A histogram of response sizes for requests.",
		Buckets: []float64{200, 500, 900, 1500},
	}); err != nil {
		return nil, err
	}
	if metrics.timeWritingHeader, err = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "time_writing_header_seconds",
		Help:    "A histogram of latencies for writing HTTP headers.",
		Buckets: []float64{0, 1, 2, 3},
	}); err != nil {
		return nil, err
	}
	maxProcs, err := factory.NewGauge(prometheus.GaugeOpts{
		Name: "maximum_processors",
		Help: "The number of current maximum processors this processes is allowed to use.",
	})
	if err != nil {
		return nil, err
	}
	maxProcs.Set(float64(runtime.GOMAXPROCS(0)))

	return &metrics, nil
}

func (m *legacyRequestMetrics) instrument(next http.Handler) http.Handler {
	handler := promhttp.InstrumentHandlerDuration(
		m.duration,
		promhttp.InstrumentHandlerResponseSize(
			m.responseSize,
			promhttp.InstrumentHandlerRequestSize(
				m.requestSize,
				promhttp.InstrumentHandlerTimeToWriteHeader(m.timeWritingHeader, next),
			),
		),
	)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.inFlight.Inc()
		defer m.inFlight.Dec()

		captured := httpsnoop.CaptureMetrics(handler, w, r)
		m.requests.WithLabelValues(strconv.Itoa(captured.Code), strings.ToLower(r.Method)).Inc()
	})
}
