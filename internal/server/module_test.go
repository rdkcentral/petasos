// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rdkcentral/arrange/arrangehttp"
	"github.com/rdkcentral/touchstone"
	"github.com/rdkcentral/touchstone/touchhttp"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"go.uber.org/zap"

	"github.com/rdkcentral/petasos/internal/ring"
)

func TestModuleSharesShutdowner(t *testing.T) {
	var root, sibling fx.Shutdowner
	app := fx.New(
		fx.NopLogger,
		fx.Supply(zap.NewNop(), viper.New(), touchstone.Config{}, touchhttp.Config{}, ring.New(0, "")),
		touchstone.Provide(),
		touchhttp.Provide(),
		Module,
		fx.Populate(&root),
		fx.Module("redirect",
			fx.Invoke(func(sh fx.Shutdowner) {
				sibling = sh
			}),
		),
	)
	require.NoError(t, app.Err())
	require.IsType(t, &serialShutdowner{}, root)
	require.Same(t, root, sibling)
}

func TestHealthTracksUsableInstances(t *testing.T) {
	instances := ring.New(0, "")
	var handler http.Handler
	app := fx.New(
		fx.NopLogger,
		fx.Supply(touchstone.Config{}, instances),
		touchstone.Provide(),
		fx.Provide(newHealthHandler),
		fx.Populate(&handler),
	)
	require.NoError(t, app.Err())

	tests := []struct {
		name      string
		key       string
		instances []string
		err       error
		status    int
	}{
		{name: "before discovery", status: http.StatusServiceUnavailable},
		{name: "discovery failure", key: "a", err: errors.New("unavailable"), status: http.StatusServiceUnavailable},
		{name: "empty discovery", key: "a", status: http.StatusServiceUnavailable},
		{name: "invalid instances", key: "a", instances: []string{""}, status: http.StatusServiceUnavailable},
		{name: "recovery", key: "a", instances: []string{"talaria:6200"}, status: http.StatusOK},
		{name: "another source fails", key: "b", err: errors.New("unavailable"), status: http.StatusOK},
		{name: "last usable source fails", key: "a", err: errors.New("unavailable"), status: http.StatusServiceUnavailable},
		{name: "another source recovers", key: "b", instances: []string{"talaria:6200"}, status: http.StatusOK},
		{name: "last source becomes empty", key: "b", status: http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.key != "" {
				instances.Update(tt.key, tt.instances, tt.err)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/health", nil))
			require.Equal(t, tt.status, response.Code)
			if tt.status == http.StatusServiceUnavailable {
				require.Contains(t, response.Body.String(), "no service discovery instances available")
			} else {
				require.Empty(t, response.Body.String())
			}
		})
	}
}

func TestLegacyHTTPMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	factory := touchstone.NewFactory(touchstone.Config{
		DefaultNamespace: "xmidt",
		DefaultSubsystem: "petasos",
	}, zap.NewNop(), registry)
	handler, err := Instrument(factory, primaryServerName, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	}))
	require.NoError(t, err)

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, http.StatusCreated, response.Code)

	families, err := registry.Gather()
	require.NoError(t, err)
	got := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		got[family.GetName()] = family
	}
	for _, name := range []string{
		"xmidt_petasos_api_requests_total",
		"xmidt_petasos_in_flight_requests",
		"xmidt_petasos_request_duration_seconds",
		"xmidt_petasos_request_size_bytes",
		"xmidt_petasos_response_size_bytes",
		"xmidt_petasos_time_writing_header_seconds",
		"xmidt_petasos_maximum_processors",
	} {
		require.Contains(t, got, name)
	}

	request := got["xmidt_petasos_api_requests_total"].Metric[0]
	labels := make(map[string]string, len(request.Label))
	for _, label := range request.Label {
		labels[label.GetName()] = label.GetValue()
	}
	require.Equal(t, map[string]string{"code": "201", "method": "get"}, labels)
	duration := got["xmidt_petasos_request_duration_seconds"].Metric[0].Histogram
	require.Equal(t, uint64(1), duration.GetSampleCount())
	require.Greater(t, duration.GetSampleSum(), 0.01)
	require.Less(t, duration.GetSampleSum(), 2.0)
	require.Equal(t, uint64(1), got["xmidt_petasos_request_size_bytes"].Metric[0].Histogram.GetSampleCount())
	require.Equal(t, 2.0, got["xmidt_petasos_response_size_bytes"].Metric[0].Histogram.GetSampleSum())
	require.Equal(t, uint64(1), got["xmidt_petasos_time_writing_header_seconds"].Metric[0].Histogram.GetSampleCount())
	require.Equal(t, float64(0), got["xmidt_petasos_in_flight_requests"].Metric[0].Gauge.GetValue())
	require.Equal(t, float64(runtime.GOMAXPROCS(0)), got["xmidt_petasos_maximum_processors"].Metric[0].Gauge.GetValue())
}

func TestLegacyConnectionMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	factory := touchstone.NewFactory(touchstone.Config{}, zap.NewNop(), registry)
	server := &http.Server{}
	require.NoError(t, setConnectionMetrics(factory, server))
	families, err := registry.Gather()
	require.NoError(t, err)
	foundRejected := false
	for _, family := range families {
		if family.GetName() == "rejected_connections" {
			foundRejected = true
			require.Equal(t, "primary", family.Metric[0].Label[0].GetValue())
			require.Equal(t, float64(0), family.Metric[0].Counter.GetValue())
		}
	}
	require.True(t, foundRejected)

	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	server.ConnState(left, http.StateNew)
	families, err = registry.Gather()
	require.NoError(t, err)
	values := make(map[string]float64)
	for _, family := range families {
		if len(family.Metric) > 0 && family.Metric[0].Gauge != nil {
			values[family.GetName()] = family.Metric[0].Gauge.GetValue()
			if family.GetName() == "active_connections" {
				require.Equal(t, "primary", family.Metric[0].Label[0].GetValue())
			}
		}
	}
	require.Equal(t, float64(1), values["active_connections"])

	server.ConnState(left, http.StateClosed)
	families, err = registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if len(family.Metric) > 0 && family.Metric[0].Gauge != nil {
			values[family.GetName()] = family.Metric[0].Gauge.GetValue()
		}
	}
	require.Equal(t, float64(0), values["active_connections"])
}

func TestServerConfigLegacyDefaults(t *testing.T) {
	tests := []struct {
		key          string
		address      string
		readTimeout  time.Duration
		writeTimeout time.Duration
		idleTimeout  time.Duration
	}{
		{key: "servers.primary", address: ":8080", readTimeout: 5 * time.Second, writeTimeout: 30 * time.Minute, idleTimeout: 15 * time.Second},
		{key: "servers.health", address: ":8081", writeTimeout: 30 * time.Minute, idleTimeout: 15 * time.Second},
		{key: "servers.metrics", address: ":8082", writeTimeout: 30 * time.Minute, idleTimeout: 15 * time.Second},
		{key: "servers.pprof", address: ":6060", readTimeout: 5 * time.Second, writeTimeout: 30 * time.Minute, idleTimeout: 15 * time.Second},
	}
	for _, test := range tests {
		config := serverConfigDefaults(test.key)
		require.Equal(t, test.address, config.Address)
		require.Equal(t, test.readTimeout, config.ReadTimeout)
		require.Equal(t, test.writeTimeout, config.WriteTimeout)
		require.Equal(t, test.idleTimeout, config.IdleTimeout)
	}
}

func TestApplyServerTimeoutDefaults(t *testing.T) {
	config := applyServerTimeoutDefaults("servers.primary", arrangehttp.ServerConfig{
		ReadTimeout:  0,
		WriteTimeout: -time.Second,
		IdleTimeout:  0,
	})
	require.Equal(t, 5*time.Second, config.ReadTimeout)
	require.Equal(t, 30*time.Minute, config.WriteTimeout)
	require.Equal(t, 15*time.Second, config.IdleTimeout)

	config = applyServerTimeoutDefaults("servers.primary", arrangehttp.ServerConfig{
		ReadTimeout:  time.Second,
		WriteTimeout: time.Minute,
		IdleTimeout:  time.Second,
	})
	require.Equal(t, time.Second, config.ReadTimeout)
	require.Equal(t, time.Minute, config.WriteTimeout)
	require.Equal(t, time.Second, config.IdleTimeout)
}

func TestProvideDisablesEmptyAdministrativeServer(t *testing.T) {
	v := viper.New()
	v.Set("servers.health.address", "")
	app := fxtest.New(t,
		fx.Supply(v, zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Provide("server_health", "servers.health", func() http.Handler {
			return http.NotFoundHandler()
		}),
	)
	app.RequireStart()
	app.RequireStop()
}

func TestProvideStartsAndStopsConfiguredServer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())

	v := viper.New()
	v.Set("servers.health.address", address)
	app := fxtest.New(t,
		fx.Supply(v, zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Provide("server_health", "servers.health", func() http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
		}),
	)
	app.RequireStart()

	response, err := http.Get("http://" + address)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusNoContent, response.StatusCode)
	app.RequireStop()
}

func TestProvideRequiresPrimaryAddress(t *testing.T) {
	v := viper.New()
	v.Set("servers.primary.address", "")
	app := fx.New(
		fx.NopLogger,
		fx.Supply(v, zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Provide(primaryServerName, "servers.primary", func() http.Handler {
			return http.NotFoundHandler()
		}),
	)
	require.NoError(t, app.Err())
	require.ErrorIs(t, app.Start(context.Background()), ErrNoPrimaryAddress)
}
