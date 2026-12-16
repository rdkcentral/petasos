// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"net/http"

	"go.uber.org/fx"

	"github.com/rdkcentral/arrange/arrangepprof"
	"github.com/rdkcentral/httpaux"
	"github.com/rdkcentral/touchstone"
	"github.com/rdkcentral/touchstone/touchhttp"
)

const (
	healthServer  = "server_health"
	metricsServer = "server_metrics"
	pprofServer   = "server_pprof"
)

// Module provides the health, metrics and pprof servers, configured under
// servers.health, servers.metrics and servers.pprof.
var Module = fx.Module("server",
	Shutdown,
	Provide(healthServer, "servers.health", newHealthHandler),
	Provide(metricsServer, "servers.metrics", newMetricsHandler),
	Provide(pprofServer, "servers.pprof", newPprofHandler),
)

func newHealthHandler(factory *touchstone.Factory) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.Handle("GET /health", httpaux.ConstantHandler{StatusCode: http.StatusOK})

	return Instrument(factory, healthServer, mux)
}

func newMetricsHandler(handler touchhttp.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", handler)

	return mux
}

func newPprofHandler() http.Handler {
	return arrangepprof.HTTP{}.New()
}
