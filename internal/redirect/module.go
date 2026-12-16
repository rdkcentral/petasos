// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package redirect

import (
	"net/http"

	"github.com/justinas/alice"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/rdkcentral/candlelight"
	"github.com/rdkcentral/touchstone"

	"github.com/rdkcentral/petasos/internal/ring"
	"github.com/rdkcentral/petasos/internal/server"
)

const primaryServer = "server_primary"

// Module provides the primary server, configured under servers.primary.  It
// needs a *ring.Ring and candlelight.Tracing from the application.
var Module = fx.Module("redirect",
	server.Provide(primaryServer, "servers.primary", newHandler),
)

type handlerIn struct {
	fx.In

	Logger  *zap.Logger
	Tracing candlelight.Tracing
	Factory *touchstone.Factory
	Ring    *ring.Ring
}

func newHandler(in handlerIn) (http.Handler, error) {
	decorated := alice.New(
		setLogger(in.Logger, header(DeviceNameHeader, "device_id")),
		candlelight.EchoFirstTraceNodeInfo(in.Tracing, false),
	).Then(Handler{Instances: in.Ring, Code: http.StatusTemporaryRedirect})

	traced := otelhttp.NewHandler(decorated, "mainSpan",
		otelhttp.WithPropagators(in.Tracing.Propagator()),
		otelhttp.WithTracerProvider(in.Tracing.TracerProvider()),
	)

	return server.Instrument(in.Factory, primaryServer, traced)
}
