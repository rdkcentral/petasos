// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package tracing provides petasos' OpenTelemetry tracing.
package tracing

import (
	"fmt"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/rdkcentral/candlelight"

	"github.com/rdkcentral/petasos/internal/viperfx"
)

// Module provides candlelight.Tracing, configured under tracing.  The
// application name labels the traces.
func Module(applicationName string) fx.Option {
	return fx.Module("tracing",
		fx.Provide(
			viperfx.Unmarshal("tracing", candlelight.Config{}),
			func(in in) (candlelight.Tracing, error) {
				config := in.Config
				config.ApplicationName = applicationName
				tracing, err := candlelight.New(config)
				if err != nil {
					return candlelight.Tracing{}, fmt.Errorf("unable to build tracing component: %w", err)
				}

				in.Logger.Info("tracing status", zap.Bool("enabled", !tracing.IsNoop()))
				return tracing, nil
			},
		),
	)
}

type in struct {
	fx.In

	Config candlelight.Config
	Logger *zap.Logger
}
