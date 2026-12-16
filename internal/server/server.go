// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package server holds the shared wiring for petasos' HTTP servers, and the
// module for its administrative servers: health, metrics and pprof.
package server

import (
	"fmt"
	"net/http"
	"sync"

	"go.uber.org/fx"

	"github.com/rdkcentral/arrange/arrangehttp"
	"github.com/rdkcentral/touchstone"
	"github.com/rdkcentral/touchstone/touchhttp"

	"github.com/rdkcentral/petasos/internal/viperfx"
)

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
// application that runs servers built with Provide includes it once.
var Shutdown = fx.Decorate(serializeShutdown)

// Provide wires one HTTP server into the application.  It unmarshals the
// server's configuration from key, and binds the server to the application
// lifecycle so that it starts and stops with it.  The handler is built by
// newHandler, a constructor whose dependencies fx supplies.  name is the
// prefix of the components arrangehttp builds the server from.
func Provide(name, key string, newHandler any) fx.Option {
	return fx.Options(
		fx.Provide(
			fx.Annotated{Name: name + ".handler", Target: newHandler},
			fx.Annotate(
				viperfx.Unmarshal(key, arrangehttp.ServerConfig{}),
				fx.ResultTags(fmt.Sprintf(`name:"%s.config"`, name)),
			),
		),
		arrangehttp.ProvideServer(name),
	)
}

// Instrument wraps a server's handler so that its requests are measured.
func Instrument(factory *touchstone.Factory, server string, handler http.Handler) (http.Handler, error) {
	var bundle touchhttp.ServerBundle
	instrumenter, err := bundle.NewInstrumenter(touchhttp.ServerLabel, server)(factory)
	if err != nil {
		return nil, fmt.Errorf("unable to instrument the %s server: %w", server, err)
	}

	return instrumenter.Then(handler), nil
}
