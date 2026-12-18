// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
	"go.uber.org/zap"

	"github.com/rdkcentral/touchstone"
	"github.com/rdkcentral/touchstone/touchhttp"

	"github.com/rdkcentral/petasos/internal/discovery"
	"github.com/rdkcentral/petasos/internal/redirect"
	"github.com/rdkcentral/petasos/internal/server"
	"github.com/rdkcentral/petasos/internal/tracing"
	"github.com/rdkcentral/petasos/internal/viperfx"
)

const applicationName = "petasos"

var (
	GitCommit = "undefined"
	Version   = "undefined"
	BuildTime = "undefined"
)

// printVersion writes the version to w and reports true when the flags ask
// for it.  It runs before the configuration is read, so the version can be
// printed without one.
func printVersion(fs *pflag.FlagSet, w io.Writer) bool {
	if pVersion, _ := fs.GetBool("version"); pVersion {
		printVersionInfo(w)
		return true
	}

	return false
}

func printVersionInfo(writer io.Writer) {
	fmt.Fprintf(writer, "%s:\n", applicationName)
	fmt.Fprintf(writer, "  version: \t%s\n", Version)
	fmt.Fprintf(writer, "  go version: \t%s\n", runtime.Version())
	fmt.Fprintf(writer, "  built time: \t%s\n", BuildTime)
	fmt.Fprintf(writer, "  git commit: \t%s\n", GitCommit)
	fmt.Fprintf(writer, "  os/arch: \t%s/%s\n", runtime.GOOS, runtime.GOARCH)
}

// newApp composes the petasos application from its feature modules.
func newApp(v *viper.Viper, l *zap.Logger) fx.Option {
	config, err := viperfx.Unmarshal(discovery.ConfigKey, discovery.Config{})(v)
	if err != nil {
		return fx.Error(err)
	}

	return fx.Options(
		fx.WithLogger(func() fxevent.Logger {
			return &fxevent.ZapLogger{Logger: l}
		}),
		fx.Supply(l, v),
		touchstone.Provide(),
		touchhttp.Provide(),
		fx.Provide(
			viperfx.Unmarshal("prometheus", touchstone.Config{}),
			viperfx.Unmarshal("prometheus.handler", touchhttp.Config{}),
		),
		tracing.Module(applicationName),
		discovery.Module(config),
		redirect.Module,
		server.Module,
	)
}

// petasos is the driver function for Petasos.  It performs everything main()
// would do, except for obtaining the command-line arguments (which are passed
// to it).
func petasos(arguments []string) int {
	fs, err := parseFlags(arguments)
	if errors.Is(err, pflag.ErrHelp) {
		// pflag has printed the usage, which is what was asked for
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	if printVersion(fs, os.Stdout) {
		return 0
	}

	v, l, err := setup(fs)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	app := fx.New(newApp(v, l))
	if err := app.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	app.Run()
	return 0
}

func main() {
	os.Exit(petasos(os.Args))
}
