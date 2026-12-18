// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/rdkcentral/arrange/arrangehttp"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/rdkcentral/petasos/internal/viperfx"
)

func TestPrintVersion(t *testing.T) {
	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	setupFlagSet(fs)

	var out bytes.Buffer
	assert.False(t, printVersion(fs, &out))
	require.NoError(t, fs.Parse([]string{"-v"}))
	assert.True(t, printVersion(fs, &out))
	assert.Contains(t, out.String(), applicationName)
}

func TestSetupEnvironmentKeyMapping(t *testing.T) {
	config := filepath.Join(t.TempDir(), "petasos.yaml")
	require.NoError(t, os.WriteFile(config, []byte(`
logging:
  level: info
  outputPaths: [stdout]
  errorOutputPaths: [stderr]
servers:
  primary:
    address: ":6400"
  health:
    address: ":6401"
`), 0600))
	t.Setenv("PETASOS_LOGGING_LEVEL", "debug")
	t.Setenv("PETASOS_SERVERS_PRIMARY_ADDRESS", "127.0.0.1:7400")
	fs, err := parseFlags([]string{"--file", config})
	require.NoError(t, err)

	v, logger, err := setup(fs)
	require.NoError(t, err)
	assert.Equal(t, "debug", v.GetString("logging.level"))
	assert.Equal(t, "127.0.0.1:7400", v.GetString("servers.primary.address"))
	assert.Equal(t, ":6401", v.GetString("servers.health.address"))
	primary, err := viperfx.Unmarshal("servers.primary", arrangehttp.ServerConfig{})(v)
	require.NoError(t, err)
	assert.Equal(t, "127.0.0.1:7400", primary.Address)
	assert.False(t, logger.Core().Enabled(zap.DebugLevel))
}

func TestSetupEnvironmentCanOverrideLegacyAddressDefault(t *testing.T) {
	config := filepath.Join(t.TempDir(), "petasos.yaml")
	require.NoError(t, os.WriteFile(config, []byte(`
logging:
  level: info
  outputPaths: [stdout]
  errorOutputPaths: [stderr]
servers:
  primary: {}
`), 0600))
	t.Setenv("PETASOS_SERVERS_PRIMARY_ADDRESS", "127.0.0.1:7400")
	fs, err := parseFlags([]string{"--file", config})
	require.NoError(t, err)

	v, _, err := setup(fs)
	require.NoError(t, err)
	primary, err := viperfx.Unmarshal("servers.primary", arrangehttp.ServerConfig{})(v)
	require.NoError(t, err)
	assert.Equal(t, "127.0.0.1:7400", primary.Address)
}
