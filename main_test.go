// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
