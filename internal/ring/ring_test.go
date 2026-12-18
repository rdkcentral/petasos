// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package ring

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeInstance(t *testing.T) {
	tests := map[string]string{
		"talaria:6200":        "https://talaria:6200",
		"http://talaria:6200": "http://talaria:6200",
		"http://talaria":      "http://talaria",
	}
	for in, want := range tests {
		got, err := NormalizeInstance("https", in)
		require.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
}

func TestRing(t *testing.T) {
	r := New(0, "http")

	_, err := r.Get([]byte("mac:112233445566"))
	require.ErrorIs(t, err, ErrNoInstances)

	r.Update("a", []string{"a:1", "b:1", "c:1"}, nil)
	first := map[string]string{}
	for i := range 200 {
		k := fmt.Sprintf("mac:%012d", i)
		inst, err := r.Get([]byte(k))
		require.NoError(t, err)
		first[k] = inst
	}

	for k, want := range first {
		got, _ := r.Get([]byte(k))
		assert.Equal(t, want, got)
	}

	// removing one instance only moves its own keys
	r.Update("a", []string{"a:1", "b:1"}, nil)
	for k, want := range first {
		got, err := r.Get([]byte(k))
		require.NoError(t, err)
		if want != "http://c:1" {
			assert.Equal(t, want, got)
		} else {
			assert.NotEqual(t, want, got)
		}
	}

	// a source in error keeps the instances of the healthy ones
	r.Update("b", nil, errors.New("down"))
	_, err = r.Get([]byte("mac:112233445566"))
	require.NoError(t, err)

	// every source in error is an error
	r.Update("a", nil, errors.New("down"))
	_, err = r.Get([]byte("mac:112233445566"))
	assert.Error(t, err)
}

func TestRemoveSource(t *testing.T) {
	r := New(0, "http")
	r.Update("east", []string{"east:6200"}, nil)
	r.Update("west", []string{"west:6200"}, nil)
	r.Remove("east")
	instance, err := r.Get([]byte("device"))
	require.NoError(t, err)
	assert.Equal(t, "http://west:6200", instance)

	r.Update("east", nil, errors.New("unavailable"))
	r.Remove("west")
	_, err = r.Get([]byte("device"))
	require.ErrorContains(t, err, "unavailable")
	r.Remove("east")
	_, err = r.Get([]byte("device"))
	require.ErrorIs(t, err, ErrNoInstances)
}

func TestDuplicateHostnameUsesLastEndpoint(t *testing.T) {
	r := New(0, "http")
	r.Update("fixed", []string{"a:6200", "a:6201"}, nil)

	instance, err := r.Get([]byte("device"))
	require.NoError(t, err)
	assert.Equal(t, "http://a:6201", instance)
}
