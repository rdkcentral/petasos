// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package ring consistently hashes keys over the instances found by service
// discovery.
package ring

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/billhathaway/consistentHash"
)

const (
	defaultVnodeCount     = 211
	defaultInstanceScheme = "https"
)

var (
	// ErrNoInstances is returned when the ring has no instances.
	ErrNoInstances = errors.New("there are no instances available")

	instancePattern = regexp.MustCompile(`^((?P<scheme>.+)://)?(?P<address>[^:]+)(:(?P<port>\d+))?$`)
)

// FormatInstance builds an instance URL, leaving out a port that is the
// default for the scheme.
func FormatInstance(scheme, address string, port int) string {
	if scheme == "" {
		scheme = defaultInstanceScheme
	}

	if port > 0 {
		includePort := true
		switch strings.ToLower(scheme) {
		case "http":
			includePort = port != 80
		case "https":
			includePort = port != 443
		}

		if includePort {
			return fmt.Sprintf("%s://%s:%d", scheme, address, port)
		}
	}

	return fmt.Sprintf("%s://%s", scheme, address)
}

// NormalizeInstance turns a raw service discovery instance into a URL,
// applying defaultScheme when the instance has none.
func NormalizeInstance(defaultScheme, instance string) (string, error) {
	instance = strings.TrimSpace(instance)
	if instance == "" {
		return "", errors.New("blank instances are not allowed")
	}

	submatches := instancePattern.FindStringSubmatch(instance)
	if submatches == nil {
		return "", fmt.Errorf("invalid instance: %s", instance)
	}

	scheme, address := submatches[2], submatches[3]
	if scheme == "" {
		scheme = defaultScheme
	}

	var port int
	if portValue := submatches[5]; portValue != "" {
		var err error
		if port, err = strconv.Atoi(portValue); err != nil {
			return "", err
		}
	}

	return FormatInstance(scheme, address, port), nil
}

// instanceHost is the part of an instance URL that is hashed: the host, with
// no port.  Instances that differ only by port are therefore one node.
func instanceHost(instance string) (string, error) {
	u, err := url.Parse(instance)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("expected a scheme and host: `%s`", instance)
	}

	return u.Hostname(), nil
}

// Ring consistently hashes a key to one of the instances reported by service
// discovery.  Each source of instances, such as a consul watch, reports under
// its own key, and the ring hashes over everything the healthy sources report.
type Ring struct {
	vnodeCount    int
	defaultScheme string

	lock    sync.Mutex
	sources map[string]ringSource
	current atomic.Pointer[ringState]
}

type ringSource struct {
	instances []string
	err       error
}

type ringState struct {
	hasher *consistentHash.ConsistentHash
	hosts  map[string]string
	err    error
}

// New creates an empty Ring.  A vnodeCount below 1 and a blank defaultScheme
// select the defaults.
func New(vnodeCount int, defaultScheme string) *Ring {
	if vnodeCount < 1 {
		vnodeCount = defaultVnodeCount
	}
	if defaultScheme == "" {
		defaultScheme = defaultInstanceScheme
	}

	return &Ring{
		vnodeCount:    vnodeCount,
		defaultScheme: defaultScheme,
		sources:       make(map[string]ringSource),
	}
}

// Update records what a source currently reports and rebuilds the ring.  A
// source in error contributes nothing, and the ring reports the error only
// when every source is in error.
func (r *Ring) Update(key string, instances []string, err error) {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.sources[key] = ringSource{instances: instances, err: err}
	r.current.Store(r.build())
}

// Remove stops including a discovery source in the ring.
func (r *Ring) Remove(key string) {
	r.lock.Lock()
	defer r.lock.Unlock()

	delete(r.sources, key)
	r.current.Store(r.build())
}

func (r *Ring) build() *ringState {
	state := &ringState{hasher: consistentHash.New(), hosts: make(map[string]string)}
	_ = state.hasher.SetVnodeCount(r.vnodeCount)

	var errs []error
	healthy := 0
	for _, key := range slices.Sorted(maps.Keys(r.sources)) {
		source := r.sources[key]
		if source.err != nil {
			errs = append(errs, source.err)
			continue
		}

		healthy++
		for _, raw := range source.instances {
			instance, err := NormalizeInstance(r.defaultScheme, raw)
			if err != nil {
				continue
			}
			host, err := instanceHost(instance)
			if err != nil {
				continue
			}
			if _, ok := state.hosts[host]; !ok {
				state.hasher.Add(host)
			}
			state.hosts[host] = instance
		}
	}

	if healthy == 0 && len(errs) > 0 {
		state.err = errors.Join(errs...)
	}

	return state
}

// HasInstances reports whether any healthy discovery source contributes a
// usable instance to the current ring.
func (r *Ring) HasInstances() bool {
	state := r.current.Load()
	return state != nil && state.err == nil && len(state.hosts) > 0
}

// Get returns the instance that key hashes to.
func (r *Ring) Get(key []byte) (string, error) {
	state := r.current.Load()
	switch {
	case state == nil || len(state.hosts) == 0 && state.err == nil:
		return "", ErrNoInstances
	case state.err != nil:
		return "", state.err
	}

	host, err := state.hasher.Get(key)
	if err != nil {
		return "", err
	}

	return state.hosts[host], nil
}
