// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/consul/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"go.uber.org/zap"

	"github.com/rdkcentral/touchstone"

	"github.com/rdkcentral/petasos/internal/ring"
)

func TestModuleFixed(t *testing.T) {
	var r *ring.Ring
	app := fxtest.New(t,
		fx.Supply(zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Module(Config{DefaultScheme: "http", Fixed: []string{"talaria:6200"}}),
		fx.Populate(&r),
	)
	app.RequireStart()
	defer app.RequireStop()

	assert.Eventually(t, func() bool {
		instance, err := r.Get([]byte("mac:112233445566"))
		return err == nil && instance == "http://talaria:6200"
	}, time.Second, 5*time.Millisecond)
}

func TestModuleRequiresDiscovery(t *testing.T) {
	app := fx.New(
		fx.NopLogger,
		fx.Supply(zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Module(Config{}),
	)
	assert.ErrorIs(t, app.Err(), errNoServiceDiscovery)
}

func TestZookeeperServers(t *testing.T) {
	assert.Equal(t, []string{"localhost:2181"}, zookeeperClientConfig{}.servers())
	assert.Equal(t,
		[]string{"a:1", "b:2", "c:3"},
		zookeeperClientConfig{Connection: "a:1, b:2", Servers: []string{"c:3"}}.servers(),
	)
}

func TestEnsureConsulRegistrationIDs(t *testing.T) {
	registration := api.AgentServiceRegistration{
		ID:     "keep",
		Checks: api.AgentServiceChecks{{HTTP: "http://x"}},
	}
	require.NoError(t, ensureConsulRegistrationIDs(&registration))
	assert.Equal(t, "keep", registration.ID)
	assert.NotEmpty(t, registration.Checks[0].CheckID)
}

func TestWatchConsulService(t *testing.T) {
	var (
		lock    sync.Mutex
		address = "10.0.0.1"
		index   = 1
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1/health/service/talaria") {
			http.NotFound(w, r)
			return
		}

		lock.Lock()
		defer lock.Unlock()
		w.Header().Set("X-Consul-Index", string(rune('0'+index)))
		_ = json.NewEncoder(w).Encode([]api.ServiceEntry{{
			Node:    &api.Node{Address: "ignored"},
			Service: &api.AgentService{Address: address, Port: 6200},
		}})
	}))
	defer server.Close()

	client, err := api.NewClient(&api.Config{Address: server.Listener.Addr().String()})
	require.NoError(t, err)

	var (
		results     = make(chan []string, 10)
		ctx, cancel = context.WithCancel(context.Background())
		done        = make(chan struct{})
	)
	defer cancel()

	go func() {
		defer close(done)
		watchConsulService(ctx, client.Health(), consulWatchConfig{Service: "talaria"}, api.QueryOptions{WaitTime: 50 * time.Millisecond},
			func(instances []string, err error) {
				assert.NoError(t, err)
				results <- instances
			})
	}()

	select {
	case got := <-results:
		assert.Equal(t, []string{"10.0.0.1:6200"}, got)
	case <-time.After(2 * time.Second):
		t.Fatal("no initial update")
	}

	lock.Lock()
	address, index = "10.0.0.2", 2
	lock.Unlock()

	select {
	case got := <-results:
		assert.Equal(t, []string{"10.0.0.2:6200"}, got)
	case <-time.After(2 * time.Second):
		t.Fatal("no update after the change")
	}

	cancel()
	<-done
}
