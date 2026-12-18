// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/kit/sd"
	gokitzk "github.com/go-kit/kit/sd/zk"
	"github.com/go-zookeeper/zk"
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

func TestWatchConsulZeroIndexRetainsLastUpdateAndRecovers(t *testing.T) {
	var calls atomic.Int32
	var zeroIndex atomic.Bool
	zeroIndex.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("X-Consul-Index", "10")
			_ = json.NewEncoder(w).Encode([]api.ServiceEntry{{
				Node:    &api.Node{Address: "talaria"},
				Service: &api.AgentService{Port: 6200},
			}})
			return
		}

		if zeroIndex.Load() {
			w.Header().Set("X-Consul-Index", "0")
			_, _ = w.Write([]byte("[]"))
			return
		}

		w.Header().Set("X-Consul-Index", "11")
		_ = json.NewEncoder(w).Encode([]api.ServiceEntry{{
			Node:    &api.Node{Address: "talaria-2"},
			Service: &api.AgentService{Port: 6200},
		}})
	}))
	defer server.Close()

	client, err := api.NewClient(&api.Config{Address: server.URL})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	results := make(chan sd.Event, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchConsulService(ctx, client.Health(), consulWatchConfig{Service: "talaria"}, api.QueryOptions{},
			func(instances []string, err error) {
				results <- sd.Event{Instances: instances, Err: err}
			})
	}()

	select {
	case result := <-results:
		require.NoError(t, result.Err)
		assert.Equal(t, []string{"talaria:6200"}, result.Instances)
	case <-time.After(time.Second):
		t.Fatal("no initial update")
	}

	require.Eventually(t, func() bool { return calls.Load() >= 2 }, time.Second, time.Millisecond)
	select {
	case result := <-results:
		t.Fatalf("zero index discarded the last update: %+v", result)
	case <-time.After(50 * time.Millisecond):
	}

	zeroIndex.Store(false)
	select {
	case result := <-results:
		require.NoError(t, result.Err)
		assert.Equal(t, []string{"talaria-2:6200"}, result.Instances)
	case <-time.After(time.Second):
		t.Fatal("watch did not recover after the zero-index response")
	}

	cancel()
	<-done
}

func TestConsulStartupCancellation(t *testing.T) {
	for _, blockRequest := range []bool{false, true} {
		name := "backoff"
		if blockRequest {
			name = "request"
		}
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if blockRequest {
					select {
					case <-r.Context().Done():
						return
					case <-time.After(2 * time.Second):
					}
				}
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			}))
			defer server.Close()
			client, err := api.NewClient(&api.Config{Address: server.URL})
			require.NoError(t, err)

			lc := fxtest.NewLifecycle(t)
			startDiscovery(startDiscoveryIn{
				Lifecycle: lc,
				Logger:    zap.NewNop(),
				Config: Config{Consul: &consulConfig{
					Watches: []consulWatchConfig{{Service: "talaria", CrossDatacenter: true}},
				}},
				Health: client.Health(),
				Consul: client,
			})

			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			start := time.Now()
			err = lc.Start(ctx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Less(t, time.Since(start), time.Second)
		})
	}
}

func TestConsulDatacentersRetries(t *testing.T) {
	for _, succeed := range []bool{false, true} {
		name := "exhausted"
		if succeed {
			name = "success"
		}
		t.Run(name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/v1/catalog/datacenters", r.URL.Path)
				if attempt := attempts.Add(1); succeed && attempt == 3 {
					_, _ = w.Write([]byte(`["east","west"]`))
					return
				}
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			}))
			defer server.Close()
			client, err := api.NewClient(&api.Config{Address: server.URL})
			require.NoError(t, err)

			datacenters, err := consulDatacenters(context.Background(), zap.NewNop(), client, 2)
			if succeed {
				require.NoError(t, err)
				assert.Equal(t, []string{"east", "west"}, datacenters)
			} else {
				require.ErrorContains(t, err, "could not acquire consul datacenters")
			}
			assert.EqualValues(t, 3, attempts.Load())
		})
	}
}

func TestModuleConsul(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/catalog/datacenters" {
			_, _ = w.Write([]byte(`["east"]`))
			return
		}
		assert.Equal(t, "/v1/health/service/talaria", r.URL.Path)
		assert.Equal(t, "east", r.URL.Query().Get("dc"))
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("X-Consul-Index", "1")
		_, _ = w.Write([]byte(`[{"Node":{"Address":"localhost"},"Service":{"Port":6200}}]`))
	}))
	defer server.Close()
	var r *ring.Ring
	app := fxtest.New(t,
		fx.Supply(zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Module(Config{
			DefaultScheme: "http",
			Consul: &consulConfig{
				Client:  &api.Config{Address: server.URL},
				Watches: []consulWatchConfig{{Service: "talaria", CrossDatacenter: true}},
			},
		}),
		fx.Populate(&r),
	)
	app.RequireStart()
	defer app.RequireStop()
	// RequireStart has canceled its startup context; the watch must remain live.
	close(release)
	assert.Eventually(t, func() bool {
		instance, err := r.Get([]byte("mac:112233445566"))
		return err == nil && instance == "http://localhost:6200"
	}, time.Second, 5*time.Millisecond)
}

func TestConsulDatacenterRefresh(t *testing.T) {
	var lock sync.Mutex
	datacenters := []string{"east"}
	fail, block := false, false
	var queries atomic.Int32
	blocked := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/catalog/datacenters" {
			queries.Add(1)
			lock.Lock()
			current := slices.Clone(datacenters)
			shouldFail, shouldBlock := fail, block
			lock.Unlock()
			if shouldBlock {
				blocked <- struct{}{}
				<-r.Context().Done()
				canceled <- struct{}{}
				return
			}
			if shouldFail {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(current)
			return
		}
		if r.URL.Query().Get("index") == "1" {
			<-r.Context().Done()
			return
		}
		w.Header().Set("X-Consul-Index", "1")
		_ = json.NewEncoder(w).Encode([]api.ServiceEntry{{
			Node:    &api.Node{Address: r.URL.Query().Get("dc")},
			Service: &api.AgentService{Port: 6200},
		}})
	}))
	defer server.Close()
	var r *ring.Ring
	app := fxtest.New(t,
		fx.Supply(zap.NewNop(), touchstone.Config{}),
		touchstone.Provide(),
		Module(Config{
			DefaultScheme: "http",
			Consul: &consulConfig{
				Client:                  &api.Config{Address: server.URL},
				DatacenterRetries:       1,
				DatacenterWatchInterval: 20 * time.Millisecond,
				Watches:                 []consulWatchConfig{{Service: "talaria", CrossDatacenter: true}},
			},
		}),
		fx.Populate(&r),
	)
	app.RequireStart()
	checkCancellation := false
	defer func() {
		app.RequireStop()
		if checkCancellation {
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Error("refresh request was not canceled")
			}
		}
	}()
	assertInstances := func(want []string) {
		t.Helper()
		require.Eventually(t, func() bool {
			seen := make(map[string]bool)
			for i := range 100 {
				instance, err := r.Get([]byte(strconv.Itoa(i)))
				if err == nil {
					seen[instance] = true
				}
			}
			if len(seen) != len(want) {
				return false
			}
			for _, instance := range want {
				if !seen[instance] {
					return false
				}
			}
			return true
		}, time.Second, 5*time.Millisecond)
	}
	assertInstances([]string{"http://east:6200"})
	lock.Lock()
	datacenters = []string{"east", "west"}
	lock.Unlock()
	assertInstances([]string{"http://east:6200", "http://west:6200"})
	lock.Lock()
	datacenters = []string{"west"}
	lock.Unlock()
	assertInstances([]string{"http://west:6200"})

	before := queries.Load()
	lock.Lock()
	fail = true
	lock.Unlock()
	require.Eventually(t, func() bool { return queries.Load() >= before+3 }, time.Second, 5*time.Millisecond)
	assertInstances([]string{"http://west:6200"})
	lock.Lock()
	fail = false
	datacenters = []string{}
	lock.Unlock()
	assertInstances(nil)
	assert.False(t, r.HasInstances())
	lock.Lock()
	datacenters = []string{"east"}
	lock.Unlock()
	assertInstances([]string{"http://east:6200"})

	lock.Lock()
	block = true
	lock.Unlock()
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("refresh did not start")
	}
	checkCancellation = true
}

type zookeeperWatchClient struct {
	gokitzk.Client
	createParentNodes func(string) error
	getEntries        func(string) ([]string, <-chan zk.Event, error)
}

func (c zookeeperWatchClient) CreateParentNodes(path string) error {
	return c.createParentNodes(path)
}

func (c zookeeperWatchClient) GetEntries(path string) ([]string, <-chan zk.Event, error) {
	return c.getEntries(path)
}

func TestZookeeperWatchRetriesInitialization(t *testing.T) {
	for _, stage := range []string{"parents", "entries"} {
		t.Run(stage, func(t *testing.T) {
			transient := errors.New("temporarily unavailable")
			var attempts atomic.Int32
			client := zookeeperWatchClient{
				createParentNodes: func(path string) error {
					assert.Equal(t, "/talaria", path)
					if stage == "parents" && attempts.Add(1) == 1 {
						return transient
					}
					return nil
				},
				getEntries: func(path string) ([]string, <-chan zk.Event, error) {
					assert.Equal(t, "/talaria", path)
					if stage == "entries" && attempts.Add(1) == 1 {
						return nil, nil, transient
					}
					return []string{"http://localhost:6200"}, make(chan zk.Event), nil
				},
			}
			watches := zookeeperWatches(zap.NewNop(), client, zookeeperConfig{Watches: []string{"/talaria"}})
			require.Len(t, watches, 1)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			results := make(chan sd.Event, 2)
			go func() {
				defer close(done)
				watches[0].run(ctx, func(instances []string, err error) {
					results <- sd.Event{Instances: instances, Err: err}
				})
			}()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("watch did not stop")
				}
			}()

			for i := 0; i < 2; i++ {
				select {
				case event := <-results:
					if i == 0 {
						require.ErrorIs(t, event.Err, transient)
					} else {
						require.NoError(t, event.Err)
						assert.Equal(t, []string{"http://localhost:6200"}, event.Instances)
					}
				case <-time.After(time.Second):
					t.Fatal("watch did not recover")
				}
			}
			assert.EqualValues(t, 2, attempts.Load())
		})
	}
}

func TestZookeeperWatchCancelsInitializationBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var attempts int
	transient := errors.New("temporarily unavailable")
	client := zookeeperWatchClient{
		createParentNodes: func(string) error {
			attempts++
			return transient
		},
	}
	watches := zookeeperWatches(zap.NewNop(), client, zookeeperConfig{Watches: []string{"/talaria"}})
	var canceledAt time.Time
	watches[0].run(ctx, func(_ []string, err error) {
		require.ErrorIs(t, err, transient)
		if attempts == 7 {
			canceledAt = time.Now()
			cancel()
		}
	})
	require.Equal(t, 7, attempts)
	assert.Less(t, time.Since(canceledAt), 250*time.Millisecond)

	watches[0].run(ctx, func([]string, error) {
		t.Error("canceled watch reported an error")
	})
	assert.Equal(t, 7, attempts)
}
