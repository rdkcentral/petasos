// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package discovery finds the instances petasos redirects to, and registers
// petasos itself, with fixed lists, zookeeper or consul.
package discovery

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/kit/sd"
	gokitzk "github.com/go-kit/kit/sd/zk"
	"github.com/hashicorp/consul/api"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/rdkcentral/praetor"
	"github.com/rdkcentral/praetor/praetorsd"
	"github.com/rdkcentral/touchstone"

	"github.com/rdkcentral/petasos/internal/ring"
)

const (
	// ConfigKey is where the discovery configuration is found.
	ConfigKey = "service"

	// service discovery metrics
	sdErrorCount          = "sd_error_count"
	sdUpdateCount         = "sd_update_count"
	sdInstanceCount       = "sd_instance_count"
	sdLastErrorTimestamp  = "sd_last_error_timestamp"
	sdLastUpdateTimestamp = "sd_last_update_timestamp"

	serviceLabel  = "service"
	eventKeyLabel = "eventKey"

	fixedWatchKey = "fixed"

	defaultDatacenterRetries       = 10
	defaultDatacenterWatchInterval = 5 * time.Minute
	maxWatchBackoff                = time.Minute

	defaultZookeeperServer  = "localhost:2181"
	defaultZookeeperName    = "test"
	defaultZookeeperPath    = "/xmidt/test"
	defaultZookeeperAddress = "localhost"
	defaultZookeeperPort    = 8080
	defaultZookeeperScheme  = "http"
	defaultZookeeperConnect = 5 * time.Second
	defaultZookeeperSession = 10 * time.Second
)

var (
	errNoServiceDiscovery = errors.New("petasos requires service discovery")
	errNoWatches          = errors.New("no service discovery watches are configured")
)

// Config is the configuration under ConfigKey.  Exactly one of
// Fixed, Zookeeper or Consul is used, in that order of precedence.
type Config struct {
	VnodeCount    int
	DefaultScheme string

	Fixed     []string
	Zookeeper *zookeeperConfig
	Consul    *consulConfig
}

type consulConfig struct {
	Client                  *api.Config
	DisableGenerateID       bool
	DatacenterRetries       int
	DatacenterWatchInterval time.Duration
	Registrations           []api.AgentServiceRegistration
	Watches                 []consulWatchConfig
}

type consulWatchConfig struct {
	Service         string
	Tags            []string
	PassingOnly     bool
	CrossDatacenter bool
	QueryOptions    api.QueryOptions
}

type zookeeperConfig struct {
	Client        zookeeperClientConfig
	Registrations []zookeeperRegistration
	Watches       []string
}

type zookeeperClientConfig struct {
	Connection     string
	Servers        []string
	ConnectTimeout time.Duration
	SessionTimeout time.Duration
}

type zookeeperRegistration struct {
	Name    string
	Path    string
	Address string
	Port    int
	Scheme  string
}

// watch is one source of instances.  Run reports what the source holds,
// each time it changes, until the context is done.
type watch struct {
	key     string
	service string
	run     func(ctx context.Context, report func(instances []string, err error))
}

type discoveryMetrics struct {
	fx.In

	Errors     *prometheus.CounterVec `name:"sd_error_count"`
	Updates    *prometheus.CounterVec `name:"sd_update_count"`
	Instances  *prometheus.GaugeVec   `name:"sd_instance_count"`
	LastError  *prometheus.GaugeVec   `name:"sd_last_error_timestamp"`
	LastUpdate *prometheus.GaugeVec   `name:"sd_last_update_timestamp"`
}

func (m discoveryMetrics) observe(w watch, instances []string, err error) {
	labels := prometheus.Labels{serviceLabel: w.service, eventKeyLabel: w.key}
	now := float64(time.Now().Unix())
	if err != nil {
		m.Errors.With(labels).Inc()
		m.LastError.With(labels).Set(now)
	} else {
		m.Updates.With(labels).Inc()
		m.LastUpdate.With(labels).Set(now)
	}
	m.Instances.With(labels).Set(float64(len(instances)))
}

func (m discoveryMetrics) remove(w watch) {
	labels := prometheus.Labels{serviceLabel: w.service, eventKeyLabel: w.key}
	m.Errors.Delete(labels)
	m.Updates.Delete(labels)
	m.Instances.Delete(labels)
	m.LastError.Delete(labels)
	m.LastUpdate.Delete(labels)
}

// provideDiscoveryMetrics registers the service discovery metrics.
func provideDiscoveryMetrics() fx.Option {
	labels := []string{serviceLabel, eventKeyLabel}
	return fx.Options(
		touchstone.CounterVec(prometheus.CounterOpts{
			Name: sdErrorCount,
			Help: "The total count of errors from the service discovery backend for a particular service",
		}, labels...),
		touchstone.CounterVec(prometheus.CounterOpts{
			Name: sdUpdateCount,
			Help: "The total count of updates from the service discovery backend for a particular service",
		}, labels...),
		touchstone.GaugeVec(prometheus.GaugeOpts{
			Name: sdInstanceCount,
			Help: "The current number of service instances of a given type",
		}, labels...),
		touchstone.GaugeVec(prometheus.GaugeOpts{
			Name: sdLastErrorTimestamp,
			Help: "The last time the service discovery backend sent an error for a given service",
		}, labels...),
		touchstone.GaugeVec(prometheus.GaugeOpts{
			Name: sdLastUpdateTimestamp,
			Help: "The last time the service discovery backend sent updated instances for a given service",
		}, labels...),
	)
}

// Module provides the *ring.Ring that petasos hashes devices over, and
// starts and stops the service discovery that keeps it current. Consul
// datacenter discovery respects the startup context during requests and retries.
// ZooKeeper watches retry initialization failures until stopped.
func Module(config Config) fx.Option {
	options := []fx.Option{
		fx.Supply(config),
		provideDiscoveryMetrics(),
		fx.Provide(func(c Config) *ring.Ring { return ring.New(c.VnodeCount, c.DefaultScheme) }),
		fx.Invoke(startDiscovery),
	}

	switch {
	case len(config.Fixed) > 0:
		// no backend to set up
	case config.Zookeeper != nil:
		options = append(options, fx.Provide(newZookeeperClient), fx.Invoke(registerZookeeper))
	case config.Consul != nil:
		consulOptions, err := consulModule(*config.Consul)
		if err != nil {
			return fx.Error(err)
		}
		options = append(options, consulOptions)
	default:
		return fx.Error(errNoServiceDiscovery)
	}

	return fx.Module("service-discovery", options...)
}

type startDiscoveryIn struct {
	fx.In

	Lifecycle fx.Lifecycle
	Logger    *zap.Logger
	Config    Config
	Ring      *ring.Ring
	Metrics   discoveryMetrics
	Zookeeper gokitzk.Client `optional:"true"`
	Health    *api.Health    `optional:"true"`
	Consul    *api.Client    `optional:"true"`
}

func startDiscovery(in startDiscoveryIn) {
	var (
		ctx, cancel = context.WithCancel(context.Background())
		wg          sync.WaitGroup
	)
	type runningWatch struct {
		watch
		cancel context.CancelFunc
		done   chan struct{}
	}
	active := make(map[string]runningWatch)
	reconcile := func(watches []watch) {
		next := make(map[string]bool, len(watches))
		for _, w := range watches {
			next[w.key] = true
			if _, exists := active[w.key]; exists {
				continue
			}
			watchCtx, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			active[w.key] = runningWatch{watch: w, cancel: stop, done: done}
			in.Ring.Update(w.key, nil, errors.New("no service discovery update received"))
			logger := in.Logger.With(zap.String("eventKey", w.key), zap.String("service", w.service))
			wg.Go(func() {
				defer close(done)
				w.run(watchCtx, func(instances []string, err error) {
					if err != nil {
						logger.Error("service discovery error", zap.Error(err))
					} else {
						logger.Info("service discovery update", zap.Strings("instances", instances))
					}
					in.Ring.Update(w.key, instances, err)
					in.Metrics.observe(w, instances, err)
				})
			})
		}
		for key, running := range active {
			if next[key] {
				continue
			}
			running.cancel()
			// Stop reports before removing the source so it cannot be reintroduced.
			<-running.done
			in.Ring.Remove(key)
			in.Metrics.remove(running.watch)
			delete(active, key)
		}
	}

	in.Lifecycle.Append(fx.Hook{
		OnStart: func(startCtx context.Context) error {
			watches, err := buildWatches(startCtx, in)
			if err != nil {
				cancel()
				return err
			}
			if len(watches) == 0 {
				cancel()
				return errNoWatches
			}

			reconcile(watches)
			if len(in.Config.Fixed) == 0 && in.Config.Zookeeper == nil && in.Config.Consul != nil &&
				slices.ContainsFunc(in.Config.Consul.Watches, func(w consulWatchConfig) bool { return w.CrossDatacenter }) {
				config := *in.Config.Consul
				wg.Go(func() {
					ticker := time.NewTicker(positiveOrDefault(config.DatacenterWatchInterval, defaultDatacenterWatchInterval))
					defer ticker.Stop()
					for {
						select {
						case <-ctx.Done():
							return
						case <-ticker.C:
							watches, err := consulWatches(ctx, in.Logger, in.Health, in.Consul, config)
							if ctx.Err() != nil {
								return
							}
							if err != nil {
								in.Logger.Error("could not refresh consul datacenters", zap.Error(err))
								continue
							}
							reconcile(watches)
						}
					}
				})
			}
			return nil
		},
		OnStop: func(context.Context) error {
			cancel()
			wg.Wait()
			return nil
		},
	})
}

func buildWatches(ctx context.Context, in startDiscoveryIn) ([]watch, error) {
	switch {
	case len(in.Config.Fixed) > 0:
		in.Logger.Info("using a fixed set of instances for service discovery", zap.Strings("instances", in.Config.Fixed))
		return []watch{fixedWatch(in.Config.Fixed)}, nil
	case in.Config.Zookeeper != nil:
		in.Logger.Info("using zookeeper for service discovery")
		return zookeeperWatches(in.Logger, in.Zookeeper, *in.Config.Zookeeper), nil
	default:
		in.Logger.Info("using consul for service discovery")
		return consulWatches(ctx, in.Logger, in.Health, in.Consul, *in.Config.Consul)
	}
}

func fixedWatch(instances []string) watch {
	return watch{
		key:     fixedWatchKey,
		service: fixedWatchKey,
		run: func(ctx context.Context, report func([]string, error)) {
			report(instances, nil)
			<-ctx.Done()
		},
	}
}

// zookeeper

func newZookeeperClient(config Config, logger *zap.Logger, lc fx.Lifecycle) (gokitzk.Client, error) {
	options := config.Zookeeper.Client
	client, err := gokitzk.NewClient(
		options.servers(),
		zapKitLogger{logger: logger},
		gokitzk.ConnectTimeout(positiveOrDefault(options.ConnectTimeout, defaultZookeeperConnect)),
		gokitzk.SessionTimeout(positiveOrDefault(options.SessionTimeout, defaultZookeeperSession)),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to zookeeper: %w", err)
	}

	lc.Append(fx.StopHook(client.Stop))
	return client, nil
}

func registerZookeeper(config Config, client gokitzk.Client, logger *zap.Logger, lc fx.Lifecycle) {
	for _, registration := range config.Zookeeper.Registrations {
		registrar := gokitzk.NewRegistrar(client, registration.service(), zapKitLogger{logger: logger})
		lc.Append(fx.Hook{
			OnStart: func(context.Context) error {
				registrar.Register()
				return nil
			},
			OnStop: func(context.Context) error {
				registrar.Deregister()
				return nil
			},
		})
	}
}

func zookeeperWatches(logger *zap.Logger, client gokitzk.Client, config zookeeperConfig) []watch {
	var watches []watch
	seen := make(map[string]bool)
	for _, path := range config.Watches {
		if seen[path] {
			logger.Warn("skipping duplicate watch", zap.String("path", path))
			continue
		}
		seen[path] = true

		watches = append(watches, watch{
			key:     path,
			service: path,
			run: func(ctx context.Context, report func([]string, error)) {
				delay := 10 * time.Millisecond
				for ctx.Err() == nil {
					instancer, err := gokitzk.NewInstancer(client, path, zapKitLogger{logger: logger})
					if err != nil {
						report(nil, err)
						select {
						case <-time.After(delay):
						case <-ctx.Done():
							return
						}
						delay = min(delay*2, maxWatchBackoff)
						continue
					}
					defer instancer.Stop()

					events := make(chan sd.Event, 10)
					instancer.Register(events)
					defer instancer.Deregister(events)

					for {
						select {
						case event := <-events:
							report(event.Instances, event.Err)
						case <-ctx.Done():
							return
						}
					}
				}
			},
		})
	}
	return watches
}

func (c zookeeperClientConfig) servers() []string {
	servers := make([]string, 0, len(c.Servers)+1)
	if c.Connection != "" {
		for server := range strings.SplitSeq(c.Connection, ",") {
			servers = append(servers, strings.TrimSpace(server))
		}
	}
	servers = append(servers, c.Servers...)
	if len(servers) == 0 {
		servers = append(servers, defaultZookeeperServer)
	}
	return servers
}

func (r zookeeperRegistration) service() gokitzk.Service {
	scheme, address, port := r.Scheme, r.Address, r.Port
	if scheme == "" {
		scheme = defaultZookeeperScheme
	}
	if address == "" {
		address = defaultZookeeperAddress
	}
	if port <= 0 {
		port = defaultZookeeperPort
	}

	service := gokitzk.Service{
		Path: r.Path,
		Name: r.Name,
		Data: []byte(ring.FormatInstance(scheme, address, port)),
	}
	if service.Path == "" {
		service.Path = defaultZookeeperPath
	}
	if service.Name == "" {
		service.Name = defaultZookeeperName
	}
	return service
}

// consul

// consulModule provides the consul client components, and registers this
// instance with consul when registrations are configured.
func consulModule(config consulConfig) (fx.Option, error) {
	if len(config.Watches) == 0 && len(config.Registrations) == 0 {
		return nil, errors.New("no consul watches or registrations configured")
	}

	clientConfig := api.DefaultConfig()
	if config.Client != nil {
		clientConfig = config.Client
	}

	options := []fx.Option{fx.Supply(*clientConfig), praetor.Provide()}
	if len(config.Registrations) > 0 {
		builder := new(praetorsd.DefinitionsBuilder)
		for _, registration := range config.Registrations {
			if !config.DisableGenerateID {
				if err := ensureConsulRegistrationIDs(&registration); err != nil {
					return nil, fmt.Errorf("generate consul registration ID: %w", err)
				}
			}
			builder.DefineService(registration)
		}
		definitions, err := builder.Build()
		if err != nil {
			return nil, fmt.Errorf("build consul registrations: %w", err)
		}

		options = append(options,
			fx.Supply(definitions),
			fx.Provide(newConsulRegistrars),
			fx.Invoke(func(praetorsd.Registrars) {}),
		)
	}
	return fx.Options(options...), nil
}

type consulRegistrarsIn struct {
	fx.In

	Definitions *praetorsd.Definitions
	Agent       *api.Agent
	Lifecycle   fx.Lifecycle
}

func newConsulRegistrars(in consulRegistrarsIn) (praetorsd.Registrars, error) {
	registrars, err := praetorsd.NewRegistrars(
		in.Definitions,
		praetorsd.WithAgentRegisterer(in.Agent),
		praetorsd.WithAgentDeregisterer(in.Agent),
		praetorsd.WithTTLUpdater(in.Agent),
	)
	if err != nil {
		return nil, err
	}

	for _, registrar := range registrars.Registrars() {
		in.Lifecycle.Append(fx.StartStopHook(registrar.Register, registrar.Deregister))
	}
	return registrars, nil
}

func ensureConsulRegistrationIDs(registration *api.AgentServiceRegistration) error {
	if registration.ID == "" {
		id, err := newServiceID()
		if err != nil {
			return err
		}
		registration.ID = id
	}
	if registration.Check != nil && registration.Check.CheckID == "" {
		id, err := newServiceID()
		if err != nil {
			return err
		}
		registration.Check.CheckID = id
	}
	for _, check := range registration.Checks {
		if check == nil || check.CheckID != "" {
			continue
		}
		id, err := newServiceID()
		if err != nil {
			return err
		}
		check.CheckID = id
	}
	return nil
}

func newServiceID() (string, error) {
	data := make([]byte, 16)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func consulWatches(ctx context.Context, logger *zap.Logger, health *api.Health, client *api.Client, config consulConfig) ([]watch, error) {
	var (
		watches     []watch
		seen        = make(map[string]bool)
		datacenters []string
	)

	for _, wc := range config.Watches {
		var queries []api.QueryOptions
		if wc.CrossDatacenter {
			if len(datacenters) == 0 {
				var err error
				if datacenters, err = consulDatacenters(ctx, logger, client, config.DatacenterRetries); err != nil {
					return nil, err
				}
			}
			for _, datacenter := range datacenters {
				query := wc.QueryOptions
				query.Datacenter = datacenter
				queries = append(queries, query)
			}
		} else {
			queries = append(queries, wc.QueryOptions)
		}

		for _, query := range queries {
			key := fmt.Sprintf("%s%s{passingOnly=%t}{datacenter=%s}", wc.Service, wc.Tags, wc.PassingOnly, query.Datacenter)
			if seen[key] {
				logger.Warn("skipping duplicate watch", zap.String("watch", key))
				continue
			}
			seen[key] = true

			watches = append(watches, watch{
				key:     key,
				service: wc.Service,
				run: func(ctx context.Context, report func([]string, error)) {
					watchConsulService(ctx, health, wc, query, report)
				},
			})
		}
	}
	return watches, nil
}

func consulDatacenters(ctx context.Context, logger *zap.Logger, client *api.Client, retries int) ([]string, error) {
	if retries <= 0 {
		retries = defaultDatacenterRetries
	}

	delay := 30 * time.Millisecond
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("could not acquire consul datacenters: %w", err)
		}
		var datacenters []string
		// Catalog.Datacenters does not accept a context.
		_, err := client.Raw().Query("/v1/catalog/datacenters", &datacenters, (&api.QueryOptions{}).WithContext(ctx))
		if ctx.Err() != nil {
			return nil, fmt.Errorf("could not acquire consul datacenters: %w", ctx.Err())
		}
		if err == nil {
			return datacenters, nil
		}
		if attempt >= retries {
			return nil, fmt.Errorf("could not acquire consul datacenters: %w", err)
		}

		logger.Error("could not acquire consul datacenters", zap.Int("retryCount", attempt), zap.Error(err))
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, fmt.Errorf("could not acquire consul datacenters: %w", ctx.Err())
		}
		delay *= 2
	}
}

// watchConsulService reports the instances of a consul service, each time
// they change, with a blocking query.
func watchConsulService(ctx context.Context, health *api.Health, wc consulWatchConfig, query api.QueryOptions, report func([]string, error)) {
	var (
		index   uint64
		last    []string
		hasLast bool
		delay   = 10 * time.Millisecond
	)

	for ctx.Err() == nil {
		query.WaitIndex = index
		entries, meta, err := health.ServiceMultipleTags(wc.Service, wc.Tags, wc.PassingOnly, query.WithContext(ctx))
		if ctx.Err() != nil {
			return
		}

		if err == nil && (meta == nil || meta.LastIndex == 0) {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
			delay = min(delay*2, maxWatchBackoff)
			continue
		}
		if err == nil && meta.LastIndex < index {
			// the index went backwards, so start over
			index = 0
			continue
		}

		if err != nil {
			if !api.IsRetryableError(err) {
				report(nil, err)
				hasLast = false
			}

			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
			delay = min(delay*2, maxWatchBackoff)
			continue
		}

		delay = 10 * time.Millisecond
		index = meta.LastIndex

		instances := make([]string, len(entries))
		for i, entry := range entries {
			address := entry.Node.Address
			if entry.Service.Address != "" {
				address = entry.Service.Address
			}
			instances[i] = fmt.Sprintf("%s:%d", address, entry.Service.Port)
		}
		slices.Sort(instances)

		if !hasLast || !slices.Equal(last, instances) {
			last, hasLast = instances, true
			report(instances, nil)
		}
	}
}

func positiveOrDefault(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}

// zapKitLogger lets go-kit log to a zap logger.
type zapKitLogger struct {
	logger *zap.Logger
}

func (l zapKitLogger) Log(keyvals ...any) error {
	fields := make([]zap.Field, 0, len(keyvals)/2)
	for i := 0; i+1 < len(keyvals); i += 2 {
		fields = append(fields, zap.Any(fmt.Sprint(keyvals[i]), keyvals[i+1]))
	}
	l.logger.Info("service discovery", fields...)
	return nil
}
