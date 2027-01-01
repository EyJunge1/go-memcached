package memcached

import (
	"crypto/tls"
	"fmt"
	"math"
	"time"
)

// ApplyCacheLatencyTimeouts sets Dial/Read/Write timeouts to 100ms for
// fail-fast cache paths. Does not change package defaults unless called;
// TimeoutNone is cleared to 100ms.
func (cfg *Config) ApplyCacheLatencyTimeouts() {
	if cfg == nil {
		return
	}
	const d = 100 * time.Millisecond
	cfg.Transport.DialTimeout = d
	cfg.Transport.ReadTimeout = d
	cfg.Transport.WriteTimeout = d
}

// DefaultFailover ejects a node for 31 seconds after two consecutive failures.
func DefaultFailover() Failover {
	return Failover{
		FailureLimit:       2,
		QuarantineDuration: 31 * time.Second,
		Eject:              true,
	}
}

// production pool lifetimes used by DefaultProduction / ApplyProductionDefaults.
const (
	_productionMaxLifetime    = 30 * time.Minute
	_productionMaxIdleTime    = 5 * time.Minute
	_productionIdleHealthPing = 30 * time.Second
)

// DefaultProduction returns multi-node production pool/failover defaults with
// empty Servers. Assigning Servers later does not change Failover. For defaults
// based on server count, set Servers before calling ApplyProductionDefaults
// or use NewProductionFromAddrs. Transport timeouts are unchanged.
func DefaultProduction() Config {
	var cfg Config
	cfg.ApplyProductionDefaults()
	return cfg
}

// ApplyProductionDefaults sets the production pool lifetimes and idle health
// ping interval. It disables failover for exactly one configured server and
// sets DefaultFailover otherwise, including when Servers is not yet set.
// Set any custom Failover policy afterwards. Other fields are unchanged.
func (cfg *Config) ApplyProductionDefaults() {
	if cfg == nil {
		return
	}
	if len(cfg.Servers) == 1 {
		cfg.Failover = Failover{}
	} else {
		cfg.Failover = DefaultFailover()
	}
	cfg.Pool.MaxLifetime = _productionMaxLifetime
	cfg.Pool.MaxIdleTime = _productionMaxIdleTime
	cfg.Pool.IdleHealthPing = _productionIdleHealthPing
}

func validateConfigPool(cfg Config) error {
	// connPool.open is an atomic.Int32.
	if cfg.Pool.MaxOpen < 0 || cfg.Pool.MaxOpen > math.MaxInt32 {
		return fmt.Errorf(
			"Pool.MaxOpen must be between 0 and %d: %w",
			math.MaxInt32,
			ErrInvalidArgument,
		)
	}
	if cfg.Pool.MinIdle < 0 {
		return fmt.Errorf("Pool.MinIdle must be >= 0: %w", ErrInvalidArgument)
	}
	maxOpen := cfg.Pool.MaxOpen
	if maxOpen == 0 {
		maxOpen = 100
	}
	if cfg.Pool.MinIdle > maxOpen {
		return fmt.Errorf("Pool.MinIdle exceeds MaxOpen: %w", ErrInvalidArgument)
	}
	if cfg.Pool.MinIdle > 0 && cfg.Pool.MaxIdle < 0 {
		return fmt.Errorf("Pool.MinIdle requires idle connections: %w", ErrInvalidArgument)
	}
	maxIdle := cfg.Pool.MaxIdle
	if maxIdle == 0 {
		maxIdle = 10 // Same default as runtimeFromConfig.
	}
	if maxIdle > 0 && cfg.Pool.MinIdle > maxIdle {
		return fmt.Errorf("Pool.MinIdle exceeds MaxIdle: %w", ErrInvalidArgument)
	}
	if cfg.Pool.MaxLifetime < 0 {
		return fmt.Errorf("Pool.MaxLifetime must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Pool.MaxIdleTime < 0 {
		return fmt.Errorf("Pool.MaxIdleTime must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Pool.SharedStreams < 0 {
		return fmt.Errorf("Pool.SharedStreams must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Pool.MaxInFlightWrites < 0 {
		return fmt.Errorf("Pool.MaxInFlightWrites must be >= 0: %w", ErrInvalidArgument)
	}
	return nil
}

func validateConfigCluster(cfg Config) error {
	if cfg.Cluster.ResolverRefresh > 0 && !cfg.AllowSetServers {
		return fmt.Errorf("ResolverRefresh requires AllowSetServers: %w", ErrSetServersNotAllowed)
	}
	if err := validNamespace(cfg.Cluster.Namespace); err != nil {
		return err
	}
	if cfg.Cluster.FanoutWorkers < 0 {
		return fmt.Errorf("Cluster.FanoutWorkers must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Cluster.MaxWaveOps < 0 {
		return fmt.Errorf("Cluster.MaxWaveOps must be >= 0: %w", ErrInvalidArgument)
	}
	if !cfg.Cluster.AutoDiscovery {
		return nil
	}
	if cfg.Cluster.ResolverRefresh <= 0 {
		return fmt.Errorf("AutoDiscovery requires ResolverRefresh: %w", ErrInvalidArgument)
	}
	if cfg.Cluster.ResolverRefresh < time.Second {
		return fmt.Errorf("AutoDiscovery ResolverRefresh must be >= 1s: %w", ErrInvalidArgument)
	}
	if !cfg.AllowSetServers {
		return fmt.Errorf("AutoDiscovery requires AllowSetServers: %w", ErrSetServersNotAllowed)
	}
	if serversAreUDP(cfg.Servers) {
		return fmt.Errorf("AutoDiscovery is not supported on UDP: %w", ErrNotSupported)
	}
	return nil
}

func validateConfigResolveSpec(cfg Config) error {
	if cfg.Cluster.ResolveSpec == "" {
		return nil
	}
	specServers, err := parseServerSpec(cfg.Cluster.ResolveSpec)
	if err != nil {
		return err
	}
	if err := validateTransportServers(specServers, cfg.Transport.TLS); err != nil {
		return err
	}
	if serversAreUDP(cfg.Servers) != serversAreUDP(specServers) {
		return fmt.Errorf("ResolveSpec transport differs from Servers: %w", ErrMixedTransport)
	}
	if cfg.Auth == nil {
		return nil
	}
	return validateAuthAgainstServers(
		specServers,
		cfg.Auth.AllowPlaintext,
		cfg.Transport.TLS != nil,
	)
}

func validateConfigTransport(cfg Config) error {
	if err := validateTransportServers(cfg.Servers, cfg.Transport.TLS); err != nil {
		return err
	}
	if err := validateTransportTimeout(
		cfg.Transport.DialTimeout,
		"Transport.DialTimeout",
	); err != nil {
		return err
	}
	if err := validateTransportTimeout(
		cfg.Transport.ReadTimeout,
		"Transport.ReadTimeout",
	); err != nil {
		return err
	}
	if err := validateTransportTimeout(
		cfg.Transport.WriteTimeout,
		"Transport.WriteTimeout",
	); err != nil {
		return err
	}
	if cfg.Transport.KeepAlive < 0 {
		return fmt.Errorf(
			"Transport.KeepAlive must be >= 0 (TimeoutNone is not valid here): %w",
			ErrInvalidArgument,
		)
	}
	if cfg.Transport.RetryBackoff < 0 {
		return fmt.Errorf("Transport.RetryBackoff must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Transport.MaxAttempts < 0 {
		return fmt.Errorf("Transport.MaxAttempts must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Transport.RequireTLS && cfg.Transport.TLS == nil {
		return fmt.Errorf("RequireTLS requires Transport.TLS: %w", ErrInvalidArgument)
	}
	if cfg.Transport.TLS != nil &&
		cfg.Transport.TLS.MinVersion != 0 &&
		cfg.Transport.TLS.MinVersion < tls.VersionTLS12 {
		return fmt.Errorf("TLS.MinVersion must be TLS 1.2 or newer: %w", ErrInvalidArgument)
	}
	if cfg.Transport.TLS != nil && cfg.Transport.TLS.InsecureSkipVerify &&
		!cfg.Transport.AllowInsecureTLS {
		return ErrInsecureTLS
	}
	return nil
}

// validateTransportTimeout accepts 0 (package default) and TimeoutNone only among negatives.
func validateTransportTimeout(v time.Duration, name string) error {
	if v < 0 && v != TimeoutNone {
		return fmt.Errorf("%s must be >= 0 or TimeoutNone: %w", name, ErrInvalidArgument)
	}
	return nil
}

func validateConfigAuth(cfg Config) error {
	if cfg.Auth == nil {
		return nil
	}
	if cfg.Auth.User == "" {
		return fmt.Errorf("auth user empty: %w", ErrInvalidArgument)
	}
	if err := validAuthSecret(cfg.Auth.User); err != nil {
		return err
	}
	if cfg.Auth.Pass == "" {
		return fmt.Errorf("auth password empty: %w", ErrInvalidArgument)
	}
	if err := validAuthSecret(cfg.Auth.Pass); err != nil {
		return err
	}
	if cfg.Transport.TLS != nil && cfg.Transport.TLS.InsecureSkipVerify &&
		!cfg.Auth.AllowPlaintext {
		return fmt.Errorf(
			"token auth over unverified TLS requires Auth.AllowPlaintext: %w",
			ErrInvalidArgument,
		)
	}
	return validateAuthAgainstServers(
		cfg.Servers,
		cfg.Auth.AllowPlaintext,
		cfg.Transport.TLS != nil,
	)
}

// validateConfig checks Config invariants before New builds a Client.
func validateConfig(cfg Config) error {
	if len(cfg.Servers) == 0 {
		return fmt.Errorf("empty address: %w", ErrInvalidAddress)
	}
	if cfg.MaxValueBytes < 0 {
		return fmt.Errorf("MaxValueBytes must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Failover.FailureLimit < 0 {
		return fmt.Errorf("Failover.FailureLimit must be >= 0: %w", ErrInvalidArgument)
	}
	if cfg.Failover.QuarantineDuration < 0 {
		return fmt.Errorf("Failover.QuarantineDuration must be >= 0: %w", ErrInvalidArgument)
	}
	if err := validateConfigPool(cfg); err != nil {
		return err
	}
	if err := validateConfigCluster(cfg); err != nil {
		return err
	}
	if err := validateConfigTransport(cfg); err != nil {
		return err
	}
	if err := validateConfigResolveSpec(cfg); err != nil {
		return err
	}
	return validateConfigAuth(cfg)
}
