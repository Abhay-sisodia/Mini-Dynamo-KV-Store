package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultRF                  = 3
	defaultR                   = 2
	defaultW                   = 2
	defaultVNodes              = 128
	defaultTimeoutMS           = 250
	defaultWALFsyncMode        = "periodic"
	defaultHandoffRetryMS      = 1000
	defaultAntiEntropyInterval = 30000
	defaultMaxKeyBytes         = 1024
	defaultMaxValueBytes       = 1048576
	defaultDataDir             = "data"
)

// Config holds node configuration loaded from environment variables.

// NODE_ID: node identity; if empty, uses hostname, else a generated fallback.
// PEERS: comma-separated peer list; defaults to just NODE_ID.
// RF: replication factor (default 3).
// R: read quorum (default 2).
// W: write quorum (default 2).
// VNODE_COUNT: virtual nodes per physical node (default 128).
// TIMEOUT_MS: per-replica call timeout (default 250).
// WAL_FSYNC_MODE: WAL durability mode, string (default periodic).
// HANDOFF_RETRY_MS: retry interval for hinted handoff (default 1000).
// ANTI_ENTROPY_INTERVAL: background sync interval (default 30000).
// API_TOKEN: optional shared secret (default empty).
// MAX_KEY_BYTES: max key size (default 1024).
// MAX_VALUE_BYTES: max value size (default 1048576).
// DATA_DIR: storage directory for Badger (default "data").
// SELF_PEER: this node's address as listed in PEERS.
type Config struct {
	NodeID                string
	Peers                 []string
	RF                    int
	R                     int
	W                     int
	VNodeCount            int
	TimeoutMS             int
	WALFsyncMode          string
	HandoffRetryMS        int
	AntiEntropyIntervalMS int
	APIToken              string
	MaxKeyBytes           int
	MaxValueBytes         int
	DataDir               string
	SelfPeer              string
}

// Load reads environment variables and returns a validated Config.
func Load() (Config, error) {
	var cfg Config

	cfg.NodeID = strings.TrimSpace(os.Getenv("NODE_ID"))
	if cfg.NodeID == "" {
		host, _ := os.Hostname()
		if host != "" {
			cfg.NodeID = host
		} else {
			cfg.NodeID = fmt.Sprintf("node-%d", time.Now().UnixNano())
		}
	}

	cfg.Peers = parseCSV(os.Getenv("PEERS"))
	if len(cfg.Peers) == 0 {
		cfg.Peers = []string{cfg.NodeID}
	}
	cfg.SelfPeer = strings.TrimSpace(os.Getenv("SELF_PEER"))
	if cfg.SelfPeer == "" {
		cfg.SelfPeer = cfg.NodeID
	}

	var err error
	if cfg.RF, err = getEnvInt("RF", defaultRF); err != nil {
		return Config{}, err
	}
	if cfg.R, err = getEnvInt("R", defaultR); err != nil {
		return Config{}, err
	}
	if cfg.W, err = getEnvInt("W", defaultW); err != nil {
		return Config{}, err
	}
	if cfg.VNodeCount, err = getEnvInt("VNODE_COUNT", defaultVNodes); err != nil {
		return Config{}, err
	}
	if cfg.TimeoutMS, err = getEnvInt("TIMEOUT_MS", defaultTimeoutMS); err != nil {
		return Config{}, err
	}
	cfg.WALFsyncMode = strings.TrimSpace(os.Getenv("WAL_FSYNC_MODE"))
	if cfg.WALFsyncMode == "" {
		cfg.WALFsyncMode = defaultWALFsyncMode
	}
	if cfg.HandoffRetryMS, err = getEnvInt("HANDOFF_RETRY_MS", defaultHandoffRetryMS); err != nil {
		return Config{}, err
	}
	if cfg.AntiEntropyIntervalMS, err = getEnvInt("ANTI_ENTROPY_INTERVAL", defaultAntiEntropyInterval); err != nil {
		return Config{}, err
	}
	cfg.APIToken = strings.TrimSpace(os.Getenv("API_TOKEN"))
	if cfg.MaxKeyBytes, err = getEnvInt("MAX_KEY_BYTES", defaultMaxKeyBytes); err != nil {
		return Config{}, err
	}
	if cfg.MaxValueBytes, err = getEnvInt("MAX_VALUE_BYTES", defaultMaxValueBytes); err != nil {
		return Config{}, err
	}
	cfg.DataDir = strings.TrimSpace(os.Getenv("DATA_DIR"))
	if cfg.DataDir == "" {
		cfg.DataDir = defaultDataDir
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func (c Config) validate() error {
	var errs []string
	if c.RF < 1 {
		errs = append(errs, "RF must be >= 1")
	}
	if c.R < 1 {
		errs = append(errs, "R must be >= 1")
	}
	if c.W < 1 {
		errs = append(errs, "W must be >= 1")
	}
	if c.RF < c.R || c.RF < c.W {
		errs = append(errs, "RF must be >= R and >= W")
	}
	if c.VNodeCount < 1 {
		errs = append(errs, "VNODE_COUNT must be >= 1")
	}
	if c.TimeoutMS < 1 {
		errs = append(errs, "TIMEOUT_MS must be >= 1")
	}
	if c.HandoffRetryMS < 1 {
		errs = append(errs, "HANDOFF_RETRY_MS must be >= 1")
	}
	if c.AntiEntropyIntervalMS < 1 {
		errs = append(errs, "ANTI_ENTROPY_INTERVAL must be >= 1")
	}
	if c.MaxKeyBytes < 1 {
		errs = append(errs, "MAX_KEY_BYTES must be >= 1")
	}
	if c.MaxValueBytes < 1 {
		errs = append(errs, "MAX_VALUE_BYTES must be >= 1")
	}
	if c.DataDir == "" {
		errs = append(errs, "DATA_DIR must be set")
	}
	if c.SelfPeer == "" {
		errs = append(errs, "SELF_PEER must be set")
	}
	if !contains(c.Peers, c.SelfPeer) {
		errs = append(errs, "SELF_PEER must be listed in PEERS")
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func getEnvInt(name string, def int) (int, error) {
	val := strings.TrimSpace(os.Getenv(name))
	if val == "" {
		return def, nil
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", name)
	}
	return parsed, nil
}

func parseCSV(val string) []string {
	parts := strings.Split(val, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		item := strings.TrimSpace(p)
		if item == "" {
			continue
		}
		out = append(out, item)
	}
	return out
}

func contains(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}
