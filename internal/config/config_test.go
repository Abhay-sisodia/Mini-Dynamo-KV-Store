package config

import (
	"os"
	"testing"
)

func TestLoadValidatesRFAndQuorum(t *testing.T) {
	t.Setenv("RF", "1")
	t.Setenv("R", "2")
	t.Setenv("W", "1")

	if _, err := Load(); err == nil {
		t.Fatal("expected validation error when RF < R")
	}
}

func TestLoadDefaultsWhenUnset(t *testing.T) {
	clearEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.RF != defaultRF {
		t.Fatalf("expected RF default %d, got %d", defaultRF, cfg.RF)
	}
	if cfg.VNodeCount != defaultVNodes {
		t.Fatalf("expected VNODE_COUNT default %d, got %d", defaultVNodes, cfg.VNodeCount)
	}
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"NODE_ID",
		"PEERS",
		"RF",
		"R",
		"W",
		"VNODE_COUNT",
		"TIMEOUT_MS",
		"WAL_FSYNC_MODE",
		"HANDOFF_RETRY_MS",
		"ANTI_ENTROPY_INTERVAL",
		"API_TOKEN",
		"MAX_KEY_BYTES",
		"MAX_VALUE_BYTES",
		"DATA_DIR",
		"SELF_PEER",
	} {
		_ = os.Unsetenv(k)
	}
}
