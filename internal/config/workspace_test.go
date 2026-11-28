package config

import (
	"strings"
	"testing"
	"time"
)

func TestWorkspaceBlockAbsentUsesDefaults(t *testing.T) {
	t.Setenv("OCCA_ADMIN_ID", "admin123")
	cfg, err := Load(writeConfig(t, t.TempDir(), ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := (WorkspaceConfig{ReviewTTL: 2 * time.Hour, KeepFailedTTL: 24 * time.Hour}); cfg.Workspace != want {
		t.Fatalf("Workspace = %+v, want %+v", cfg.Workspace, want)
	}
	if got := cfg.Workspace.EffectiveMinFreeDisk(); got != 5*1024*1024*1024 {
		t.Fatalf("EffectiveMinFreeDisk = %d, want the 5 GiB default", got)
	}
}

func TestWorkspaceBlockOverrides(t *testing.T) {
	t.Setenv("OCCA_ADMIN_ID", "admin123")
	cfg, err := Load(writeConfig(t, t.TempDir(), "workspace:\n  review_ttl: 90m\n  keep_failed_ttl: 6h\n  min_free_disk: 512MB\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Workspace.ReviewTTL != 90*time.Minute || cfg.Workspace.KeepFailedTTL != 6*time.Hour {
		t.Fatalf("Workspace = %+v", cfg.Workspace)
	}
	if got := cfg.Workspace.EffectiveMinFreeDisk(); got != 512*1024*1024 {
		t.Fatalf("EffectiveMinFreeDisk = %d, want 512 MiB", got)
	}
}

func TestWorkspaceMinFreeDiskZeroDisablesFloor(t *testing.T) {
	t.Setenv("OCCA_ADMIN_ID", "admin123")
	cfg, err := Load(writeConfig(t, t.TempDir(), "workspace:\n  min_free_disk: 0\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Workspace.MinFreeDisk == nil || *cfg.Workspace.MinFreeDisk != 0 || cfg.Workspace.EffectiveMinFreeDisk() != 0 {
		t.Fatalf("MinFreeDisk = %+v, want an explicit 0", cfg.Workspace.MinFreeDisk)
	}
}

func TestWorkspaceBlockRejectsNegativeValues(t *testing.T) {
	t.Setenv("OCCA_ADMIN_ID", "admin123")
	for _, tc := range []struct{ body, want string }{
		{"workspace:\n  review_ttl: -1h\n", "workspace.review_ttl"},
		{"workspace:\n  keep_failed_ttl: -1h\n", "workspace.keep_failed_ttl"},
		{"workspace:\n  min_free_disk: -1GB\n", "workspace.min_free_disk"},
	} {
		_, err := Load(writeConfig(t, t.TempDir(), tc.body))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("Load(%q) error = %v, want one naming %s", tc.body, err, tc.want)
		}
	}
}
