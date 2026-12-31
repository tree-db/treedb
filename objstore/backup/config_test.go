package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"treedb.dev/objstore"
)

func TestParseExtendedDuration(t *testing.T) {
	valid := []struct {
		raw  string
		want time.Duration
	}{
		{"500ms", 500 * time.Millisecond},
		{"15m", 15 * time.Minute},
		{"1h30m", 90 * time.Minute},
		{"1d", 24 * time.Hour},
		{"7D", 7 * 24 * time.Hour},
		{"0.5d", 12 * time.Hour},
		{"1w", 7 * 24 * time.Hour},
		{"2W", 14 * 24 * time.Hour},
		{"1.5w", 10*24*time.Hour + 12*time.Hour},
		{"  24h  ", 24 * time.Hour},
	}
	for _, tc := range valid {
		got, err := ParseExtendedDuration(tc.raw)
		if err != nil {
			t.Fatalf("ParseExtendedDuration(%q) unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("ParseExtendedDuration(%q) = %s, want %s", tc.raw, got, tc.want)
		}
	}

	invalid := []string{
		"",
		"   ",
		"0",
		"0s",
		"0d",
		"0w",
		"1e-20d",
		"-1h",
		"-1d",
		"-1w",
		"NaNd",
		"NaNw",
		"Infd",
		"+Infd",
		"-Infw",
		"999999999999d",
		"999999999999w",
		"1_0d",
		"1_0w",
		"0x1p2d",
		"1 0d",
		"1d2h",
		"1w foo",
		"d",
		"w",
		"abc",
	}
	for _, raw := range invalid {
		if d, err := ParseExtendedDuration(raw); err == nil {
			t.Fatalf("ParseExtendedDuration(%q) = %s, want error", raw, d)
		}
	}
}

func TestConfig_DefaultsAndEffectiveAccessors(t *testing.T) {
	var nilCfg *Config
	if got := nilCfg.EffectiveProvider(); got != ProviderS3 {
		t.Fatalf("nil EffectiveProvider = %q, want %q", got, ProviderS3)
	}
	if got := nilCfg.EffectiveRegion(); got != DefaultS3Region {
		t.Fatalf("nil EffectiveRegion = %q, want %q", got, DefaultS3Region)
	}
	if got := nilCfg.EffectivePrefix(); got != "" {
		t.Fatalf("nil EffectivePrefix = %q, want empty", got)
	}
	if got := nilCfg.EffectiveAccessKeyIDEnv(); got != DefaultAccessKeyIDEnv {
		t.Fatalf("nil EffectiveAccessKeyIDEnv = %q, want %q", got, DefaultAccessKeyIDEnv)
	}
	if got := nilCfg.EffectiveSecretAccessKeyEnv(); got != DefaultSecretAccessKeyEnv {
		t.Fatalf("nil EffectiveSecretAccessKeyEnv = %q, want %q", got, DefaultSecretAccessKeyEnv)
	}
	if got := nilCfg.EffectiveSessionTokenEnv(); got != "" {
		t.Fatalf("nil EffectiveSessionTokenEnv = %q, want empty", got)
	}
	if got, err := nilCfg.EffectiveBackupInterval(); err != nil || got != DefaultInterval {
		t.Fatalf("nil EffectiveBackupInterval = (%s, %v), want (%s, nil)", got, err, DefaultInterval)
	}
	if got := nilCfg.EffectiveKeepRecentSnapshots(); got != DefaultKeepRecentSnapshots {
		t.Fatalf("nil EffectiveKeepRecentSnapshots = %d, want %d", got, DefaultKeepRecentSnapshots)
	}
	if got, err := nilCfg.EffectiveMinObjectAge(); err != nil || got != DefaultMinObjectAge {
		t.Fatalf("nil EffectiveMinObjectAge = (%s, %v), want (%s, nil)", got, err, DefaultMinObjectAge)
	}
	if got := nilCfg.EffectiveUploadConcurrency(); got != DefaultUploadConcurrency {
		t.Fatalf("nil EffectiveUploadConcurrency = %d, want %d", got, DefaultUploadConcurrency)
	}

	r2 := &Config{Provider: " R2 ", AccountID: "acct123"}
	if got := r2.EffectiveRegion(); got != DefaultAutoRegion {
		t.Fatalf("r2 EffectiveRegion = %q, want %q", got, DefaultAutoRegion)
	}
	if got := r2.EffectiveEndpointURL(); got != "https://acct123.r2.cloudflarestorage.com" {
		t.Fatalf("r2 EffectiveEndpointURL = %q", got)
	}

	gcs := &Config{Provider: ProviderGCS}
	if got := gcs.EffectiveRegion(); got != DefaultAutoRegion {
		t.Fatalf("gcs EffectiveRegion = %q, want %q", got, DefaultAutoRegion)
	}

	minio := &Config{Provider: ProviderMinIO, EndpointURL: "http://127.0.0.1:9000"}
	if got := minio.EffectiveRegion(); got != "" {
		t.Fatalf("minio EffectiveRegion = %q, want empty", got)
	}
}

func TestConfig_Validate(t *testing.T) {
	// Nil and disabled configs are valid.
	var nilCfg *Config
	if err := nilCfg.Validate(); err != nil {
		t.Fatalf("nil Validate: %v", err)
	}
	if err := (&Config{Enabled: false, Provider: "bogus"}).Validate(); err != nil {
		t.Fatalf("disabled Validate: %v", err)
	}

	validConfigs := []Config{
		{Enabled: true, Provider: ProviderS3, Bucket: "bkt"},
		{Enabled: true, Provider: ProviderR2, Bucket: "bkt", AccountID: "acct-123"},
		{Enabled: true, Provider: ProviderR2, Bucket: "bkt", EndpointURL: "https://custom.r2.example"},
		{Enabled: true, Provider: ProviderMinIO, Bucket: "bkt", Region: "us-east-1", EndpointURL: "http://127.0.0.1:9000", UsePathStyle: true},
		{Enabled: true, Provider: ProviderGCS, Bucket: "bkt"},
		{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "eu-central-1", EndpointURL: "https://store.example.com", Prefix: "cluster/node-1", BackupInterval: "2d", MinObjectAge: "1w", KeepRecentSnapshots: 5, MaxTargetsPerRun: 2, StagingMaxBytes: 1 << 30, UploadConcurrency: 8},
	}
	for i, cfg := range validConfigs {
		if err := cfg.Validate(); err != nil {
			t.Fatalf("valid config[%d] (%s) failed: %v", i, cfg.Provider, err)
		}
	}

	invalidConfigs := []struct {
		name string
		cfg  Config
	}{
		{"unsupported_provider", Config{Enabled: true, Provider: "azure", Bucket: "bkt"}},
		{"missing_bucket", Config{Enabled: true, Provider: ProviderS3}},
		{"bucket_slash", Config{Enabled: true, Provider: ProviderS3, Bucket: "bad/bkt"}},
		{"bucket_backslash", Config{Enabled: true, Provider: ProviderS3, Bucket: `bad\bkt`}},
		{"bucket_dot", Config{Enabled: true, Provider: ProviderS3, Bucket: "."}},
		{"bucket_dotdot", Config{Enabled: true, Provider: ProviderS3, Bucket: ".."}},
		{"r2_missing_account_and_endpoint", Config{Enabled: true, Provider: ProviderR2, Bucket: "bkt"}},
		{"r2_invalid_account_dns_label", Config{Enabled: true, Provider: ProviderR2, Bucket: "bkt", AccountID: "bad.acct"}},
		{"minio_missing_endpoint", Config{Enabled: true, Provider: ProviderMinIO, Bucket: "bkt", Region: "us-east-1"}},
		{"minio_missing_region", Config{Enabled: true, Provider: ProviderMinIO, Bucket: "bkt", EndpointURL: "http://127.0.0.1:9000"}},
		{"custom_missing_endpoint", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "us-east-1"}},
		{"custom_missing_region", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", EndpointURL: "https://store.example.com"}},
		{"endpoint_embedded_creds", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "us-east-1", EndpointURL: "https://ak:sk@store.example.com"}},
		{"endpoint_bad_scheme", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "us-east-1", EndpointURL: "ftp://store.example.com"}},
		{"endpoint_query_params", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "us-east-1", EndpointURL: "https://store.example.com?x=1"}},
		{"endpoint_empty_query", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "us-east-1", EndpointURL: "https://store.example.com?"}},
		{"endpoint_fragment", Config{Enabled: true, Provider: ProviderCustom, Bucket: "bkt", Region: "us-east-1", EndpointURL: "https://store.example.com#frag"}},
		{"prefix_leading_slash", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", Prefix: "/leading"}},
		{"prefix_dotdot", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", Prefix: "a/../b"}},
		{"prefix_backslash", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", Prefix: `a\b`}},
		{"bad_backup_interval", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", BackupInterval: "0s"}},
		{"bad_min_object_age", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", MinObjectAge: "-1d"}},
		{"negative_keep_recent", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", KeepRecentSnapshots: -1}},
		{"negative_max_targets", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", MaxTargetsPerRun: -1}},
		{"negative_staging_max", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", StagingMaxBytes: -1}},
		{"negative_upload_conc", Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt", UploadConcurrency: -1}},
	}
	for _, tc := range invalidConfigs {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestConfig_ValidateStagingDirAgainstDBDirs(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	stageOK := filepath.Join(base, "staging")
	stageInside := filepath.Join(dbDir, "staging")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("MkdirAll dbDir: %v", err)
	}

	if err := (&Config{}).ValidateStagingDirAgainstDBDirs([]string{dbDir}); err != nil {
		t.Fatalf("empty staging dir should pass: %v", err)
	}
	if err := (&Config{StagingDir: stageOK}).ValidateStagingDirAgainstDBDirs([]string{dbDir}); err != nil {
		t.Fatalf("sibling staging dir should pass: %v", err)
	}
	if err := (&Config{StagingDir: dbDir}).ValidateStagingDirAgainstDBDirs([]string{dbDir}); err == nil {
		t.Fatalf("staging dir equal to dbDir should fail")
	}
	if err := (&Config{StagingDir: stageInside}).ValidateStagingDirAgainstDBDirs([]string{dbDir}); err == nil {
		t.Fatalf("staging dir nested inside dbDir should fail")
	}
}

func TestConfig_OpenBackend(t *testing.T) {
	ctx := context.Background()

	if _, _, err := (&Config{Enabled: false}).OpenBackend(ctx); err == nil {
		t.Fatalf("expected disabled config to fail OpenBackend")
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := (&Config{Enabled: true, Provider: ProviderS3, Bucket: "bkt"}).OpenBackend(canceledCtx); err == nil {
		t.Fatalf("expected canceled context to fail OpenBackend")
	}

	const akEnv = "TEST_BACKUP_ACCESS_KEY_ID"
	const skEnv = "TEST_BACKUP_SECRET_ACCESS_KEY"
	const stEnv = "TEST_BACKUP_SESSION_TOKEN"

	t.Setenv(akEnv, "")
	t.Setenv(skEnv, "")
	cfg := &Config{
		Enabled:            true,
		Provider:           ProviderS3,
		Bucket:             "test-bucket",
		Prefix:             "prod/node1",
		AccessKeyIDEnv:     akEnv,
		SecretAccessKeyEnv: skEnv,
		SessionTokenEnv:    stEnv,
	}
	if _, _, err := cfg.OpenBackend(ctx); err == nil || !strings.Contains(err.Error(), akEnv) || !strings.Contains(err.Error(), skEnv) {
		t.Fatalf("missing creds err = %v, want env var names %s and %s", err, akEnv, skEnv)
	}

	t.Setenv(akEnv, "AKIA_TEST_ONLY")
	t.Setenv(skEnv, "SECRET_TEST_ONLY")
	t.Setenv(stEnv, "TOKEN_TEST_ONLY")

	for _, tc := range []struct {
		name       string
		cfg        Config
		wantRegion string
	}{
		{
			name: "s3",
			cfg: Config{
				Enabled:            true,
				Provider:           ProviderS3,
				Bucket:             "bkt-s3",
				Prefix:             "cluster/a",
				AccessKeyIDEnv:     akEnv,
				SecretAccessKeyEnv: skEnv,
				SessionTokenEnv:    stEnv,
			},
			wantRegion: DefaultS3Region,
		},
		{
			name: "r2",
			cfg: Config{
				Enabled:            true,
				Provider:           ProviderR2,
				Bucket:             "bkt-r2",
				AccountID:          "acct-r2",
				AccessKeyIDEnv:     akEnv,
				SecretAccessKeyEnv: skEnv,
			},
			wantRegion: DefaultAutoRegion,
		},
		{
			name: "minio",
			cfg: Config{
				Enabled:            true,
				Provider:           ProviderMinIO,
				Bucket:             "bkt-minio",
				Region:             "us-east-1",
				EndpointURL:        "http://127.0.0.1:9000",
				UsePathStyle:       true,
				AccessKeyIDEnv:     akEnv,
				SecretAccessKeyEnv: skEnv,
			},
			wantRegion: "us-east-1",
		},
		{
			name: "gcs",
			cfg: Config{
				Enabled:            true,
				Provider:           ProviderGCS,
				Bucket:             "bkt-gcs",
				AccessKeyIDEnv:     akEnv,
				SecretAccessKeyEnv: skEnv,
			},
			wantRegion: DefaultAutoRegion,
		},
		{
			name: "custom",
			cfg: Config{
				Enabled:            true,
				Provider:           ProviderCustom,
				Bucket:             "bkt-custom",
				Region:             "eu-central-1",
				EndpointURL:        "https://s3.custom.example",
				AccessKeyIDEnv:     akEnv,
				SecretAccessKeyEnv: skEnv,
			},
			wantRegion: "eu-central-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend, mb, err := tc.cfg.OpenBackend(ctx)
			if err != nil {
				t.Fatalf("OpenBackend(%s): %v", tc.name, err)
			}
			if backend == nil || mb == nil {
				t.Fatalf("OpenBackend(%s) returned nil backend/meter", tc.name)
			}
			snap := mb.Snapshot()
			if snap.Provider != tc.cfg.Provider || snap.Bucket != tc.cfg.Bucket || snap.Region != tc.wantRegion {
				t.Fatalf("Snapshot=%+v, want provider=%q bucket=%q region=%q", snap, tc.cfg.Provider, tc.cfg.Bucket, tc.wantRegion)
			}
		})
	}
}

func TestConfig_NewManagerScopesKeysUnderPrefix(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("cfg-newmgr-idx"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), []byte("cfg-newmgr-seg"), 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	cfg := &Config{
		Enabled:             true,
		Provider:            ProviderS3,
		Bucket:              "bkt-newmgr",
		Prefix:              "tenant-a/prod",
		BackupInterval:      "30m",
		KeepRecentSnapshots: 2,
		MinObjectAge:        "2d",
		UploadConcurrency:   2,
	}
	mgr, err := cfg.NewManager(ctx, Options{
		Backend: mem,
		TargetsFn: func() []Target {
			return []Target{{Name: "db1", Prefix: "db1", LocalDir: localDir}}
		},
	})
	if err != nil {
		t.Fatalf("cfg.NewManager: %v", err)
	}
	sum, err := mgr.RunOnce(ctx, "")
	if err != nil || sum.TargetsOK != 1 {
		t.Fatalf("RunOnce via cfg.NewManager: sum=%+v err=%v", sum, err)
	}

	// Pointer manifest and all staged snapshot/object keys must live under cfg.Prefix.
	wantPtr := "tenant-a/prod/db1/" + objstore.DefaultManifestFileName
	if _, err := mem.Stat(ctx, wantPtr); err != nil {
		t.Fatalf("expected pointer manifest at %q: %v", wantPtr, err)
	}
	page, err := mem.List(ctx, "tenant-a/prod/db1/", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var sawSnap, sawObj bool
	for _, entry := range page.Objects {
		if strings.HasPrefix(entry.Key, "tenant-a/prod/db1/snapshots/") {
			sawSnap = true
		}
		if strings.HasPrefix(entry.Key, "tenant-a/prod/db1/objects/") {
			sawObj = true
		}
	}
	if !sawSnap || !sawObj {
		t.Fatalf("expected both snapshot and object keys under tenant-a/prod/db1/, got %+v", page.Objects)
	}
	// Verify no keys leaked to unscoped "db1/".
	unscoped, err := mem.List(ctx, "db1/", "", 10)
	if err != nil {
		t.Fatalf("List unscoped: %v", err)
	}
	if len(unscoped.Objects) != 0 {
		t.Fatalf("unexpected unscoped keys under db1/: %+v", unscoped.Objects)
	}

	// Also verify cfg.NewManager opens a metered backend when opts.Backend is nil.
	const akEnv = "TEST_CFG_NEWMGR_AK"
	const skEnv = "TEST_CFG_NEWMGR_SK"
	t.Setenv(akEnv, "AKIA_TEST")
	t.Setenv(skEnv, "SECRET_TEST")
	cfg.AccessKeyIDEnv = akEnv
	cfg.SecretAccessKeyEnv = skEnv
	mgrAuto, err := cfg.NewManager(ctx, Options{})
	if err != nil {
		t.Fatalf("cfg.NewManager(auto backend): %v", err)
	}
	st := mgrAuto.Status()
	if st.BasePrefix != "tenant-a/prod" || st.Meter == nil || st.IntervalSec != (30*time.Minute).Seconds() || st.KeepRecentSnapshots != 2 {
		t.Fatalf("unexpected auto Manager status: %+v", st)
	}
}

func TestConfig_DisableGC(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	cfgDisabled := &Config{
		Enabled:             true,
		Provider:            ProviderS3,
		Bucket:              "bkt-nogc",
		KeepRecentSnapshots: 5,
		DisableGC:           true,
	}
	if got := cfgDisabled.EffectiveKeepRecentSnapshots(); got != 0 {
		t.Fatalf("EffectiveKeepRecentSnapshots(DisableGC=true) = %d, want 0", got)
	}
	mgr1, err := cfgDisabled.NewManager(ctx, Options{Backend: mem})
	if err != nil {
		t.Fatalf("cfgDisabled.NewManager: %v", err)
	}
	if st := mgr1.Status(); st.KeepRecentSnapshots != 0 {
		t.Fatalf("mgr1 KeepRecentSnapshots = %d, want 0", st.KeepRecentSnapshots)
	}

	cfgDefault := &Config{
		Enabled:             true,
		Provider:            ProviderS3,
		Bucket:              "bkt-nogc2",
		KeepRecentSnapshots: 5,
	}
	mgr2, err := cfgDefault.NewManager(ctx, Options{Backend: mem, DisableGC: true})
	if err != nil {
		t.Fatalf("cfgDefault.NewManager(Options.DisableGC=true): %v", err)
	}
	if st := mgr2.Status(); st.KeepRecentSnapshots != 0 {
		t.Fatalf("mgr2 KeepRecentSnapshots = %d, want 0", st.KeepRecentSnapshots)
	}
}

func TestConfig_NewManager_UploadConcurrencyPreservesCallerBackendDefault(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	const akEnv = "TEST_UPLOAD_CONC_AK"
	const skEnv = "TEST_UPLOAD_CONC_SK"
	t.Setenv(akEnv, "AKIA_TEST")
	t.Setenv(skEnv, "SECRET_TEST")

	cfg := &Config{
		Enabled:            true,
		Provider:           ProviderS3,
		Bucket:             "bkt-conc",
		AccessKeyIDEnv:     akEnv,
		SecretAccessKeyEnv: skEnv,
	}

	// Caller-supplied backend with neither Config.UploadConcurrency nor
	// Options.UploadConcurrency set preserves 0 (serial default for unknown
	// custom backends in StageIncrementalSnapshot).
	mgrCaller, err := cfg.NewManager(ctx, Options{Backend: mem})
	if err != nil {
		t.Fatalf("cfg.NewManager(caller backend): %v", err)
	}
	if mgrCaller.opts.UploadConcurrency != 0 {
		t.Fatalf("caller backend UploadConcurrency = %d, want 0", mgrCaller.opts.UploadConcurrency)
	}

	// Explicit Config.UploadConcurrency is still applied to caller-supplied backends.
	cfgExplicit := *cfg
	cfgExplicit.UploadConcurrency = 6
	mgrExplicit, err := cfgExplicit.NewManager(ctx, Options{Backend: mem})
	if err != nil {
		t.Fatalf("cfgExplicit.NewManager: %v", err)
	}
	if mgrExplicit.opts.UploadConcurrency != 6 {
		t.Fatalf("explicit Config.UploadConcurrency = %d, want 6", mgrExplicit.opts.UploadConcurrency)
	}

	// Explicit Options.UploadConcurrency wins over Config.UploadConcurrency.
	mgrOptOverride, err := cfgExplicit.NewManager(ctx, Options{Backend: mem, UploadConcurrency: 2})
	if err != nil {
		t.Fatalf("cfgExplicit.NewManager(override): %v", err)
	}
	if mgrOptOverride.opts.UploadConcurrency != 2 {
		t.Fatalf("override UploadConcurrency = %d, want 2", mgrOptOverride.opts.UploadConcurrency)
	}

	// Config-opened backend keeps DefaultUploadConcurrency (4).
	mgrOpened, err := cfg.NewManager(ctx, Options{})
	if err != nil {
		t.Fatalf("cfg.NewManager(config-opened backend): %v", err)
	}
	if mgrOpened.opts.UploadConcurrency != DefaultUploadConcurrency {
		t.Fatalf("config-opened UploadConcurrency = %d, want %d", mgrOpened.opts.UploadConcurrency, DefaultUploadConcurrency)
	}
}
