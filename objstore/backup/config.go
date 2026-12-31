// Package backup provides a portable object-storage backup configuration and
// non-blocking incremental snapshot/GC scheduler on top of treedb.dev/objstore
// and treedb.dev/objstore/meter.
package backup

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/objstore/meter"
)

// Supported object-storage providers and default configuration values.
const (
	ProviderS3     = "s3"
	ProviderR2     = "r2"
	ProviderMinIO  = "minio"
	ProviderGCS    = "gcs"
	ProviderCustom = "custom"

	DefaultProvider            = ProviderS3
	DefaultS3Region            = "us-west-2"
	DefaultAutoRegion          = "auto"
	DefaultAccessKeyIDEnv      = "TREEDB_S3_ACCESS_KEY_ID"
	DefaultSecretAccessKeyEnv  = "TREEDB_S3_SECRET_ACCESS_KEY"
	DefaultBackupInterval      = "1h"
	DefaultKeepRecentSnapshots = 3
	DefaultMinObjectAge        = 24 * time.Hour
	DefaultUploadConcurrency   = objstore.DefaultPublishConcurrency
)

// Config configures an S3-compatible object-storage backup backend and
// scheduler. Only environment variable names are stored here; raw credentials
// are never persisted in config structs or files.
type Config struct {
	Enabled             bool   `json:"enabled,omitempty" toml:"enabled,omitempty"`
	Provider            string `json:"provider,omitempty" toml:"provider,omitempty"`
	Bucket              string `json:"bucket,omitempty" toml:"bucket,omitempty"`
	Region              string `json:"region,omitempty" toml:"region,omitempty"`
	AccountID           string `json:"account_id,omitempty" toml:"account_id,omitempty"`
	EndpointURL         string `json:"endpoint_url,omitempty" toml:"endpoint_url,omitempty"`
	Prefix              string `json:"prefix,omitempty" toml:"prefix,omitempty"`
	UsePathStyle        bool   `json:"use_path_style,omitempty" toml:"use_path_style,omitempty"`
	AccessKeyIDEnv      string `json:"access_key_id_env,omitempty" toml:"access_key_id_env,omitempty"`
	SecretAccessKeyEnv  string `json:"secret_access_key_env,omitempty" toml:"secret_access_key_env,omitempty"`
	SessionTokenEnv     string `json:"session_token_env,omitempty" toml:"session_token_env,omitempty"`
	BackupInterval      string `json:"backup_interval,omitempty" toml:"backup_interval,omitempty"`
	KeepRecentSnapshots int    `json:"keep_recent_snapshots,omitempty" toml:"keep_recent_snapshots,omitempty"`
	DisableGC           bool   `json:"disable_gc,omitempty" toml:"disable_gc,omitempty"`
	MinObjectAge        string `json:"min_object_age,omitempty" toml:"min_object_age,omitempty"`
	VerifyPriorObjects  bool   `json:"verify_prior_objects,omitempty" toml:"verify_prior_objects,omitempty"`
	MaxTargetsPerRun    int    `json:"max_targets_per_run,omitempty" toml:"max_targets_per_run,omitempty"`
	StagingDir          string `json:"staging_dir,omitempty" toml:"staging_dir,omitempty"`
	StagingMaxBytes     int64  `json:"staging_max_bytes,omitempty" toml:"staging_max_bytes,omitempty"`
	UploadConcurrency   int    `json:"upload_concurrency,omitempty" toml:"upload_concurrency,omitempty"`
}

// EffectiveProvider returns the normalized provider name (default "s3").
func (c *Config) EffectiveProvider() string {
	if c == nil {
		return DefaultProvider
	}
	p := strings.ToLower(strings.TrimSpace(c.Provider))
	if p == "" {
		return DefaultProvider
	}
	return p
}

// EffectiveRegion returns the configured region or provider default
// ("us-west-2" for s3, "auto" for r2/gcs).
func (c *Config) EffectiveRegion() string {
	if c != nil {
		if r := strings.TrimSpace(c.Region); r != "" {
			return r
		}
	}
	switch c.EffectiveProvider() {
	case ProviderS3:
		return DefaultS3Region
	case ProviderR2, ProviderGCS:
		return DefaultAutoRegion
	default:
		return ""
	}
}

// EffectiveEndpointURL returns EndpointURL when set, or derives the Cloudflare
// R2 endpoint from AccountID when provider is "r2".
func (c *Config) EffectiveEndpointURL() string {
	if c == nil {
		return ""
	}
	if ep := strings.TrimSpace(c.EndpointURL); ep != "" {
		return ep
	}
	if c.EffectiveProvider() == ProviderR2 {
		if acct := strings.TrimSpace(c.AccountID); acct != "" {
			return fmt.Sprintf("https://%s.r2.cloudflarestorage.com", acct)
		}
	}
	return ""
}

// EffectivePrefix returns the trimmed object key prefix (default "").
func (c *Config) EffectivePrefix() string {
	if c == nil {
		return ""
	}
	return strings.TrimSpace(c.Prefix)
}

// EffectiveAccessKeyIDEnv returns the env var name holding the access key ID.
func (c *Config) EffectiveAccessKeyIDEnv() string {
	if c == nil {
		return DefaultAccessKeyIDEnv
	}
	if v := strings.TrimSpace(c.AccessKeyIDEnv); v != "" {
		return v
	}
	return DefaultAccessKeyIDEnv
}

// EffectiveSecretAccessKeyEnv returns the env var name holding the secret access key.
func (c *Config) EffectiveSecretAccessKeyEnv() string {
	if c == nil {
		return DefaultSecretAccessKeyEnv
	}
	if v := strings.TrimSpace(c.SecretAccessKeyEnv); v != "" {
		return v
	}
	return DefaultSecretAccessKeyEnv
}

// EffectiveSessionTokenEnv returns the optional env var name holding a session token.
func (c *Config) EffectiveSessionTokenEnv() string {
	if c == nil {
		return ""
	}
	return strings.TrimSpace(c.SessionTokenEnv)
}

// EffectiveBackupInterval parses BackupInterval (default 1h when empty).
func (c *Config) EffectiveBackupInterval() (time.Duration, error) {
	if c == nil || strings.TrimSpace(c.BackupInterval) == "" {
		return time.Hour, nil
	}
	return ParseExtendedDuration(c.BackupInterval)
}

// EffectiveKeepRecentSnapshots returns 0 when DisableGC is true,
// DefaultKeepRecentSnapshots (3) when KeepRecentSnapshots <= 0, or
// KeepRecentSnapshots otherwise.
func (c *Config) EffectiveKeepRecentSnapshots() int {
	if c != nil && c.DisableGC {
		return 0
	}
	if c == nil || c.KeepRecentSnapshots <= 0 {
		return DefaultKeepRecentSnapshots
	}
	return c.KeepRecentSnapshots
}

// EffectiveMinObjectAge parses MinObjectAge (default 24h when empty).
func (c *Config) EffectiveMinObjectAge() (time.Duration, error) {
	if c == nil || strings.TrimSpace(c.MinObjectAge) == "" {
		return 24 * time.Hour, nil
	}
	return ParseExtendedDuration(c.MinObjectAge)
}

// EffectiveVerifyPriorObjects reports whether prior uploaded objects should be
// Stat-verified before skipping upload.
func (c *Config) EffectiveVerifyPriorObjects() bool {
	return c != nil && c.VerifyPriorObjects
}

// EffectiveMaxTargetsPerRun returns the per-run target cap (0 means unlimited).
func (c *Config) EffectiveMaxTargetsPerRun() int {
	if c == nil || c.MaxTargetsPerRun <= 0 {
		return 0
	}
	return c.MaxTargetsPerRun
}

// EffectiveStagingDir returns the trimmed dedicated snapshot staging directory.
func (c *Config) EffectiveStagingDir() string {
	if c == nil {
		return ""
	}
	return strings.TrimSpace(c.StagingDir)
}

// EffectiveStagingMaxBytes returns the per-snapshot staging byte budget (0 means unbounded).
func (c *Config) EffectiveStagingMaxBytes() int64 {
	if c == nil || c.StagingMaxBytes <= 0 {
		return 0
	}
	return c.StagingMaxBytes
}

// EffectiveUploadConcurrency returns the upload worker count (default DefaultUploadConcurrency).
func (c *Config) EffectiveUploadConcurrency() int {
	if c == nil || c.UploadConcurrency <= 0 {
		return DefaultUploadConcurrency
	}
	return c.UploadConcurrency
}

// ParseExtendedDuration parses a strictly positive duration string supporting
// standard Go time.ParseDuration syntax plus day ("d"/"D") and week ("w"/"W")
// units. Empty, zero, negative, NaN, infinite, overflowing, or malformed inputs
// return an error.
func ParseExtendedDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("invalid duration %q: must be non-empty", raw)
	}
	last := s[len(s)-1]
	var unit time.Duration
	switch last {
	case 'd', 'D':
		unit = 24 * time.Hour
	case 'w', 'W':
		unit = 7 * 24 * time.Hour
	}
	if unit > 0 {
		numStr := s[:len(s)-1]
		if numStr == "" || strings.TrimSpace(numStr) != numStr || strings.ContainsAny(numStr, "xXpP_") {
			return 0, fmt.Errorf("invalid duration %q", raw)
		}
		val, err := strconv.ParseFloat(numStr, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q: %w", raw, err)
		}
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, fmt.Errorf("invalid duration %q: must be finite", raw)
		}
		if val <= 0 {
			return 0, fmt.Errorf("duration %q must be > 0", raw)
		}
		ns := val * float64(unit)
		// float64(math.MaxInt64) rounds up to 0x1p63, so reject ns >= 0x1p63
		// to prevent int64 wraparound to negative durations.
		if math.IsNaN(ns) || math.IsInf(ns, 0) || ns >= 0x1p63 {
			return 0, fmt.Errorf("duration %q overflows time.Duration", raw)
		}
		d := time.Duration(ns)
		if d <= 0 {
			return 0, fmt.Errorf("duration %q must be > 0", raw)
		}
		return d, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("duration %q must be > 0", raw)
	}
	return d, nil
}

// Validate checks Config when Enabled is true. Nil or disabled configs return
// nil so partial/staged configurations can be loaded safely.
func (c *Config) Validate() error {
	if c == nil || !c.Enabled {
		return nil
	}
	provider := c.EffectiveProvider()
	switch provider {
	case ProviderS3, ProviderR2, ProviderMinIO, ProviderGCS, ProviderCustom:
	default:
		return fmt.Errorf("backup.provider: unsupported provider %q (supported: \"s3\", \"r2\", \"minio\", \"gcs\", \"custom\")", c.Provider)
	}
	bucket := strings.TrimSpace(c.Bucket)
	if bucket == "" {
		return errors.New("backup.bucket: bucket is required when enabled")
	}
	if strings.Contains(bucket, "/") || strings.Contains(bucket, "\\") || bucket == "." || bucket == ".." {
		return fmt.Errorf("backup.bucket: invalid bucket name %q", c.Bucket)
	}
	endpoint := strings.TrimSpace(c.EndpointURL)
	accountID := strings.TrimSpace(c.AccountID)
	if provider == ProviderR2 && accountID == "" && endpoint == "" {
		return errors.New("backup: r2 provider requires account_id or endpoint_url")
	}
	if (provider == ProviderMinIO || provider == ProviderCustom) && endpoint == "" {
		return fmt.Errorf("backup: %s provider requires endpoint_url", provider)
	}
	if c.EffectiveRegion() == "" {
		return fmt.Errorf("backup.region: region is required for %s provider", provider)
	}
	if endpoint != "" {
		if err := validateEndpointURL(endpoint, "backup.endpoint_url"); err != nil {
			return err
		}
	} else if provider == ProviderR2 {
		if !isValidDNSLabel(accountID) {
			return fmt.Errorf("backup.account_id: must be a valid DNS hostname label when endpoint_url is empty, got %q", c.AccountID)
		}
		if err := validateEndpointURL(c.EffectiveEndpointURL(), "backup.endpoint_url"); err != nil {
			return err
		}
	}
	if c.Prefix != "" {
		if _, err := validateAndNormalizePrefix(c.Prefix); err != nil {
			return fmt.Errorf("backup.prefix: %w", err)
		}
	}
	if _, err := c.EffectiveBackupInterval(); err != nil {
		return fmt.Errorf("backup.backup_interval: %w", err)
	}
	if _, err := c.EffectiveMinObjectAge(); err != nil {
		return fmt.Errorf("backup.min_object_age: %w", err)
	}
	if c.KeepRecentSnapshots < 0 {
		return fmt.Errorf("backup.keep_recent_snapshots: must be >= 0, got %d", c.KeepRecentSnapshots)
	}
	if c.MaxTargetsPerRun < 0 {
		return fmt.Errorf("backup.max_targets_per_run: must be >= 0, got %d", c.MaxTargetsPerRun)
	}
	if c.StagingMaxBytes < 0 {
		return fmt.Errorf("backup.staging_max_bytes: must be >= 0, got %d", c.StagingMaxBytes)
	}
	if c.UploadConcurrency < 0 {
		return fmt.Errorf("backup.upload_concurrency: must be >= 0, got %d", c.UploadConcurrency)
	}
	return nil
}

// ValidateStagingDirAgainstDBDirs verifies that StagingDir (when non-empty) is
// not equal to or nested beneath any directory in dbDirs.
func (c *Config) ValidateStagingDirAgainstDBDirs(dbDirs []string) error {
	if c == nil {
		return nil
	}
	stagingDir := c.EffectiveStagingDir()
	if stagingDir == "" {
		return nil
	}
	return objstore.ValidateStagingRootAgainstDirs(stagingDir, dbDirs)
}

// ResolveCredentials reads object-storage credentials strictly from environment
// variables named by this config. When Enabled is true, it fails closed if the
// required access key ID or secret access key environment variables are empty.
func (c *Config) ResolveCredentials() (accessKeyID, secretAccessKey, sessionToken string, err error) {
	if c == nil || !c.Enabled {
		return "", "", "", nil
	}
	akEnv := c.EffectiveAccessKeyIDEnv()
	skEnv := c.EffectiveSecretAccessKeyEnv()
	stEnv := c.EffectiveSessionTokenEnv()

	accessKeyID = strings.TrimSpace(os.Getenv(akEnv))
	secretAccessKey = strings.TrimSpace(os.Getenv(skEnv))
	if stEnv != "" {
		sessionToken = strings.TrimSpace(os.Getenv(stEnv))
	}

	var missing []string
	if accessKeyID == "" {
		missing = append(missing, akEnv)
	}
	if secretAccessKey == "" {
		missing = append(missing, skEnv)
	}
	if len(missing) > 0 {
		return "", "", "", fmt.Errorf("backup: missing required credential env var(s): %s", strings.Join(missing, ", "))
	}
	return accessKeyID, secretAccessKey, sessionToken, nil
}

// OpenBackend validates Config, resolves credentials from the configured
// environment variable names, and constructs a capability-exact metered
// objstore.Backend via meter.NewProviderMeteredBackend.
//
// Note: Config.Prefix populates meter metadata labels only and does not scope
// backend object keys. Key prefixing is applied by Manager via
// Options.BasePrefix (or automatically via Config.NewManager).
func (c *Config) OpenBackend(ctx context.Context) (objstore.Backend, *meter.MeteredBackend, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	if c == nil || !c.Enabled {
		return nil, nil, errors.New("backup: config is disabled")
	}
	if err := c.Validate(); err != nil {
		return nil, nil, err
	}
	ak, sk, st, err := c.ResolveCredentials()
	if err != nil {
		return nil, nil, err
	}
	prefix, err := validateAndNormalizePrefix(c.Prefix)
	if err != nil {
		return nil, nil, fmt.Errorf("backup.prefix: %w", err)
	}
	return meter.NewProviderMeteredBackend(meter.ProviderOptions{
		Provider:        c.EffectiveProvider(),
		Bucket:          strings.TrimSpace(c.Bucket),
		Region:          c.EffectiveRegion(),
		EndpointURL:     c.EffectiveEndpointURL(),
		AccountID:       strings.TrimSpace(c.AccountID),
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    st,
		UsePathStyle:    c.UsePathStyle,
		Prefix:          prefix,
	})
}

// NewManager validates Config, opens a metered backend via OpenBackend when
// opts.Backend is nil, applies Config settings (including Config.Prefix as
// Options.BasePrefix) to unset fields in opts, and constructs a Manager.
func (c *Config) NewManager(ctx context.Context, opts Options) (*Manager, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if c == nil || !c.Enabled {
		return nil, errors.New("backup: config is disabled")
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	interval, err := c.EffectiveBackupInterval()
	if err != nil {
		return nil, fmt.Errorf("backup.backup_interval: %w", err)
	}
	minAge, err := c.EffectiveMinObjectAge()
	if err != nil {
		return nil, fmt.Errorf("backup.min_object_age: %w", err)
	}
	openedByConfig := false
	if opts.Backend == nil {
		backend, mb, err := c.OpenBackend(ctx)
		if err != nil {
			return nil, err
		}
		opts.Backend = backend
		if opts.Meter == nil {
			opts.Meter = mb
		}
		openedByConfig = true
	}
	if strings.TrimSpace(opts.BasePrefix) == "" {
		opts.BasePrefix = c.EffectivePrefix()
	}
	if opts.Interval == 0 {
		opts.Interval = interval
	}
	if opts.DisableGC || c.DisableGC {
		opts.DisableGC = true
		opts.KeepRecentSnapshots = 0
	} else if opts.KeepRecentSnapshots == 0 {
		opts.KeepRecentSnapshots = c.EffectiveKeepRecentSnapshots()
	}
	if opts.MinObjectAge == 0 {
		opts.MinObjectAge = minAge
	}
	if !opts.VerifyPriorObjects {
		opts.VerifyPriorObjects = c.EffectiveVerifyPriorObjects()
	}
	if opts.MaxTargetsPerRun == 0 {
		opts.MaxTargetsPerRun = c.EffectiveMaxTargetsPerRun()
	}
	if opts.UploadConcurrency == 0 {
		if c.UploadConcurrency > 0 {
			opts.UploadConcurrency = c.UploadConcurrency
		} else if openedByConfig {
			opts.UploadConcurrency = c.EffectiveUploadConcurrency()
		}
	}
	if strings.TrimSpace(opts.StagingRoot) == "" {
		opts.StagingRoot = c.EffectiveStagingDir()
	}
	if opts.StagingMaxBytes == 0 {
		opts.StagingMaxBytes = c.EffectiveStagingMaxBytes()
	}
	return NewManager(opts)
}

func validateEndpointURL(raw, field string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: invalid http or https URL", field)
	}
	if u.User != nil {
		return fmt.Errorf("%s: must not embed credentials (use credential env vars instead)", field)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%s: must be an http or https URL with a host", field)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return fmt.Errorf("%s: must not contain query parameters or fragments", field)
	}
	return nil
}

func isValidDNSLabel(label string) bool {
	if len(label) == 0 || len(label) > 63 {
		return false
	}
	if label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	for i := 0; i < len(label); i++ {
		c := label[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-'
		if !ok {
			return false
		}
	}
	return true
}
