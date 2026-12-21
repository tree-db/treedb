package objstore

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// S3CompatConfig configures zero-dependency S3-compatible object storage
// providers (AWS S3, Cloudflare R2, MinIO, Google Cloud Storage XML/HMAC,
// Latitude.sh Object Storage, and custom S3-compatible endpoints).
type S3CompatConfig struct {
	// EndpointURL is the service or bucket endpoint URL (for example
	// "https://s3.us-east-1.amazonaws.com", "http://127.0.0.1:9000", or
	// "https://<accountID>.r2.cloudflarestorage.com/<bucket>").
	EndpointURL string
	// Bucket is the target bucket name.
	Bucket string
	// Region is the SigV4 signing region (for example "us-east-1" or "auto"
	// for Cloudflare R2).
	Region string
	// AccessKeyID is the S3 access key ID (or HMAC access ID for GCS).
	AccessKeyID string
	// SecretAccessKey is the S3 secret access key (or HMAC secret for GCS).
	SecretAccessKey string
	// SessionToken is optional (used for temporary STS credentials).
	SessionToken string
	// UsePathStyle selects path-style URLs (<endpoint>/<bucket>) instead of
	// virtual-host-style URLs (<bucket>.<endpoint-host>).
	UsePathStyle bool
	// HTTPClient optionally supplies a custom http.Client. It is cloned before
	// wrapping its Transport with SigV4Transport so the caller's client is not
	// mutated.
	HTTPClient *http.Client
	// Now optionally overrides the SigV4 signing clock (UTC). Defaults to
	// time.Now.
	Now func() time.Time
}

// Validate checks that required S3CompatConfig fields are populated and that
// EndpointURL is a valid http/https URL with a host.
func (c S3CompatConfig) Validate() error {
	rawEndpoint := strings.TrimSpace(c.EndpointURL)
	if rawEndpoint == "" {
		return errors.New("objstore: S3CompatConfig EndpointURL is empty")
	}
	u, err := url.Parse(rawEndpoint)
	if err != nil {
		return fmt.Errorf("objstore: invalid S3CompatConfig EndpointURL %q: %w", c.EndpointURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("objstore: invalid S3CompatConfig EndpointURL scheme %q (want http or https)", u.Scheme)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("objstore: S3CompatConfig EndpointURL %q is missing host", c.EndpointURL)
	}
	if u.RawQuery != "" || u.ForceQuery {
		return fmt.Errorf("objstore: S3CompatConfig EndpointURL %q must not contain query parameters", c.EndpointURL)
	}
	if u.Fragment != "" || u.RawFragment != "" {
		return fmt.Errorf("objstore: S3CompatConfig EndpointURL %q must not contain a fragment", c.EndpointURL)
	}
	bucket := strings.TrimSpace(c.Bucket)
	if bucket == "" {
		return errors.New("objstore: S3CompatConfig Bucket is empty")
	}
	if strings.Contains(bucket, "/") || strings.Contains(bucket, "\\") || bucket == "." || bucket == ".." {
		return fmt.Errorf("objstore: invalid S3CompatConfig Bucket %q", c.Bucket)
	}
	sigCfg := SigV4Config{
		AccessKeyID:     c.AccessKeyID,
		SecretAccessKey: c.SecretAccessKey,
		SessionToken:    c.SessionToken,
		Region:          c.Region,
		Service:         "s3",
		Now:             c.Now,
	}
	return sigCfg.Validate()
}

// ProviderOption customizes provider constructors such as NewR2Backend and
// NewS3Backend.
type ProviderOption func(*S3CompatConfig)

// WithEndpointURL overrides the provider's default endpoint URL.
func WithEndpointURL(endpointURL string) ProviderOption {
	return func(cfg *S3CompatConfig) {
		cfg.EndpointURL = endpointURL
	}
}

// WithUsePathStyle toggles path-style (<endpoint>/<bucket>) vs virtual-host
// (<bucket>.<endpoint-host>) URL addressing.
func WithUsePathStyle(usePathStyle bool) ProviderOption {
	return func(cfg *S3CompatConfig) {
		cfg.UsePathStyle = usePathStyle
	}
}

// WithSessionToken sets an optional temporary STS session token.
func WithSessionToken(token string) ProviderOption {
	return func(cfg *S3CompatConfig) {
		cfg.SessionToken = token
	}
}

// WithHTTPClient supplies a custom http.Client for the backend.
func WithHTTPClient(client *http.Client) ProviderOption {
	return func(cfg *S3CompatConfig) {
		cfg.HTTPClient = client
	}
}

// WithNow overrides the SigV4 signing clock (UTC).
func WithNow(now func() time.Time) ProviderOption {
	return func(cfg *S3CompatConfig) {
		cfg.Now = now
	}
}

// WithRegion overrides the SigV4 signing region.
func WithRegion(region string) ProviderOption {
	return func(cfg *S3CompatConfig) {
		cfg.Region = region
	}
}

func resolveS3CompatBaseURL(cfg S3CompatConfig) (string, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.EndpointURL))
	if err != nil {
		return "", fmt.Errorf("objstore: invalid S3CompatConfig EndpointURL %q: %w", cfg.EndpointURL, err)
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	trimmedPath := strings.TrimRight(u.Path, "/")
	host := u.Hostname()
	isBucketHost := trimmedPath == "" && hostHasBucketPrefix(host, bucket)

	if cfg.UsePathStyle {
		// If the caller supplied an endpoint that already targets the bucket
		// (via path suffix or recognized cloud virtual-host prefix with empty
		// path), keep it as-is.
		if isBucketHost ||
			trimmedPath == "/"+bucket || strings.HasSuffix(trimmedPath, "/"+bucket) {
			u.Path = trimmedPath
		} else {
			u.Path = trimmedPath + "/" + bucket
		}
		return strings.TrimRight(u.String(), "/"), nil
	}

	// Virtual-host style: if the endpoint already targets the bucket via a
	// recognized cloud virtual-host prefix (with empty path) or path suffix,
	// keep it as-is to avoid duplicating the bucket.
	if isBucketHost ||
		trimmedPath == "/"+bucket || strings.HasSuffix(trimmedPath, "/"+bucket) {
		u.Path = trimmedPath
		return strings.TrimRight(u.String(), "/"), nil
	}

	if port := u.Port(); port != "" {
		u.Host = bucket + "." + host + ":" + port
	} else {
		u.Host = bucket + "." + host
	}
	u.Path = trimmedPath
	return strings.TrimRight(u.String(), "/"), nil
}

// hostHasBucketPrefix reports whether host is already a recognized cloud
// virtual-host bucket endpoint ("<bucket>." followed by a known S3-compatible
// service host such as "s3.amazonaws.com", "s3.<region>.amazonaws.com",
// "s3.dualstack.<region>.amazonaws.com", "<account>.r2.cloudflarestorage.com",
// or "storage.googleapis.com"). Custom endpoints are never guessed.
func hostHasBucketPrefix(host, bucket string) bool {
	lh := strings.ToLower(host)
	lb := strings.ToLower(bucket)
	prefix := lb + "."
	if !strings.HasPrefix(lh, prefix) {
		return false
	}
	return isS3ServiceHost(lh[len(prefix):])
}

func isS3ServiceHost(lowerHost string) bool {
	if lowerHost == "s3.amazonaws.com" || lowerHost == "storage.googleapis.com" {
		return true
	}
	if strings.HasSuffix(lowerHost, ".r2.cloudflarestorage.com") {
		sub := strings.TrimSuffix(lowerHost, ".r2.cloudflarestorage.com")
		if sub != "" && !strings.Contains(sub, ".") {
			return true
		}
	}
	if !strings.HasSuffix(lowerHost, ".amazonaws.com") {
		return false
	}
	// Strip ".amazonaws.com" and check service-only prefixes:
	// "s3.<region>" or "s3.dualstack.<region>".
	sub := strings.TrimSuffix(lowerHost, ".amazonaws.com")
	parts := strings.Split(sub, ".")
	if len(parts) == 2 && parts[0] == "s3" {
		return true
	}
	if len(parts) == 3 && parts[0] == "s3" && parts[1] == "dualstack" {
		return true
	}
	return false
}

// NewS3CompatBackend constructs a zero-dependency HTTPBackend signed with AWS
// SigV4 for any S3-compatible provider (MinIO, Latitude.sh Object Storage,
// Google Cloud Storage XML/HMAC, or custom endpoints). It reuses
// NewS3SigV4Backend (SigV4Transport + NewHTTPBackend) and rejects cross-origin
// redirects.
func NewS3CompatBackend(cfg S3CompatConfig) (*HTTPBackend, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	baseURL, err := resolveS3CompatBaseURL(cfg)
	if err != nil {
		return nil, err
	}
	sigCfg := SigV4Config{
		AccessKeyID:     cfg.AccessKeyID,
		SecretAccessKey: cfg.SecretAccessKey,
		SessionToken:    cfg.SessionToken,
		Region:          cfg.Region,
		Service:         "s3",
		Now:             cfg.Now,
	}
	return NewS3SigV4Backend(baseURL, sigCfg, cfg.HTTPClient, nil)
}

// NewR2Backend constructs an HTTPBackend configured for Cloudflare R2.
// By default it targets "https://<accountID>.r2.cloudflarestorage.com/<bucket>"
// with SigV4 region "auto" and path-style addressing. Passing
// WithUsePathStyle(false) selects virtual-host style
// "https://<bucket>.<accountID>.r2.cloudflarestorage.com".
func NewR2Backend(accountID, bucket, accessKeyID, secretAccessKey string, opts ...ProviderOption) (*HTTPBackend, error) {
	cfg := S3CompatConfig{
		Bucket:          bucket,
		Region:          "auto",
		AccessKeyID:     accessKeyID,
		SecretAccessKey: secretAccessKey,
		UsePathStyle:    true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if strings.TrimSpace(cfg.EndpointURL) == "" {
		if !isValidR2AccountID(accountID) {
			return nil, fmt.Errorf("objstore: invalid R2 accountID %q", accountID)
		}
		cfg.EndpointURL = fmt.Sprintf("https://%s.r2.cloudflarestorage.com", accountID)
	}
	return NewS3CompatBackend(cfg)
}

func isValidR2AccountID(accountID string) bool {
	if accountID == "" {
		return false
	}
	for i := 0; i < len(accountID); i++ {
		c := accountID[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '-' {
			return false
		}
	}
	return true
}

// NewS3Backend constructs an HTTPBackend configured for AWS S3.
// By default it targets the virtual-host endpoint
// "https://<bucket>.s3.<region>.amazonaws.com" (or path-style
// "https://s3.<region>.amazonaws.com/<bucket>" when WithUsePathStyle(true) is
// passed).
func NewS3Backend(region, bucket, accessKeyID, secretAccessKey string, opts ...ProviderOption) (*HTTPBackend, error) {
	cfg := S3CompatConfig{
		Bucket:          bucket,
		Region:          region,
		AccessKeyID:     accessKeyID,
		SecretAccessKey: secretAccessKey,
		UsePathStyle:    false,
	}
	reg := strings.TrimSpace(region)
	if reg != "" {
		cfg.EndpointURL = fmt.Sprintf("https://s3.%s.amazonaws.com", reg)
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return NewS3CompatBackend(cfg)
}
