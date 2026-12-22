package objstore_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"treedb.dev/objstore"
)

func TestProviderConfigValidate(t *testing.T) {
	valid := objstore.S3CompatConfig{
		EndpointURL:     "https://s3.us-east-1.amazonaws.com",
		Bucket:          "my-bucket",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA_TEST",
		SecretAccessKey: "SECRET_TEST",
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*objstore.S3CompatConfig)
	}{
		{"empty endpoint", func(c *objstore.S3CompatConfig) { c.EndpointURL = "" }},
		{"whitespace endpoint", func(c *objstore.S3CompatConfig) { c.EndpointURL = "   " }},
		{"invalid scheme ftp", func(c *objstore.S3CompatConfig) { c.EndpointURL = "ftp://s3.example.com" }},
		{"invalid scheme s3", func(c *objstore.S3CompatConfig) { c.EndpointURL = "s3://my-bucket" }},
		{"missing host", func(c *objstore.S3CompatConfig) { c.EndpointURL = "https:///my-bucket" }},
		{"endpoint with query string", func(c *objstore.S3CompatConfig) { c.EndpointURL = "https://s3.us-east-1.amazonaws.com?foo=bar" }},
		{"endpoint with bare query", func(c *objstore.S3CompatConfig) { c.EndpointURL = "https://s3.us-east-1.amazonaws.com?" }},
		{"endpoint with fragment", func(c *objstore.S3CompatConfig) { c.EndpointURL = "https://s3.us-east-1.amazonaws.com#frag" }},
		{"empty bucket", func(c *objstore.S3CompatConfig) { c.Bucket = "" }},
		{"bucket with slash", func(c *objstore.S3CompatConfig) { c.Bucket = "a/b" }},
		{"bucket dotdot", func(c *objstore.S3CompatConfig) { c.Bucket = ".." }},
		{"empty region", func(c *objstore.S3CompatConfig) { c.Region = "" }},
		{"empty access key", func(c *objstore.S3CompatConfig) { c.AccessKeyID = "" }},
		{"empty secret key", func(c *objstore.S3CompatConfig) { c.SecretAccessKey = "" }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
			if _, err := objstore.NewS3CompatBackend(cfg); err == nil {
				t.Fatalf("expected NewS3CompatBackend error for %s, got nil", tc.name)
			}
		})
	}
}

func TestNewS3Backend_URLConstruction(t *testing.T) {
	b, err := objstore.NewS3Backend("us-east-1", "my-bucket", "AKIA", "SECRET")
	if err != nil {
		t.Fatalf("NewS3Backend virtual-host: %v", err)
	}
	if want := "https://my-bucket.s3.us-east-1.amazonaws.com"; b.BaseURL != want {
		t.Fatalf("virtual-host BaseURL = %q, want %q", b.BaseURL, want)
	}

	bPath, err := objstore.NewS3Backend("us-west-2", "my-bucket", "AKIA", "SECRET", objstore.WithUsePathStyle(true))
	if err != nil {
		t.Fatalf("NewS3Backend path-style: %v", err)
	}
	if want := "https://s3.us-west-2.amazonaws.com/my-bucket"; bPath.BaseURL != want {
		t.Fatalf("path-style BaseURL = %q, want %q", bPath.BaseURL, want)
	}

	bCustomPort, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "http://s3.local:9000",
		Bucket:          "demo",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend custom port virtual-host: %v", err)
	}
	if want := "http://demo.s3.local:9000"; bCustomPort.BaseURL != want {
		t.Fatalf("custom port virtual-host BaseURL = %q, want %q", bCustomPort.BaseURL, want)
	}

	bNoDupHost, err := objstore.NewS3Backend(
		"us-east-1",
		"my-bucket",
		"AKIA",
		"SECRET",
		objstore.WithEndpointURL("https://my-bucket.s3.us-east-1.amazonaws.com/"),
	)
	if err != nil {
		t.Fatalf("NewS3Backend already-prefixed host: %v", err)
	}
	if want := "https://my-bucket.s3.us-east-1.amazonaws.com"; bNoDupHost.BaseURL != want {
		t.Fatalf("already-prefixed host BaseURL = %q, want %q", bNoDupHost.BaseURL, want)
	}

	// A bucket literally named "s3" must not mistake service hostnames like
	// "s3.us-east-1.amazonaws.com" or "s3.amazonaws.com" for virtual-host URLs.
	bNamedS3, err := objstore.NewS3Backend("us-east-1", "s3", "AKIA", "SECRET")
	if err != nil {
		t.Fatalf("NewS3Backend bucket named s3: %v", err)
	}
	if want := "https://s3.s3.us-east-1.amazonaws.com"; bNamedS3.BaseURL != want {
		t.Fatalf("bucket named s3 BaseURL = %q, want %q", bNamedS3.BaseURL, want)
	}

	bNamedS3Global, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://s3.amazonaws.com",
		Bucket:          "s3",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend bucket named s3 on s3.amazonaws.com: %v", err)
	}
	if want := "https://s3.s3.amazonaws.com"; bNamedS3Global.BaseURL != want {
		t.Fatalf("bucket named s3 global BaseURL = %q, want %q", bNamedS3Global.BaseURL, want)
	}

	bNamedS3Prefixed, err := objstore.NewS3Backend(
		"us-east-1",
		"s3",
		"AKIA",
		"SECRET",
		objstore.WithEndpointURL("https://s3.s3.us-east-1.amazonaws.com"),
	)
	if err != nil {
		t.Fatalf("NewS3Backend bucket named s3 already prefixed: %v", err)
	}
	if want := "https://s3.s3.us-east-1.amazonaws.com"; bNamedS3Prefixed.BaseURL != want {
		t.Fatalf("bucket named s3 already prefixed BaseURL = %q, want %q", bNamedS3Prefixed.BaseURL, want)
	}

	// Short custom host where bucket label leaves only one domain label must not
	// be mistaken for an already-prefixed virtual-host bucket.
	bShortHost, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "http://s3.local:9000",
		Bucket:          "s3",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend bucket named s3 on s3.local: %v", err)
	}
	if want := "http://s3.s3.local:9000"; bShortHost.BaseURL != want {
		t.Fatalf("bucket named s3 on s3.local BaseURL = %q, want %q", bShortHost.BaseURL, want)
	}

	// Path-style bucket names must be escaped at most once (no %2520 double escaping).
	bSpacePath, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "http://127.0.0.1:9000",
		Bucket:          "my bucket",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend path-style bucket with space: %v", err)
	}
	if want := "http://127.0.0.1:9000/my%20bucket"; bSpacePath.BaseURL != want {
		t.Fatalf("path-style bucket with space BaseURL = %q, want %q", bSpacePath.BaseURL, want)
	}
	if strings.Contains(bSpacePath.BaseURL, "%2520") {
		t.Fatalf("path-style bucket URL was double-escaped: %q", bSpacePath.BaseURL)
	}

	// Path-style mode with an already-prefixed virtual-host bucket endpoint must
	// preserve the endpoint instead of appending /<bucket>.
	bVHostInPathStyle, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://demo.s3.us-east-1.amazonaws.com",
		Bucket:          "demo",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend virtual-host endpoint in path-style mode: %v", err)
	}
	if want := "https://demo.s3.us-east-1.amazonaws.com"; bVHostInPathStyle.BaseURL != want {
		t.Fatalf("virtual-host endpoint in path-style mode BaseURL = %q, want %q", bVHostInPathStyle.BaseURL, want)
	}

	// GCS XML API service host must not be mistaken for a bucket named "storage".
	bGCSStorage, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://storage.googleapis.com",
		Bucket:          "storage",
		Region:          "auto",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend GCS bucket named storage: %v", err)
	}
	if want := "https://storage.storage.googleapis.com"; bGCSStorage.BaseURL != want {
		t.Fatalf("GCS bucket named storage BaseURL = %q, want %q", bGCSStorage.BaseURL, want)
	}

	// Custom endpoints must never be guessed as already bucket-prefixed even
	// when the first host label matches the bucket name.
	bMinioPath, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://minio.example.com",
		Bucket:          "minio",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend minio.example.com path-style: %v", err)
	}
	if want := "https://minio.example.com/minio"; bMinioPath.BaseURL != want {
		t.Fatalf("minio.example.com path-style BaseURL = %q, want %q", bMinioPath.BaseURL, want)
	}

	bMinioVHost, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://minio.example.com",
		Bucket:          "minio",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend minio.example.com virtual-host: %v", err)
	}
	if want := "https://minio.minio.example.com"; bMinioVHost.BaseURL != want {
		t.Fatalf("minio.example.com virtual-host BaseURL = %q, want %q", bMinioVHost.BaseURL, want)
	}

	// A recognized cloud virtual-host hostname with a non-empty arbitrary path
	// must not be treated as already bucket-qualified without applying rules.
	bVHostWithPath, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://demo.s3.us-east-1.amazonaws.com/prefix",
		Bucket:          "demo",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend virtual-host with path in path-style mode: %v", err)
	}
	if want := "https://demo.s3.us-east-1.amazonaws.com/prefix/demo"; bVHostWithPath.BaseURL != want {
		t.Fatalf("virtual-host with path BaseURL = %q, want %q", bVHostWithPath.BaseURL, want)
	}

	bVHostWithPathVH, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://demo.s3.us-east-1.amazonaws.com/prefix",
		Bucket:          "demo",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend virtual-host with path: %v", err)
	}
	if want := "https://demo.demo.s3.us-east-1.amazonaws.com/prefix"; bVHostWithPathVH.BaseURL != want {
		t.Fatalf("virtual-host with path (vhost mode) BaseURL = %q, want %q", bVHostWithPathVH.BaseURL, want)
	}

	// Custom service path prefix matching the bucket name must not be mistaken
	// for an already bucket-qualified endpoint in either addressing mode.
	bCustomPrefixPath, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://gateway.example.com/storage",
		Bucket:          "storage",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend custom service path prefix (path-style): %v", err)
	}
	if want := "https://gateway.example.com/storage/storage"; bCustomPrefixPath.BaseURL != want {
		t.Fatalf("custom service path prefix (path-style) BaseURL = %q, want %q", bCustomPrefixPath.BaseURL, want)
	}

	bCustomPrefixVH, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://gateway.example.com/storage",
		Bucket:          "storage",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend custom service path prefix (vhost): %v", err)
	}
	if want := "https://storage.gateway.example.com/storage"; bCustomPrefixVH.BaseURL != want {
		t.Fatalf("custom service path prefix (vhost) BaseURL = %q, want %q", bCustomPrefixVH.BaseURL, want)
	}

	// Multi-segment path ending in the bucket name on a recognized cloud host
	// must not be mistaken for a bucket-only endpoint.
	bMultiSegCloudPath, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://s3.us-east-1.amazonaws.com/prefix/demo",
		Bucket:          "demo",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend multi-segment cloud path (path-style): %v", err)
	}
	if want := "https://s3.us-east-1.amazonaws.com/prefix/demo/demo"; bMultiSegCloudPath.BaseURL != want {
		t.Fatalf("multi-segment cloud path (path-style) BaseURL = %q, want %q", bMultiSegCloudPath.BaseURL, want)
	}

	bMultiSegCloudVH, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     "https://s3.us-east-1.amazonaws.com/prefix/demo",
		Bucket:          "demo",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    false,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend multi-segment cloud path (vhost): %v", err)
	}
	if want := "https://demo.s3.us-east-1.amazonaws.com/prefix/demo"; bMultiSegCloudVH.BaseURL != want {
		t.Fatalf("multi-segment cloud path (vhost) BaseURL = %q, want %q", bMultiSegCloudVH.BaseURL, want)
	}

	// Recognized cloud service host with path equal to "/<bucket>" remains
	// treated as already bucket-qualified in both addressing modes.
	for _, pathStyle := range []bool{true, false} {
		bR2Qualified, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
			EndpointURL:     "https://acct123.r2.cloudflarestorage.com/my-bucket",
			Bucket:          "my-bucket",
			Region:          "auto",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    pathStyle,
		})
		if err != nil {
			t.Fatalf("NewS3CompatBackend R2 qualified path (pathStyle=%v): %v", pathStyle, err)
		}
		if want := "https://acct123.r2.cloudflarestorage.com/my-bucket"; bR2Qualified.BaseURL != want {
			t.Fatalf("R2 qualified path (pathStyle=%v) BaseURL = %q, want %q", pathStyle, bR2Qualified.BaseURL, want)
		}
	}

	// WithRegion option must affect both the derived default AWS endpoint URL
	// and the SigV4 signing scope.
	fixed := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	var gotAuth string
	var gotHost string
	customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotAuth = req.Header.Get("Authorization")
		gotHost = req.URL.Host
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Length": {"0"}, "Etag": {`"abc"`}},
			Body:       http.NoBody,
		}, nil
	})
	bWithRegion, err := objstore.NewS3Backend(
		"us-east-1",
		"my-bucket",
		"AKIA",
		"SECRET",
		objstore.WithRegion("us-west-2"),
		objstore.WithHTTPClient(&http.Client{Transport: customRT}),
		objstore.WithNow(func() time.Time { return fixed }),
	)
	if err != nil {
		t.Fatalf("NewS3Backend WithRegion override: %v", err)
	}
	if want := "https://my-bucket.s3.us-west-2.amazonaws.com"; bWithRegion.BaseURL != want {
		t.Fatalf("WithRegion override BaseURL = %q, want %q", bWithRegion.BaseURL, want)
	}
	if _, err := bWithRegion.Stat(context.Background(), "hello.bin"); err != nil {
		t.Fatalf("WithRegion override Stat: %v", err)
	}
	if wantHost := "my-bucket.s3.us-west-2.amazonaws.com"; gotHost != wantHost {
		t.Fatalf("WithRegion override Host = %q, want %q", gotHost, wantHost)
	}
	if wantScope := "Credential=AKIA/20260203/us-west-2/s3/aws4_request"; !strings.Contains(gotAuth, wantScope) {
		t.Fatalf("WithRegion override Authorization = %q, want substring %q", gotAuth, wantScope)
	}

	bEmptyRegionWithOpt, err := objstore.NewS3Backend(
		"",
		"my-bucket",
		"AKIA",
		"SECRET",
		objstore.WithRegion("eu-west-1"),
	)
	if err != nil {
		t.Fatalf("NewS3Backend empty region with WithRegion: %v", err)
	}
	if want := "https://my-bucket.s3.eu-west-1.amazonaws.com"; bEmptyRegionWithOpt.BaseURL != want {
		t.Fatalf("empty region with WithRegion BaseURL = %q, want %q", bEmptyRegionWithOpt.BaseURL, want)
	}

	bRegionAndEndpoint, err := objstore.NewS3Backend(
		"us-east-1",
		"my-bucket",
		"AKIA",
		"SECRET",
		objstore.WithRegion("eu-west-1"),
		objstore.WithEndpointURL("https://s3.ap-south-1.amazonaws.com"),
	)
	if err != nil {
		t.Fatalf("NewS3Backend WithRegion and WithEndpointURL: %v", err)
	}
	if want := "https://my-bucket.s3.ap-south-1.amazonaws.com"; bRegionAndEndpoint.BaseURL != want {
		t.Fatalf("WithRegion and WithEndpointURL BaseURL = %q, want %q", bRegionAndEndpoint.BaseURL, want)
	}
}

func TestNewR2Backend_URLConstructionAndErrors(t *testing.T) {
	for _, bad := range []string{"", "   ", "acct 1", "acct/1", "acct\\1", "acct?x", "acct#f", "user@acct", "acct:443", "acct.sub"} {
		if _, err := objstore.NewR2Backend(bad, "my-bucket", "AKIA", "SECRET"); err == nil {
			t.Fatalf("expected error for invalid R2 accountID %q", bad)
		}
	}

	b, err := objstore.NewR2Backend("acct123", "my-bucket", "AKIA", "SECRET")
	if err != nil {
		t.Fatalf("NewR2Backend: %v", err)
	}
	if want := "https://acct123.r2.cloudflarestorage.com/my-bucket"; b.BaseURL != want {
		t.Fatalf("R2 BaseURL = %q, want %q", b.BaseURL, want)
	}

	bVHost, err := objstore.NewR2Backend("acct123", "my-bucket", "AKIA", "SECRET", objstore.WithUsePathStyle(false))
	if err != nil {
		t.Fatalf("NewR2Backend virtual-host: %v", err)
	}
	if want := "https://my-bucket.acct123.r2.cloudflarestorage.com"; bVHost.BaseURL != want {
		t.Fatalf("R2 virtual-host BaseURL = %q, want %q", bVHost.BaseURL, want)
	}

	// R2 service host with a bucket matching the account ID must not be mistaken
	// for an already-prefixed virtual-host bucket endpoint.
	bR2MatchAcct, err := objstore.NewR2Backend("acct123", "acct123", "AKIA", "SECRET", objstore.WithUsePathStyle(false))
	if err != nil {
		t.Fatalf("NewR2Backend matching account/bucket: %v", err)
	}
	if want := "https://acct123.acct123.r2.cloudflarestorage.com"; bR2MatchAcct.BaseURL != want {
		t.Fatalf("R2 matching account/bucket BaseURL = %q, want %q", bR2MatchAcct.BaseURL, want)
	}

	// R2 path-style bucket with spaces must not be double-escaped.
	bR2Space, err := objstore.NewR2Backend("acct123", "my bucket", "AKIA", "SECRET")
	if err != nil {
		t.Fatalf("NewR2Backend bucket with space: %v", err)
	}
	if want := "https://acct123.r2.cloudflarestorage.com/my%20bucket"; bR2Space.BaseURL != want {
		t.Fatalf("R2 bucket with space BaseURL = %q, want %q", bR2Space.BaseURL, want)
	}

	fixed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var gotAuth string
	customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotAuth = req.Header.Get("Authorization")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Length": {"0"}, "Etag": {`"abc"`}},
			Body:       http.NoBody,
		}, nil
	})
	bSign, err := objstore.NewR2Backend(
		"acct123",
		"my-bucket",
		"R2_ACCESS",
		"R2_SECRET",
		objstore.WithHTTPClient(&http.Client{Transport: customRT}),
		objstore.WithNow(func() time.Time { return fixed }),
		objstore.WithSessionToken("tok-r2"),
	)
	if err != nil {
		t.Fatalf("NewR2Backend with options: %v", err)
	}
	if _, err := bSign.Stat(context.Background(), "hello.bin"); err != nil {
		t.Fatalf("Stat: %v", err)
	}
	wantScope := "Credential=R2_ACCESS/20260102/auto/s3/aws4_request"
	if !strings.Contains(gotAuth, wantScope) {
		t.Fatalf("R2 Authorization = %q, want substring %q", gotAuth, wantScope)
	}
}

func TestProvider_SigV4HeadersAndCustomHTTPClient(t *testing.T) {
	fixed := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	payload := []byte("treedb-provider-sigv4-payload")
	etag := `"etag-provider-1"`
	var gotAuths []string
	var customRTCalls int
	stored := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Amz-Date") != "20260615T120000Z" {
			http.Error(w, "bad X-Amz-Date", http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Amz-Content-Sha256") == "" {
			http.Error(w, "missing X-Amz-Content-Sha256", http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Amz-Security-Token") != "sts-session-token" {
			http.Error(w, "missing X-Amz-Security-Token", http.StatusForbidden)
			return
		}
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIA_PROV/20260615/us-west-2/s3/aws4_request,") {
			http.Error(w, "bad Authorization: "+auth, http.StatusForbidden)
			return
		}
		gotAuths = append(gotAuths, auth)

		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		switch r.Method {
		case http.MethodPut:
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			stored[key] = buf.Bytes()
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			data, ok := stored[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if r.URL.Query().Get("list-type") == "2" {
				w.Header().Set("Content-Type", "application/xml")
				_, _ = fmt.Fprintf(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag></Contents></ListBucketResult>`, key, len(payload), etag)
				return
			}
			data, ok := stored[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Header.Get("Range") == "bytes=0-5" {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-5/%d", len(data)))
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data[:6])
				return
			}
			w.Header().Set("ETag", etag)
			_, _ = w.Write(data)
		case http.MethodDelete:
			delete(stored, key)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	baseRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		customRTCalls++
		return http.DefaultTransport.RoundTrip(req)
	})
	callerClient := &http.Client{
		Transport: baseRT,
		Timeout:   15 * time.Second,
	}
	b, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     srv.URL,
		Bucket:          "test-bucket",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_PROV",
		SecretAccessKey: "SECRET_PROV",
		SessionToken:    "sts-session-token",
		UsePathStyle:    true,
		HTTPClient:      callerClient,
		Now:             func() time.Time { return fixed },
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend: %v", err)
	}
	// Caller's client must not be mutated.
	if _, ok := callerClient.Transport.(*objstore.SigV4Transport); ok {
		t.Fatal("caller http.Client.Transport was mutated")
	}
	if callerClient.CheckRedirect != nil {
		t.Fatal("caller http.Client.CheckRedirect was mutated")
	}

	ctx := context.Background()
	const key = "prefix/obj.bin"
	if err := b.Put(ctx, key, payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := b.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if meta.Size != int64(len(payload)) || meta.ETag != etag {
		t.Fatalf("Stat meta = %+v, want size=%d etag=%q", meta, len(payload), etag)
	}
	rr, err := b.GetRangeVerified(ctx, key, 0, 6, meta.Size, meta.ETag)
	if err != nil {
		t.Fatalf("GetRangeVerified: %v", err)
	}
	if !bytes.Equal(rr.Data, payload[:6]) {
		t.Fatalf("GetRangeVerified data = %q, want %q", rr.Data, payload[:6])
	}
	page, err := b.List(ctx, "prefix/", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Objects) == 0 {
		t.Fatal("List returned 0 objects")
	}
	if err := b.Delete(ctx, key); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if customRTCalls != 5 {
		t.Fatalf("customRTCalls = %d, want 5", customRTCalls)
	}
	if len(gotAuths) != 5 {
		t.Fatalf("signed request count = %d, want 5", len(gotAuths))
	}
}

func TestProviderLiveSmoke(t *testing.T) {
	if os.Getenv("TREEDB_OBJSTORE_LIVE_TEST") != "1" {
		t.Skip("skipping live object-store smoke test; set TREEDB_OBJSTORE_LIVE_TEST=1 to enable")
	}
	endpoint := strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_ENDPOINT"))
	bucket := strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_BUCKET"))
	region := strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_REGION"))
	accessKey := strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_ACCESS_KEY_ID"))
	secretKey := strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_SECRET_ACCESS_KEY"))
	sessionToken := strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_SESSION_TOKEN"))
	pathStyleEnv := strings.ToLower(strings.TrimSpace(os.Getenv("TREEDB_OBJSTORE_PATH_STYLE")))
	usePathStyle := pathStyleEnv == "1" || pathStyleEnv == "true"

	if endpoint == "" || bucket == "" || region == "" || accessKey == "" || secretKey == "" {
		t.Fatal("TREEDB_OBJSTORE_LIVE_TEST=1 requires TREEDB_OBJSTORE_ENDPOINT, TREEDB_OBJSTORE_BUCKET, TREEDB_OBJSTORE_REGION, TREEDB_OBJSTORE_ACCESS_KEY_ID, and TREEDB_OBJSTORE_SECRET_ACCESS_KEY")
	}

	b, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
		EndpointURL:     endpoint,
		Bucket:          bucket,
		Region:          region,
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
		UsePathStyle:    usePathStyle,
	})
	if err != nil {
		t.Fatalf("NewS3CompatBackend: %v", err)
	}

	ctx := context.Background()
	prefix := fmt.Sprintf("treedb-live-smoke/%d/", time.Now().UTC().UnixNano())
	key := prefix + "probe.bin"
	payload := []byte("treedb-objstore-live-smoke-payload")

	t.Cleanup(func() {
		if err := b.Delete(context.Background(), key); err != nil {
			t.Errorf("cleanup Delete(%q): %v", key, err)
		}
	})

	if err := b.Put(ctx, key, payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
	meta, err := b.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(%q): %v", key, err)
	}
	if meta.Size != int64(len(payload)) {
		t.Fatalf("Stat size = %d, want %d", meta.Size, len(payload))
	}
	rr, err := b.GetRangeVerified(ctx, key, 0, 12, meta.Size, meta.ETag)
	if err != nil {
		t.Fatalf("GetRangeVerified(%q): %v", key, err)
	}
	if !bytes.Equal(rr.Data, payload[:12]) {
		t.Fatalf("GetRangeVerified data = %q, want %q", rr.Data, payload[:12])
	}
	page, err := b.List(ctx, prefix, "", 100)
	if err != nil {
		t.Fatalf("List(%q): %v", prefix, err)
	}
	found := false
	for _, obj := range page.Objects {
		if obj.Key == key {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("List(%q) did not include %q (got %d objects)", prefix, key, len(page.Objects))
	}
	if err := b.Delete(ctx, key); err != nil {
		t.Fatalf("Delete(%q): %v", key, err)
	}
}
