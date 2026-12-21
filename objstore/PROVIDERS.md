# S3-Compatible Provider Helpers

Package `objstore` provides zero-dependency constructors for S3-compatible
object storage built on `net/http`, `SigV4Transport`, and `NewHTTPBackend`.
All constructors validate inputs strictly, clone any caller-supplied
`*http.Client`, and refuse cross-origin redirects so signed credentials are
never forwarded to another host.

## Cloudflare R2

`NewR2Backend` defaults to `https://<accountID>.r2.cloudflarestorage.com/<bucket>`
with SigV4 region `"auto"` and path-style addressing.

```go
backend, err := objstore.NewR2Backend(
	os.Getenv("R2_ACCOUNT_ID"),
	os.Getenv("R2_BUCKET"),
	os.Getenv("R2_ACCESS_KEY_ID"),
	os.Getenv("R2_SECRET_ACCESS_KEY"),
)
```

## AWS S3

`NewS3Backend` defaults to virtual-host addressing
(`https://<bucket>.s3.<region>.amazonaws.com`). Pass `WithUsePathStyle(true)`
for path-style (`https://s3.<region>.amazonaws.com/<bucket>`) or
`WithSessionToken(...)` for STS temporary credentials.

```go
backend, err := objstore.NewS3Backend(
	"us-east-1",
	"my-treedb-bucket",
	os.Getenv("AWS_ACCESS_KEY_ID"),
	os.Getenv("AWS_SECRET_ACCESS_KEY"),
	objstore.WithSessionToken(os.Getenv("AWS_SESSION_TOKEN")),
)
```

## AWS S3 Express One Zone

For S3 Express One Zone directory buckets (`--<azid>--x-s3`), use
`NewS3ExpressBackend` in `objstore/s3express.go`, which automatically handles
`CreateSession` credential exchange and `s3express` SigV4 signing:

```go
backend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
	Bucket:          "my-bucket--usw2-az1--x-s3",
	Region:          "us-west-2",
	AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
	SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
	SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
}, nil, nil)
```

## MinIO

```go
backend, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
	EndpointURL:     "http://127.0.0.1:9000",
	Bucket:          "treedb",
	Region:          "us-east-1",
	AccessKeyID:     os.Getenv("MINIO_ROOT_USER"),
	SecretAccessKey: os.Getenv("MINIO_ROOT_PASSWORD"),
	UsePathStyle:    true,
})
```

## Google Cloud Storage (XML API / HMAC)

Generate an HMAC key in Cloud Storage settings and point `NewS3CompatBackend`
at `https://storage.googleapis.com`.

```go
backend, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
	EndpointURL:     "https://storage.googleapis.com",
	Bucket:          "my-gcs-bucket",
	Region:          "auto",
	AccessKeyID:     os.Getenv("GCS_HMAC_ACCESS_ID"),
	SecretAccessKey: os.Getenv("GCS_HMAC_SECRET"),
	UsePathStyle:    true,
})
```

## Latitude.sh Object Storage

```go
backend, err := objstore.NewS3CompatBackend(objstore.S3CompatConfig{
	EndpointURL:     os.Getenv("LATITUDE_S3_ENDPOINT"), // e.g. https://<region>.storage.latitude.sh
	Bucket:          os.Getenv("LATITUDE_S3_BUCKET"),
	Region:          os.Getenv("LATITUDE_S3_REGION"),
	AccessKeyID:     os.Getenv("LATITUDE_S3_ACCESS_KEY_ID"),
	SecretAccessKey: os.Getenv("LATITUDE_S3_SECRET_ACCESS_KEY"),
	UsePathStyle:    true,
})
```

## Live Smoke Test

`TestProviderLiveSmoke` is skipped by default. Enable it against a live
bucket to verify `Put` → `Stat` → `GetRangeVerified` → `List` → `Delete` under
a unique `treedb-live-smoke/<timestamp>/` prefix (cleaned up via `t.Cleanup`):

```bash
TREEDB_OBJSTORE_LIVE_TEST=1 \
TREEDB_OBJSTORE_ENDPOINT="https://s3.us-east-1.amazonaws.com" \
TREEDB_OBJSTORE_BUCKET="my-bucket" \
TREEDB_OBJSTORE_REGION="us-east-1" \
TREEDB_OBJSTORE_ACCESS_KEY_ID="..." \
TREEDB_OBJSTORE_SECRET_ACCESS_KEY="..." \
TREEDB_OBJSTORE_PATH_STYLE=0 \
go test -v ./objstore -run TestProviderLiveSmoke
```

Optional environment variables:
- `TREEDB_OBJSTORE_SESSION_TOKEN` for STS temporary credentials.
- `TREEDB_OBJSTORE_PATH_STYLE` (`1` or `true` for path-style URLs).
