package objstore

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

func TestFSBackendReplaceWhileVersionOpen(t *testing.T) {
	const oldVersion = "old"
	const newVersion = "new"
	const contentType = "application/octet-stream"
	// Use a long Windows path and keep the versions the same size.
	key := strings.Repeat(strings.Repeat("d", 60)+"/", 5) + "object"
	cases := []struct {
		name string
		put  func(context.Context, *FSBackend, string) error
	}{
		{"Put", func(ctx context.Context, b *FSBackend, _ string) error {
			return b.Put(ctx, key, []byte(newVersion), contentType)
		}},
		{"PutReader", func(ctx context.Context, b *FSBackend, _ string) error {
			_, err := b.PutReader(ctx, key, strings.NewReader(newVersion), int64(len(newVersion)), contentType)
			return err
		}},
		{"PutIfMatch", func(ctx context.Context, b *FSBackend, oldETag string) error {
			_, err := b.PutIfMatch(ctx, key, []byte(newVersion), contentType, oldETag)
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			b, err := NewFSBackend(root)
			if err != nil {
				t.Fatal(err)
			}
			oldETag, err := b.PutIfAbsent(ctx, key, []byte(oldVersion), contentType)
			if err != nil {
				t.Fatal(err)
			}
			f, _, err := openRegularNoBlock(filepath.Join(root, filepath.FromSlash(key)))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err := tc.put(ctx, b, oldETag); err != nil {
				t.Fatal(err)
			}
			oldBytes, err := io.ReadAll(f)
			if err != nil || string(oldBytes) != oldVersion {
				t.Fatalf("retained version = %q, err = %v", oldBytes, err)
			}
			meta, err := b.Stat(ctx, key)
			if err != nil || meta.Size != int64(len(newVersion)) || meta.ETag == oldETag {
				t.Fatalf("replacement metadata = %+v, err = %v", meta, err)
			}
			newBytes, etag, err := b.GetWithETag(ctx, key)
			if err != nil || string(newBytes) != newVersion || meta.ETag != etag {
				t.Fatalf("replacement = %q, ETag = %q, err = %v", newBytes, etag, err)
			}
		})
	}
}
