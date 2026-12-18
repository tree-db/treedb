// Package remote resolves static TreeDB snapshots for lightweight readers.
// Initial opens and refreshes use the same immutable manifest location.
package remote

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/url"
	"strings"

	"treedb.dev/readonly"
)

// Object identifies bytes within one snapshot. Path is the logical DB path.
type Object struct {
	Path, URL, SHA256, ETag string
	Bytes                   int64
}

// Manifest is the read-only projection of a snapshot. Publisher-only fields
// are deliberately not round-tripped through this representation.
type Manifest struct {
	SnapshotID string
	BlockSize  int64 // Effective recommendation, capped at 64 MiB for lightweight readers.
	Metadata   Object
	Segments   []Object
}

type entry struct {
	Path         string
	ObjectKey    *string `json:"object_key"`
	URL          *string
	Size, Bytes  *int64
	SHA256, ETag string
}

type wire struct {
	Version  int               `json:"schema_version"`
	ID       string            `json:"snapshot_id"`
	Block    int64             `json:"block_size"`
	Meta     string            `json:"meta_file"`
	Digest   string            `json:"meta_sha256"`
	Length   int64             `json:"meta_bytes"`
	Segments []entry           `json:"remote_segments"`
	Assets   []json.RawMessage `json:"remote_column_assets"`
}

func sameOrigin(a, b *url.URL) bool {
	port := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			return p
		}
		if u.Scheme == "https" {
			return "443"
		}
		return "80"
	}
	return a.Scheme == b.Scheme && strings.EqualFold(a.Hostname(), b.Hostname()) && port(a) == port(b)
}

func safe(s string) bool {
	return s != "." && fs.ValidPath(s) && !strings.ContainsAny(s, "\\%?#:\x00")
}

func resolve(root *url.URL, ref, digest string, size int64, legacy, segment bool) (Object, error) {
	if len(digest) != 64 || size < 0 {
		return Object{}, fmt.Errorf("invalid digest or size for %q", ref)
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return Object{}, err
	}
	if !legacy {
		// Canonical keys are literal storage paths, never URL syntax.
		if ref == "." || !fs.ValidPath(ref) || strings.ContainsAny(ref, "\\\x00") {
			return Object{}, fmt.Errorf("invalid object key %q", ref)
		}
		u := *root
		u.RawPath = root.EscapedPath() + (&url.URL{Path: ref}).EscapedPath()
		u.Path += ref
		return Object{URL: u.String(), SHA256: strings.ToLower(digest), Bytes: size}, nil
	}
	u, err := url.Parse(ref)
	if err != nil || u.User != nil || u.Fragment != "" || u.RawPath != "" || u.Opaque != "" {
		return Object{}, fmt.Errorf("invalid reference %q", ref)
	}
	if u.IsAbs() && sameOrigin(u, root) {
		if !safe(strings.TrimPrefix(u.Path, "/")) {
			return Object{}, fmt.Errorf("invalid absolute path %q", ref)
		}
	} else {
		rel := strings.TrimPrefix(u.Path, "./")
		if u.Host != "" || u.Scheme != "" || !safe(rel) {
			return Object{}, fmt.Errorf("invalid object path %q", ref)
		}
		if segment && strings.HasSuffix(root.Path, "/release/") {
			rel = strings.TrimPrefix(rel, "release/")
		}
		u.Path = rel
		u = root.ResolveReference(u)
	}
	digest = strings.ToLower(digest)
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return Object{}, err
	}
	q.Set("v", digest[:12])
	u.RawQuery = q.Encode()
	return Object{URL: u.String(), SHA256: digest, Bytes: size}, nil
}

// ParseManifest resolves a current manifest against its containing directory.
func ParseManifest(location string, data []byte) (Manifest, error) {
	return ParseManifestAt(location, "", data)
}

// ParseManifestAt accepts an explicit canonical publication directory for
// historical manifests. Legacy release URLs always use location's directory.
func ParseManifestAt(location, publishRoot string, data []byte) (Manifest, error) {
	var w wire
	if err := json.Unmarshal(data, &w); err != nil {
		return Manifest{}, err
	}
	if w.Version != 1 || w.Length <= 0 || w.Block < 0 || len(w.Assets) > 0 {
		return Manifest{}, fmt.Errorf("unsupported snapshot schema, size or column assets")
	}
	base, err := url.Parse(location)
	if err != nil || base.Hostname() == "" || base.User != nil || (base.Scheme != "http" && base.Scheme != "https") {
		return Manifest{}, fmt.Errorf("invalid manifest location")
	}
	root := base.ResolveReference(&url.URL{Path: "."})
	legacy := w.ID == ""
	if !legacy && (w.ID == "." || !fs.ValidPath(w.ID) || strings.ContainsAny(w.ID, "/\\\x00") || strings.TrimSpace(w.ID) != w.ID) {
		return Manifest{}, fmt.Errorf("invalid snapshot id")
	}
	if !legacy && publishRoot != "" {
		root, err = url.Parse(publishRoot)
		if err != nil || root.User != nil || !sameOrigin(root, base) || !strings.HasSuffix(root.EscapedPath(), "/") || root.RawQuery != "" || root.Fragment != "" {
			return Manifest{}, fmt.Errorf("invalid publication directory")
		}
	}
	meta, err := resolve(root, w.Meta, w.Digest, w.Length, legacy, false)
	if err != nil {
		return Manifest{}, fmt.Errorf("metadata: %w", err)
	}
	out := Manifest{SnapshotID: w.ID, BlockSize: min(w.Block, 64<<20), Metadata: meta}
	if out.BlockSize == 0 {
		out.BlockSize = 128 << 10
	}
	seen := make(map[uint32]bool)
	for _, s := range w.Segments {
		id, ok := readonly.ParseSegmentFileID(s.Path)
		if !ok || !fs.ValidPath(s.Path) || strings.ContainsAny(s.Path, "\\\x00") || seen[id] || (!strings.HasPrefix(s.Path, "leaf_vlog/") && !strings.HasPrefix(s.Path, "value_vlog/")) {
			return Manifest{}, fmt.Errorf("invalid or duplicate segment %q", s.Path)
		}
		seen[id] = true
		key, n, otherKey, otherN := s.ObjectKey, s.Bytes, s.URL, s.Size
		if legacy {
			key, n, otherKey, otherN = otherKey, otherN, key, n
		}
		if key == nil || n == nil || otherKey != nil || otherN != nil {
			return Manifest{}, fmt.Errorf("missing or ambiguous fields for %q", s.Path)
		}
		obj, err := resolve(root, *key, s.SHA256, *n, legacy, true)
		if err != nil {
			return Manifest{}, fmt.Errorf("segment %q: %w", s.Path, err)
		}
		obj.Path, obj.ETag = s.Path, s.ETag
		out.Segments = append(out.Segments, obj)
	}
	return out, nil
}
