package remote

import (
	"strings"
	"testing"
)

const fixture = `{"schema_version":1,"meta_file":"formal-papers-meta.tar.gz","meta_bytes":488797,"meta_sha256":"d15f20ea7e9ee88e5aebdbbcb51ae4f2422b92c8d138ad3a5c9638e8c590e34f","block_size":131072,"remote_segments":[{"path":"leaf_vlog/value-l255-000004.log","url":"./release/segments/leaf_vlog/value-l255-000004.log","size":21775909,"sha256":"c39886b5850cc1fbb33dfe4e0e130a5d3f76314c8eae3dca32a76059390cadba"}]}`
const base = "https://example.org/project/release/"

func TestLegacyRefresh(t *testing.T) {
	for range 2 {
		m, err := ParseManifest(base+"manifest.json", []byte(fixture))
		if err != nil {
			t.Fatal(err)
		}
		if got := m.Segments[0].URL; got != base+"segments/leaf_vlog/value-l255-000004.log?v=c39886b5850c" {
			t.Fatal(got)
		}
		if !strings.HasPrefix(m.Metadata.URL, base+"formal-papers-meta.tar.gz?v=") {
			t.Fatal(m)
		}
	}
}

func TestCanonical(t *testing.T) {
	data := strings.NewReplacer(`"schema_version"`, `"snapshot_id":"A","schema_version"`, `"url":"./release/segments/`, `"object_key":"objects/`, `"size"`, `"bytes"`).Replace(fixture)
	m, err := ParseManifestAt(base+"snapshots/A/manifest.json", base, []byte(data))
	if err != nil {
		t.Fatal(err)
	}
	if m.Metadata.URL != base+"formal-papers-meta.tar.gz" || m.Segments[0].URL != base+"objects/leaf_vlog/value-l255-000004.log" || m.Segments[0].Bytes != 21775909 {
		t.Fatal(m)
	}
}
func TestInvalid(t *testing.T) {
	for _, s := range []string{
		strings.Replace(fixture, "./release", "../escape", 1),
		strings.Replace(fixture, "./release", "https://other.org", 1),
		strings.Replace(fixture, "./release", "%2e%2e", 1),
		strings.Replace(fixture, `"size":`, `"bytes":2,"size":`, 1),
		strings.Replace(fixture, "21775909", "-1", 1),
		strings.Replace(fixture, "c398", "z398", 1),
		strings.Replace(fixture, "131072", "-1", 1),
		strings.TrimSuffix(fixture, "]}") + "," + fixture[strings.Index(fixture, "[{")+1:],
	} {
		if _, err := ParseManifest(base+"manifest.json", []byte(s)); err == nil {
			t.Errorf("accepted %s", s)
		}
	}
}

func BenchmarkParseLegacy(b *testing.B) {
	data := []byte(fixture)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseManifest(base+"manifest.json", data); err != nil {
			b.Fatal(err)
		}
	}
}

func TestReleaseRoot(t *testing.T) {
	for _, ref := range []string{"https://example.org/project/release/segments", "./segments"} {
		data := strings.Replace(fixture, "./release/segments", ref, 1)
		m, err := ParseManifest(base+"manifest.json", []byte(data))
		if err != nil || m.Segments[0].URL != base+"segments/leaf_vlog/value-l255-000004.log?v=c39886b5850c" {
			t.Fatalf("%v %v", m, err)
		}
	}
}

func TestCanonicalLiteralKeys(t *testing.T) {
	data := strings.NewReplacer(`"schema_version"`, `"snapshot_id":"A","schema_version"`, `"url":"./release/segments/`, `"object_key":"objects/?#%/`, `"size"`, `"bytes"`, "formal-papers-meta.tar.gz", "snapshots/12:30:00/meta.tar.zst", `"path":"leaf_vlog/`, `"path":"leaf_vlog/archive/`).Replace(fixture)
	m, err := ParseManifest(base+"manifest.json", []byte(data))
	if err != nil {
		t.Fatal(err)
	}
	if m.Metadata.URL != base+"snapshots/12:30:00/meta.tar.zst" || !strings.HasPrefix(m.Segments[0].URL, base+"objects/%3F%23%25/") {
		t.Fatal(m)
	}
	for _, name := range []string{"invalid.log", "value-l0-000000.log", "value-l256-000001.log"} {
		if _, err := ParseManifest(base+"manifest.json", []byte(strings.Replace(data, "value-l255-000004.log", name, 1))); err == nil {
			t.Fatal(name)
		}
	}
}

func TestPublicationOrigin(t *testing.T) {
	data := strings.NewReplacer(`"schema_version"`, `"snapshot_id":"A","schema_version"`, `"url":"./release/segments/`, `"object_key":"objects/`, `"size"`, `"bytes"`).Replace(fixture)
	for _, root := range []string{"", "https://EXAMPLE.org:443/db%2Fprod/"} {
		m, err := ParseManifestAt("https://example.org/db%2Fprod/manifest.json", root, []byte(data))
		if err != nil || !strings.Contains(m.Metadata.URL, "/db%2Fprod/") || !strings.Contains(m.Segments[0].URL, "/db%2Fprod/") {
			t.Fatalf("%v %v", m, err)
		}
	}
	for _, port := range []string{"443", "444"} {
		_, err := ParseManifest(base+"manifest.json", []byte(strings.Replace(fixture, "./release", "https://EXAMPLE.org:"+port+"/release", 1)))
		if (err == nil) != (port == "443") {
			t.Fatal(port, err)
		}
	}
}

func TestLegacyMetadataRelativeToManifest(t *testing.T) {
	for _, prefix := range []string{"release/", "./release/", "./"} {
		data := strings.Replace(fixture, "formal-papers-meta.tar.gz", prefix+"meta.tar.gz?x=1", 1)
		m, err := ParseManifest(base+"manifest.json", []byte(data))
		if err != nil {
			t.Fatal(err)
		}
		if got := m.Metadata.URL; got != base+strings.TrimPrefix(prefix, "./")+"meta.tar.gz?v=d15f20ea7e9e&x=1" {
			t.Fatal(got)
		}
	}
}
