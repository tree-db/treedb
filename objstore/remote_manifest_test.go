package objstore

import (
	"encoding/json"
	"strings"
	"testing"

	"treedb.dev/readonly/remote"
)

func TestLightweightManifestProjection(t *testing.T) {
	sha := strings.Repeat("a", 64)
	m := SnapshotManifest{SchemaVersion: SnapshotManifestSchemaVersion, SnapshotID: "v1", MetaFile: "snapshots/v1/meta.tar.zst", MetaSHA256: sha, MetaBytes: 20, BlockSize: 128 << 20, RemoteSegments: []RemoteObjectRef{{Path: "leaf_vlog/value-l255-000004.log", ObjectKey: "objects/aa/" + sha + "/value-l255-000004.log", Bytes: 17, SHA256: sha, ETag: "tag"}}}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	const prefix = "https://example.com/bucket/"
	r, err := remote.ParseManifest(prefix+"manifest.json", data)
	if err != nil {
		t.Fatal(err)
	}
	if r.BlockSize != 64<<20 || r.SnapshotID != m.SnapshotID || r.Metadata.URL != prefix+m.MetaFile || len(r.Segments) != 1 || r.Segments[0].URL != prefix+m.RemoteSegments[0].ObjectKey || r.Segments[0].ETag != "tag" {
		t.Fatal(r)
	}
}
