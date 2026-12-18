package remote_test

import (
	"fmt"
	"treedb.dev/readonly/remote"
)

func ExampleParseManifest() {
	// Reuse the original location when refreshing a mutable manifest.
	data := []byte(`{"schema_version":1,"snapshot_id":"A","meta_file":"snapshots/A/meta.tar.zst","meta_bytes":25,"meta_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`)
	m, err := remote.ParseManifest("https://example.org/db/manifest.json", data)
	if err != nil {
		panic(err)
	}
	fmt.Println(m.Metadata.URL)
	// Output: https://example.org/db/snapshots/A/meta.tar.zst
}
