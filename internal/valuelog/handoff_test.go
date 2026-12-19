//go:build linux || darwin

package valuelog

import (
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/rootpublication"
)

func TestResumeWriterRequiresOriginalCurrentFile(t *testing.T) {
	for _, tc := range []string{"current", "unlinked", "copied", "truncated", "modified", "bad-token", "alias", "symlink", "retiring"} {
		t.Run(tc, func(t *testing.T) {
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			dir := t.TempDir()
			id, err := EncodeFileID(0, 1)
			check(err)
			p := filepath.Join(dir, "value-l0-000001.log")
			w, err := NewWriter(p, id)
			check(err)
			_, err = w.Append(0, nil, 1, []byte("verified before close"))
			check(err)
			check(w.Sync())
			info, err := os.Stat(p)
			check(err)
			hint := RIDWatermarkEntry{WriterToken: w.HandoffToken(), RelPath: RIDWatermarkSegmentRelPath(p), Size: info.Size(), ModTimeUnixNano: info.ModTime().UnixNano()}
			identity, err := w.StableIdentity()
			check(err)
			check(w.Close())
			pins := rootpublication.NewIdentityPinRegistry()
			defer pins.Close()
			data, err := os.ReadFile(p)
			check(err)
			switch tc {
			case "retiring":
				lease, err := pins.BeginDeleteAt(identity, p)
				check(err)
				defer lease.Abort()
			case "unlinked":
				check(os.Remove(p))
			case "bad-token":
				hint.WriterToken = "invalid"
			case "alias":
				check(os.Link(p, p+".alias"))
			case "symlink":
				check(os.Rename(p, p+".other"))
				check(os.Symlink(p+".other", p))
			case "copied":
				check(os.Rename(p, p+".other"))
				check(os.WriteFile(p, data, 0600))
				check(os.Chtimes(p, info.ModTime(), info.ModTime()))
			case "truncated":
				check(os.Truncate(p, info.Size()-1))
			case "modified":
				data[len(data)-1] ^= 1
				check(os.WriteFile(p, data, 0600))
			}
			resumed := ResumeWriter(p, id, hint, pins)
			if resumed != nil {
				check(resumed.Close())
			}
			if (resumed != nil) != (tc == "current") {
				t.Fatalf("resumed=%v", resumed != nil)
			}
			if tc == "unlinked" {
				if _, err := os.Stat(p); !os.IsNotExist(err) {
					t.Fatalf("resurrected segment: %v", err)
				}
			}
		})
	}
}
