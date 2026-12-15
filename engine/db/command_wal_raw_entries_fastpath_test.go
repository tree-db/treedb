package db

import (
	"bytes"
	"testing"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
)

func TestTryEncodeDirectInlineRawKVEntriesMatchesCanonicalReplay(t *testing.T) {
	cases := []struct {
		name    string
		entries []batchpkg.Entry
		wantRev page.EntryRevision
	}{
		{
			name: "legacy_revisions_mixed_put_delete",
			entries: []batchpkg.Entry{
				{Type: batchpkg.OpPut, Key: []byte("k1"), Value: []byte("val1")},
				{Type: batchpkg.OpDelete, Key: []byte("k2")},
				{Type: batchpkg.OpPut, Key: []byte("k3-longer"), Value: []byte("")},
			},
			wantRev: page.LegacyEntryRevision,
		},
		{
			name: "explicit_revisions_mixed_put_delete",
			entries: []batchpkg.Entry{
				{Type: batchpkg.OpPut, Key: []byte("alpha"), Value: []byte("one"), Revision: 7},
				{Type: batchpkg.OpDelete, Key: []byte("bravo"), Revision: 12},
				{Type: batchpkg.OpPut, Key: []byte("charlie"), Value: []byte("three"), Revision: 9},
			},
			wantRev: 12,
		},
	}

	var dummy DB
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pooledBuf, got, maxRev, ok := tryEncodeDirectInlineRawKVEntries(tc.entries)
			if !ok {
				t.Fatalf("tryEncodeDirectInlineRawKVEntries returned ok=false")
			}
			if pooledBuf != nil {
				defer releaseRawKVDirectPayloadBuf(pooledBuf)
			}
			if maxRev != tc.wantRev {
				t.Fatalf("maxRev=%d, want %d", maxRev, tc.wantRev)
			}

			intent, err := dummy.newRawKVCommandWALIntentFromEntries(tc.entries, false)
			if err != nil {
				t.Fatalf("newRawKVCommandWALIntentFromEntries: %v", err)
			}
			canonical, err := commitlog.EncodeRawKVBatchPayloadPlannedTo(nil, intent.rawKVPlan, intent.rawKVScan)
			if err != nil {
				t.Fatalf("EncodeRawKVBatchPayloadPlannedTo: %v", err)
			}
			if !bytes.Equal(got, canonical) {
				t.Fatalf("encoded payload mismatch:\n got=%x\nwant=%x", got, canonical)
			}
		})
	}

	fallbacks := []struct {
		name    string
		entries []batchpkg.Entry
	}{
		{name: "empty", entries: nil},
		{name: "external_ptr", entries: []batchpkg.Entry{{Type: batchpkg.OpPut, Key: []byte("k"), Value: []byte("v"), IsPtr: true}}},
		{name: "delete_range", entries: []batchpkg.Entry{{Type: batchpkg.OpDeleteRange, Key: []byte("a"), Value: []byte("z")}}},
		{name: "nil_put_key", entries: []batchpkg.Entry{{Type: batchpkg.OpPut, Key: nil, Value: []byte("v")}}},
		{name: "nil_put_val", entries: []batchpkg.Entry{{Type: batchpkg.OpPut, Key: []byte("k"), Value: nil}}},
		{name: "nil_del_key", entries: []batchpkg.Entry{{Type: batchpkg.OpDelete, Key: nil}}},
	}
	for _, tc := range fallbacks {
		t.Run("fallback_"+tc.name, func(t *testing.T) {
			if pooledBuf, _, _, ok := tryEncodeDirectInlineRawKVEntries(tc.entries); ok {
				if pooledBuf != nil {
					releaseRawKVDirectPayloadBuf(pooledBuf)
				}
				t.Fatalf("expected fallback ok=false for %s", tc.name)
			}
		})
	}
}
