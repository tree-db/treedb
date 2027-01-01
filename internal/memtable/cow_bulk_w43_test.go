package memtable

import (
	"bytes"
	"fmt"
	"testing"

	"treedb.dev/internal/node"
)

func TestW43_2_SplitKeyAndValueArenasDecoupleLifetimes(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("requires zero-copy bytes-to-string")
	}
	for _, n := range []int{2048, 4096} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			muts := make([]COWMutation, n)
			for i := range muts {
				k := []byte(fmt.Sprintf("acct-%011d", i))
				v := bytes.Repeat([]byte{byte('a' + i%26)}, 64)
				muts[i] = COWMutation{Key: k, Value: v, Flags: node.FlagInline}
			}
			admitted := w7_1382_admittedPayload(muts)
			enc := cowBulkInitPayloadEncoder(muts, admitted)
			if enc.keyArenaEnd != n || enc.valArenaEnd != n {
				t.Fatalf("expected full key/val arenas, got keyEnd=%d valEnd=%d", enc.keyArenaEnd, enc.valArenaEnd)
			}
			if len(enc.keyArena) == 0 || len(enc.valArena) == 0 {
				t.Fatalf("expected non-empty key/val arenas")
			}
			// Verify keyArena and valArena do not share the same backing array so GC can
			// reclaim overwritten value arenas independently of surviving key strings.
			if &enc.keyArena[0] == &enc.valArena[0] || cap(enc.keyArena) >= len(enc.keyArena)+len(enc.valArena) {
				t.Fatalf("expected independent keyArena/valArena allocations, got keyCap=%d valCap=%d", cap(enc.keyArena), cap(enc.valArena))
			}
			if enc.actualCharge() > admitted {
				t.Fatalf("actualCharge=%d > admitted=%d", enc.actualCharge(), admitted)
			}
			got := make([]cowDeltaEntry, n)
			for i, m := range muts {
				got[i] = enc.encode(i, m)
			}
			for i, m := range muts {
				if got[i].key != string(m.Key) {
					t.Fatalf("row %d key mismatch: got %q want %q", i, got[i].key, m.Key)
				}
				rec := got[i].value.record(got[i].key)
				if !bytes.Equal([]byte(rec.Value), m.Value) {
					t.Fatalf("row %d value mismatch", i)
				}
			}
		})
	}
}
