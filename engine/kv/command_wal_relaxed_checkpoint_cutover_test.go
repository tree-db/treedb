package kv

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRelaxedCheckpointCutover_SkipsActiveWALSyncAndPreservesRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALRelaxed, dir)
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if d.commandWALOrdinaryWriteRequiresSync() {
		_ = d.Close()
		t.Fatal("ProfileCommandWALRelaxed must not require sync on ordinary writes")
	}

	// Write both relaxed batch/point writes and an explicit SetSync write.
	val := bytes.Repeat([]byte("r"), 128)
	b := d.NewBatch()
	for i := 0; i < 64; i++ {
		if err := b.Set([]byte(fmt.Sprintf("batch/%04d", i)), val); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("batch Set %d: %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("batch Write: %v", err)
	}
	if err := b.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("batch Close: %v", err)
	}
	if err := d.Set([]byte("point/relaxed"), []byte("v-relaxed")); err != nil {
		_ = d.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := d.SetSync([]byte("point/sync"), []byte("v-sync")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}

	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if active := d.backend.CommandWALActiveBytes(); active != 0 {
		_ = d.Close()
		t.Fatalf("expected active WAL rotated to 0 bytes after Checkpoint, got %d", active)
	}

	// Post-checkpoint write must also survive close + reopen.
	if err := d.Set([]byte("point/post"), []byte("v-post")); err != nil {
		_ = d.Close()
		t.Fatalf("post Set: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	for i := 0; i < 64; i++ {
		got, err := reopened.Get([]byte(fmt.Sprintf("batch/%04d", i)))
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("batch/%04d: got=(%d bytes, %v), want %d bytes", i, len(got), err, len(val))
		}
	}
	for k, want := range map[string]string{
		"point/relaxed": "v-relaxed",
		"point/sync":    "v-sync",
		"point/post":    "v-post",
	} {
		got, err := reopened.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("key %q: got=(%q, %v), want %q", k, got, err, want)
		}
	}
}
