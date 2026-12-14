//go:build darwin

package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func darwinDBTempDirFSType(t *testing.T, dir string) string {
	t.Helper()
	f, err := os.Open(dir)
	if err != nil {
		t.Fatalf("open %s: %v", dir, err)
	}
	defer f.Close()
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &stat); err != nil {
		t.Fatalf("Fstatfs: %v", err)
	}
	var buf [len(stat.Fstypename)]byte
	n := 0
	for _, c := range stat.Fstypename {
		if c == 0 {
			break
		}
		buf[n] = byte(c)
		n++
	}
	return string(buf[:n])
}

func TestCommandWALRelaxed_DarwinAPFSUsesFixedMmap(t *testing.T) {
	base := t.TempDir()
	if fs := darwinDBTempDirFSType(t, base); fs != "apfs" {
		t.Skipf("temp dir filesystem is %q, not apfs", fs)
	}

	t.Run("relaxed_uses_fixed_mmap", func(t *testing.T) {
		dir := filepath.Join(base, "relaxed")
		d, err := Open(Options{
			Dir:        dir,
			Durability: DurabilityWALOnRelaxed,
			CommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open relaxed: %v", err)
		}
		defer d.Close()

		bufStats := d.commandJournal.WriterBufferStats()
		if bufStats.Container != "fixed" {
			t.Fatalf("relaxed APFS CommandWAL container=%q reason=%q; want fixed", bufStats.Container, bufStats.ContainerReason)
		}

		beforeSyscalls := d.commandJournal.WriterDurabilityStats().WriteSyscalls
		val := bytes.Repeat([]byte("a"), 128)
		for i := 0; i < 32; i++ {
			k := []byte(fmt.Sprintf("apfs-relaxed-variable-key-%04d", i))
			if err := d.Set(k, val); err != nil {
				t.Fatalf("Set(%d): %v", i, err)
			}
		}
		afterSyscalls := d.commandJournal.WriterDurabilityStats().WriteSyscalls
		if afterSyscalls != beforeSyscalls {
			t.Fatalf("expected 0 write syscalls for relaxed APFS point writes on MAP_SHARED fixed WAL, got delta=%d", afterSyscalls-beforeSyscalls)
		}
	})

	t.Run("durable_retains_apfs_stream", func(t *testing.T) {
		dir := filepath.Join(base, "durable")
		d, err := Open(Options{
			Dir:        dir,
			Durability: DurabilityDurable,
			CommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open durable: %v", err)
		}
		defer d.Close()

		bufStats := d.commandJournal.WriterBufferStats()
		if bufStats.Container != "stream" || bufStats.ContainerReason != "apfs_stream" {
			t.Fatalf("durable APFS CommandWAL stats=%+v; want container=stream reason=apfs_stream", bufStats)
		}
	})
}
