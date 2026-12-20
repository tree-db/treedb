//go:build darwin

package rootpublication

import (
	"bytes"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestBuildDarwinStableIdentityIgnoresStDevWhenUUIDPresent(t *testing.T) {
	uuid := [16]byte{0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	const ino = uint64(424242)

	id1 := buildDarwinStableIdentity(0x0100000d, ino, uuid, true)
	id2 := buildDarwinStableIdentity(0x0100000f, ino, uuid, true)
	if id1 != id2 {
		t.Fatalf("expected identical StableIdentity across st_dev drift: %+v vs %+v", id1, id2)
	}
	if id1.Platform != "darwin" {
		t.Fatalf("Platform = %q, want darwin", id1.Platform)
	}
	if id1.VolumeID == 0 || id1.VolumeID == 0x0100000d || id1.VolumeID == 0x0100000f {
		t.Fatalf("VolumeID unexpectedly zero or raw st_dev: %#x", id1.VolumeID)
	}
	if got := binary.LittleEndian.Uint64(id1.ObjectID[:8]); got != id1.VolumeID {
		t.Fatalf("ObjectID[:8] = %#x, want VolumeID %#x", got, id1.VolumeID)
	}
	if got := binary.LittleEndian.Uint64(id1.ObjectID[8:]); got != ino {
		t.Fatalf("ObjectID[8:] = %d, want inode %d", got, ino)
	}

	// Fallback when UUID is unavailable or zero preserves st_dev.
	fb1 := buildDarwinStableIdentity(0x0100000d, ino, [16]byte{}, false)
	if fb1.VolumeID != 0x0100000d {
		t.Fatalf("fallback VolumeID = %#x, want 0x0100000d", fb1.VolumeID)
	}
	fb2 := buildDarwinStableIdentity(0x0100000d, ino, [16]byte{}, true)
	if fb2.VolumeID != 0x0100000d {
		t.Fatalf("zero-UUID fallback VolumeID = %#x, want 0x0100000d", fb2.VolumeID)
	}
}

func TestDarwinStableIdentityUsesPersistentVolumeUUID(t *testing.T) {
	dir := t.TempDir()
	pathA := filepath.Join(dir, "a.bin")
	pathB := filepath.Join(dir, "b.bin")
	if err := os.WriteFile(pathA, []byte("alpha"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pathB, []byte("beta"), 0o600); err != nil {
		t.Fatal(err)
	}
	fA, err := os.Open(pathA)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fA.Close() }()
	fB, err := os.Open(pathB)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fB.Close() }()

	var statA, statB unix.Stat_t
	if err := unix.Fstat(int(fA.Fd()), &statA); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fstat(int(fB.Fd()), &statB); err != nil {
		t.Fatal(err)
	}

	idA, err := platformStableIdentityFromFile(fA)
	if err != nil {
		t.Fatalf("platformStableIdentityFromFile(a): %v", err)
	}
	idB, err := platformStableIdentityFromFile(fB)
	if err != nil {
		t.Fatalf("platformStableIdentityFromFile(b): %v", err)
	}

	if idA.Platform != "darwin" || idB.Platform != "darwin" {
		t.Fatalf("unexpected platforms: %q, %q", idA.Platform, idB.Platform)
	}
	if idA.VolumeID != idB.VolumeID {
		t.Fatalf("expected shared VolumeID on same volume: %#x vs %#x", idA.VolumeID, idB.VolumeID)
	}
	if !bytes.Equal(idA.ObjectID[:8], idB.ObjectID[:8]) {
		t.Fatalf("expected shared ObjectID volume prefix: %x vs %x", idA.ObjectID[:8], idB.ObjectID[:8])
	}
	if idA.ObjectID == idB.ObjectID {
		t.Fatalf("expected distinct ObjectIDs for distinct files: %x", idA.ObjectID)
	}
	if got := binary.LittleEndian.Uint64(idA.ObjectID[:8]); got != idA.VolumeID {
		t.Fatalf("ObjectID[:8]=%#x != VolumeID=%#x", got, idA.VolumeID)
	}
	if got := binary.LittleEndian.Uint64(idA.ObjectID[8:]); got != uint64(statA.Ino) {
		t.Fatalf("ObjectID[8:]=%d != stat.Ino=%d", got, statA.Ino)
	}

	dup, err := duplicateStableFile(fA)
	if err != nil {
		t.Fatalf("duplicateStableFile: %v", err)
	}
	defer func() { _ = dup.Close() }()
	idDup, err := platformStableIdentityFromFile(dup)
	if err != nil {
		t.Fatalf("platformStableIdentityFromFile(dup): %v", err)
	}
	if idDup != idA {
		t.Fatalf("duplicated FD identity mismatch: %+v vs %+v", idDup, idA)
	}

	// Independently check whether the test directory lives on an APFS volume with
	// a persistent VolumeUUID reported by diskutil before allowing a skip. This
	// ensures a regression making darwinVolumeUUIDFromFD always return ok=false
	// fails loudly instead of silently skipping.
	var fsStat unix.Statfs_t
	isAPFS := unix.Fstatfs(int(fA.Fd()), &fsStat) == nil && cString(fsStat.Fstypename[:]) == "apfs"
	diskutilUUID, hasDiskutilUUID := readDiskutilVolumeUUID(dir)

	volUUID, ok, err := darwinVolumeUUIDFromFD(int(fA.Fd()))
	if err != nil {
		t.Fatalf("darwinVolumeUUIDFromFD: %v", err)
	}
	if !ok {
		if isAPFS || hasDiskutilUUID {
			t.Fatalf("darwinVolumeUUIDFromFD returned ok=false on APFS=%v diskutilUUID=%q", isAPFS, diskutilUUID)
		}
		t.Skip("filesystem does not expose ATTR_VOL_UUID")
	}
	wantVolID := darwinStableVolumeIDFromUUID(volUUID)
	if idA.VolumeID != wantVolID {
		t.Fatalf("VolumeID=%#x, want hash(ATTR_VOL_UUID)=%#x", idA.VolumeID, wantVolID)
	}
	if idA.VolumeID == uint64(statA.Dev) {
		t.Fatalf("VolumeID unexpectedly equals raw st_dev (%#x)", uint64(statA.Dev))
	}
	if hasDiskutilUUID {
		gotFormatted := formatUUIDUpper(volUUID)
		if diskutilUUID != gotFormatted {
			t.Fatalf("fgetattrlist UUID %q != diskutil VolumeUUID %q", gotFormatted, diskutilUUID)
		}
	}
}

func cString(raw []byte) string {
	for i, b := range raw {
		if b == 0 {
			return string(raw[:i])
		}
	}
	return string(raw)
}

func readDiskutilVolumeUUID(dir string) (string, bool) {
	out, err := exec.Command("diskutil", "info", "-plist", dir).Output()
	if err != nil {
		return "", false
	}
	plist := string(out)
	const marker = "<key>VolumeUUID</key>"
	idx := strings.Index(plist, marker)
	if idx < 0 {
		return "", false
	}
	rest := plist[idx+len(marker):]
	sIdx := strings.Index(rest, "<string>")
	if sIdx < 0 {
		return "", false
	}
	rest = rest[sIdx+len("<string>"):]
	eIdx := strings.Index(rest, "</string>")
	if eIdx < 0 {
		return "", false
	}
	got := strings.ToUpper(strings.TrimSpace(rest[:eIdx]))
	return got, got != ""
}

func formatUUIDUpper(u [16]byte) string {
	const hexDigits = "0123456789ABCDEF"
	var out [36]byte
	di := 0
	for i, b := range u {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[di] = '-'
			di++
		}
		out[di] = hexDigits[b>>4]
		out[di+1] = hexDigits[b&0x0f]
		di += 2
	}
	return string(out[:])
}
