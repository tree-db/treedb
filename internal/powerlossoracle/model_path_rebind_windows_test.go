//go:build windows

package powerlossoracle

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
	"treedb.dev/internal/rootpublication"
)

func TestOverlayWindowsSharesDeleteAccessWithPublisher(t *testing.T) {
	root := t.TempDir()
	const name = "manifest.json"
	path := filepath.Join(root, name)
	if err := os.WriteFile(path, []byte("captured"), 0o600); err != nil {
		t.Fatal(err)
	}
	model, err := Capture(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("publisher"), 0o600); err != nil {
		t.Fatal(err)
	}
	pathp, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(pathp, windows.DELETE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(handle)
	if f, err := os.Open(path); !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		if f != nil {
			_ = f.Close()
		}
		t.Fatalf("ordinary open with publisher handle: %v", err)
	}
	if err := model.Overlay(root); err != nil {
		t.Fatal(err)
	}
	assertStableContents(t, model, name, "captured")
	if err := model.SyncFile(name); err != nil {
		t.Fatal(err)
	}
	assertStableContents(t, model, name, "publisher")
}

func TestCaptureOpenFileSnapshotWindowsRetainedHandleBlocksPathRebind(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "resource")
	if err := os.WriteFile(path, []byte("captured"), 0o600); err != nil {
		t.Fatal(err)
	}
	captured, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer captured.Close()
	capturedIdentity, err := rootpublication.StableIdentityFromFile(captured)
	if err != nil {
		t.Fatal(err)
	}

	// os.Open does not grant delete sharing on Windows. The retained handle
	// therefore prevents the pathname from being rebound while the snapshot is
	// captured, which is the platform's equivalent safety property.
	if err := os.Rename(path, filepath.Join(root, "captured-inode")); err == nil {
		t.Fatal("rename unexpectedly rebound a path while its snapshot handle was retained")
	}

	info, data, identity, err := captureOpenFileSnapshot(captured)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || string(data) != "captured" {
		t.Fatalf("snapshot mode=%s data=%q want retained regular file bytes", info.Mode(), data)
	}
	if !rootpublication.SamePhysicalIdentity(identity, capturedIdentity) {
		t.Fatalf("snapshot identity=%+v want captured identity=%+v", identity, capturedIdentity)
	}
}
