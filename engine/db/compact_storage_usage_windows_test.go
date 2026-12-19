//go:build windows

package db

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestCompactStorageUsageWindowsRetirementObservation(t *testing.T) {
	const quarantine = ".value-l255-000002.log.delete-0000000000000001-00000000000000000000000000000001"
	for _, tc := range []struct {
		name, domain, child string
		deletePending       bool
		unblock             bool
		wantWait            time.Duration
	}{
		{name: "quarantine sharing", domain: "leaf_vlog", child: quarantine, unblock: true, wantWait: 175 * time.Millisecond},
		{name: "pending quarantine deletion", domain: "value_vlog", child: quarantine, deletePending: true, unblock: true, wantWait: 175 * time.Millisecond},
		{name: "persistent sharing", domain: "leaf_vlog", child: quarantine, wantWait: 375 * time.Millisecond},
		{name: "ordinary directory sharing", domain: "leaf_vlog", child: "ordinary"},
		{name: "foreign domain sharing", domain: "wal", child: quarantine},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				root := filepath.Join(t.TempDir(), tc.domain)
				blocked := filepath.Join(root, tc.child)
				if err := os.MkdirAll(blocked, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(root, "ordinary.log"), []byte("live"), 0o600); err != nil {
					t.Fatal(err)
				}
				if !tc.deletePending {
					if err := os.WriteFile(filepath.Join(blocked, "retiring.log"), []byte("retiring"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				handle, wantErr := holdCompactStorageRetirementDirectory(t, blocked, tc.deletePending)
				released := make(chan error, 1)
				if tc.unblock {
					go func() {
						time.Sleep(100 * time.Millisecond)
						released <- windows.CloseHandle(handle)
					}()
					defer func() {
						if err := <-released; err != nil {
							t.Errorf("close held directory: %v", err)
						}
					}()
				} else {
					defer windows.CloseHandle(handle)
				}
				if f, err := os.Open(blocked); !errors.Is(err, wantErr) {
					if f != nil {
						_ = f.Close()
					}
					t.Fatalf("open held directory: %v, want %v", err, wantErr)
				}
				start := time.Now()
				got, err := compactStoragePathUsage(tc.domain, root, nil)
				if elapsed := time.Since(start); elapsed != tc.wantWait {
					t.Errorf("usage observation waited %s, want %s", elapsed, tc.wantWait)
				}
				if !tc.unblock {
					var pathErr *os.PathError
					if !errors.Is(err, wantErr) || !errors.As(err, &pathErr) || pathErr.Path != blocked {
						t.Fatalf("usage observation error %v, want %v opening %s", err, wantErr, blocked)
					}
					return
				}
				want := CompactStorageUsage{Name: tc.domain, Path: root, Files: 2, Bytes: 12}
				if tc.deletePending {
					want.Files, want.Bytes = 1, 4
				}
				if err != nil || got != want {
					t.Fatalf("usage observation = %+v, %v, want %+v", got, err, want)
				}
			})
		})
	}
}

func holdCompactStorageRetirementDirectory(t *testing.T, dir string, deletePending bool) (windows.Handle, error) {
	t.Helper()
	path, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		t.Fatal(err)
	}
	const shares = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE
	deleteHandle, err := windows.CreateFile(path, windows.DELETE, shares, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !deletePending {
		return deleteHandle, windows.ERROR_SHARING_VIOLATION
	}
	follow, err := windows.CreateFile(path, windows.FILE_READ_ATTRIBUTES, shares, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		_ = windows.CloseHandle(deleteHandle)
		t.Fatal(err)
	}
	mark := struct{ DeleteFile byte }{1}
	markErr := windows.SetFileInformationByHandle(deleteHandle, windows.FileDispositionInfo, (*byte)(unsafe.Pointer(&mark)), uint32(unsafe.Sizeof(mark)))
	if err := errors.Join(markErr, windows.CloseHandle(deleteHandle)); err != nil {
		_ = windows.CloseHandle(follow)
		t.Fatal(err)
	}
	return follow, windows.ERROR_ACCESS_DENIED
}
