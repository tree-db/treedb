//go:build windows

package compactioncert

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/windows"
)

func TestMeasureStorageDirWindowsRetirementSharing(t *testing.T) {
	const quarantine = ".value-l255-000002.log.delete-0000000000000001-00000000000000000000000000000001"
	for _, tc := range []struct {
		name     string
		relDir   string
		unblock  bool
		wantWait time.Duration
	}{
		{name: "transient quarantine", relDir: filepath.Join("leaf_vlog", quarantine), unblock: true, wantWait: 175 * time.Millisecond},
		{name: "lasting quarantine", relDir: filepath.Join("leaf_vlog", quarantine), wantWait: 375 * time.Millisecond},
		{name: "foreign directory", relDir: filepath.Join("other", quarantine)},
		{name: "ordinary leaf directory", relDir: filepath.Join("leaf_vlog", "ordinary")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				root := t.TempDir()
				blocked := filepath.Join(root, tc.relDir)
				for _, dir := range []string{blocked, filepath.Join(root, "leaf_vlog"), filepath.Join(root, "value_vlog")} {
					if err := os.MkdirAll(dir, 0o700); err != nil {
						t.Fatal(err)
					}
				}
				for _, file := range []struct {
					path, payload string
				}{
					{filepath.Join(root, "leaf_vlog", "value-l255-000001.log"), "leaf"},
					{filepath.Join(root, "value_vlog", "value-l0-000001.log"), "value"},
					{filepath.Join(blocked, "value-l255-000002.log"), "retiring"},
				} {
					if err := os.WriteFile(file.path, []byte(file.payload), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				path, err := windows.UTF16PtrFromString(blocked)
				if err != nil {
					t.Fatal(err)
				}
				handle, err := windows.CreateFile(path, windows.DELETE,
					windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
					nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
				if err != nil {
					t.Fatal(err)
				}
				closeErr := make(chan error, 1)
				if tc.unblock {
					go func() {
						time.Sleep(100 * time.Millisecond)
						closeErr <- windows.CloseHandle(handle)
					}()
				} else {
					defer windows.CloseHandle(handle)
				}
				if f, err := os.Open(blocked); !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
					if f != nil {
						_ = f.Close()
					}
					t.Fatalf("open directory with DELETE handle: %v", err)
				}

				start := time.Now()
				got, err := measureStorageDir(root)
				if elapsed := time.Since(start); elapsed != tc.wantWait {
					t.Errorf("elapsed retry time = %s, want %s", elapsed, tc.wantWait)
				}
				if !tc.unblock {
					var pathErr *os.PathError
					if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) || !errors.As(err, &pathErr) || pathErr.Path != blocked {
						t.Fatalf("measureStorageDir error = %v, want sharing violation opening %q", err, blocked)
					}
					return
				}
				if err := <-closeErr; err != nil {
					t.Fatalf("close DELETE handle: %v", err)
				}
				want := diskMetrics{StorageBytes: 17, TotalDirBytes: 17, LeafVLogFiles: 2, ValueVLogFiles: 1}
				if err != nil || got != want {
					t.Fatalf("measureStorageDir = %+v, %v, want %+v with all bytes", got, err, want)
				}
			})
		})
	}
}
