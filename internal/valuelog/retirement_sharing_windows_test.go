//go:build windows

package valuelog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/windows"
	"treedb.dev/internal/rootpublication"
)

func TestRetirementQuarantineSharing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		id, path := writeIdentityPinTestSegment(t, dir)
		manager, err := NewManagerWithStableResourcePinRegistry(dir, rootpublication.NewIdentityPinRegistry())
		if err != nil {
			t.Fatal(err)
		}
		defer manager.Close()
		parent, err := rootpublication.OpenStableParent(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer parent.Close()

		originalRemove := removeSegmentPath
		defer func() { removeSegmentPath = originalRemove }()
		var quarantine string
		var removalCalls int
		released := make(chan error, 1)
		removeSegmentPath = func(segment string, remove func(string) error) error {
			removalCalls++
			if err := originalRemove(segment, remove); err != nil {
				return err
			}
			quarantine = filepath.Dir(segment)
			quarantinePath, err := windows.UTF16PtrFromString(quarantine)
			if err != nil {
				return err
			}
			handle, err := windows.CreateFile(quarantinePath, windows.FILE_LIST_DIRECTORY, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
				nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
			if err != nil {
				return err
			}
			probe, err := retirementWindowsOpenChild(parent, filepath.Base(quarantine), windows.DELETE, windows.FILE_DIRECTORY_FILE)
			if probe != nil {
				_ = probe.Close()
			}
			if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
				_ = windows.CloseHandle(handle)
				return fmt.Errorf("quarantine delete probe error = %v, want sharing violation", err)
			}
			go func() {
				time.Sleep(100 * time.Millisecond)
				released <- windows.CloseHandle(handle)
			}()
			return nil
		}

		removeErr := manager.RemoveSegment(id)
		if removalCalls != 1 || quarantine == "" {
			t.Fatalf("quarantine = %q, segment removal calls = %d, error = %v", quarantine, removalCalls, removeErr)
		}
		closeErr := manager.Close()
		if removeErr != nil || closeErr != nil {
			t.Fatalf("retire segment: %v, close manager: %v", removeErr, closeErr)
		}
		if got := <-released; got != nil {
			t.Fatalf("close directory observer: %v", got)
		}
		for _, removed := range []string{path, quarantine} {
			if _, err := os.Lstat(removed); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%q still present after retirement: %v", removed, err)
			}
		}
	})
}
