package collections

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/mappedresource"
)

const (
	columnAssetEncryptedHeaderLen = 5
	columnAssetEncryptedVersion   = byte(1)
	columnAssetEncryptedOverhead  = int64(columnAssetEncryptedHeaderLen + crypto.FrameOverhead)
)

var columnAssetEncryptedMagic = [4]byte{'T', 'C', 'A', 'E'}

var (
	explicitColumnAssetCiphersMu    sync.RWMutex
	explicitColumnAssetCiphers      = make(map[string][]*crypto.FrameCipher)
	explicitColumnAssetCipherDirGen = make(map[string]uint64)
	explicitColumnAssetCipherGen    atomic.Uint64
)

// RegisterColumnAssetCipher associates an optional FrameCipher with rootDir for
// transparent encrypt-after-compress .tca column-asset block writes and reads.
// Passing nil unregisters the newest explicit cipher for rootDir.
func RegisterColumnAssetCipher(rootDir string, fc *crypto.FrameCipher) {
	explicitColumnAssetCiphersMu.Lock()
	defer explicitColumnAssetCiphersMu.Unlock()
	if rootDir != "" {
		clean := filepath.Clean(rootDir)
		if fc != nil {
			explicitColumnAssetCiphers[clean] = append(explicitColumnAssetCiphers[clean], fc)
		} else if stack := explicitColumnAssetCiphers[clean]; len(stack) > 1 {
			explicitColumnAssetCiphers[clean] = stack[:len(stack)-1]
		} else {
			delete(explicitColumnAssetCiphers, clean)
		}
		explicitColumnAssetCipherDirGen[clean] = explicitColumnAssetCipherGen.Add(1)
	}
	crypto.RegisterDirCipher(rootDir, fc)
}

// UnregisterColumnAssetCipher removes any FrameCipher association for rootDir.
func UnregisterColumnAssetCipher(rootDir string) {
	RegisterColumnAssetCipher(rootDir, nil)
}

// resolveHandleColumnAssetCipher returns the cipher and binding flag for a
// database handle. Always returns bound=true so handle reads never fall back
// to crypto.DirCipher (which merges sibling handles' keys). The combined
// policy checks db.FrameCipher() first (when non-nil), followed by all active
// explicit RegisterColumnAssetCipher registrations matching the handle's asset
// root (or its immediate parent) and exact db.Dir() newest-first. It never
// inherits registrations from the parent of db.Dir(). Returns (nil, true)
// when neither the handle nor any explicit registration applies.
func resolveHandleColumnAssetCipher(db *backenddb.DB) (cipher *crypto.FrameCipher, bound bool) {
	cipher, bound, _ = resolveHandleColumnAssetCipherWithGen(db)
	return cipher, bound
}

// resolveHandleColumnAssetCipherWithGen returns the handle's bound cipher
// policy together with a monotonic version scoped strictly to the explicit
// registrations matching this handle (asset root, its immediate parent, and
// exact db.Dir()). Both cipher selection and version are captured under the
// same read lock so unrelated databases' registrations never bump the version.
func resolveHandleColumnAssetCipherWithGen(db *backenddb.DB) (cipher *crypto.FrameCipher, bound bool, gen uint64) {
	if db == nil {
		return nil, true, 0
	}
	cipher, bound, gen = resolveHandleColumnAssetCipherFromIdentityWithGen(db.FrameCipher(), db.ColumnAssetRootDir(), db.Dir())
	return cipher, bound, gen
}

func resolveHandleColumnAssetCipherFromIdentity(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) (cipher *crypto.FrameCipher, bound bool) {
	cipher, bound, _ = resolveHandleColumnAssetCipherFromIdentityWithGen(frameCipher, assetRoot, dbDir)
	return cipher, bound
}

func resolveHandleColumnAssetCipherFromIdentityWithGen(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) (cipher *crypto.FrameCipher, bound bool, gen uint64) {
	var ciphers []*crypto.FrameCipher
	if frameCipher != nil {
		ciphers = append(ciphers, frameCipher)
	}
	var seen [3]string
	seenN := 0
	explicitColumnAssetCiphersMu.RLock()
	appendDir := func(dir string) {
		if dir == "" {
			return
		}
		clean := filepath.Clean(dir)
		for i := 0; i < seenN; i++ {
			if seen[i] == clean {
				return
			}
		}
		if seenN < len(seen) {
			seen[seenN] = clean
			seenN++
		}
		if g := explicitColumnAssetCipherDirGen[clean]; g > gen {
			gen = g
		}
		if stack := explicitColumnAssetCiphers[clean]; len(stack) > 0 {
			for i := len(stack) - 1; i >= 0; i-- {
				ciphers = append(ciphers, stack[i])
			}
		}
	}
	appendDir(assetRoot)
	if assetRoot != "" {
		if clean := filepath.Clean(assetRoot); filepath.Dir(clean) != clean {
			appendDir(filepath.Dir(clean))
		}
	}
	appendDir(dbDir)
	explicitColumnAssetCiphersMu.RUnlock()
	if len(ciphers) == 0 {
		return nil, true, gen
	}
	return crypto.NewCombinedFrameCipher(ciphers...), true, gen
}

func handleColumnAssetCipher(db *backenddb.DB) *crypto.FrameCipher {
	fc, _ := resolveHandleColumnAssetCipher(db)
	return fc
}

func columnAssetCipherForRoot(rootDir string) *crypto.FrameCipher {
	return crypto.DirCipher(rootDir)
}

func columnAssetCipherOrRoot(cipher *crypto.FrameCipher, rootDir string) *crypto.FrameCipher {
	if cipher != nil {
		return cipher
	}
	return columnAssetCipherForRoot(rootDir)
}

func hasColumnAssetEncryptedMagic(raw []byte) bool {
	return len(raw) >= columnAssetEncryptedHeaderLen &&
		raw[0] == columnAssetEncryptedMagic[0] &&
		raw[1] == columnAssetEncryptedMagic[1] &&
		raw[2] == columnAssetEncryptedMagic[2] &&
		raw[3] == columnAssetEncryptedMagic[3] &&
		raw[4] == columnAssetEncryptedVersion
}

func hasColumnAssetEncryptedEnvelope(raw []byte) bool {
	return len(raw) >= columnAssetEncryptedHeaderLen+crypto.FrameOverhead &&
		hasColumnAssetEncryptedMagic(raw)
}

func columnAssetMatchesDecryptedRefLen(plainLen int64, ref ColumnAssetRef) bool {
	return plainLen == ref.Length || plainLen+columnAssetEncryptedOverhead == ref.Length
}

func columnAssetMatchesLogicalBytes(plainLen, assetBytes int64, ref ColumnAssetRef) bool {
	if !columnAssetMatchesDecryptedRefLen(plainLen, ref) {
		return false
	}
	return plainLen == assetBytes || plainLen+columnAssetEncryptedOverhead == assetBytes
}

func acquireColumnVectorGraphSectionHandle(
	rootDir string,
	ref ColumnAssetRef,
	sectionOffset int64,
	sectionLength int64,
	manager *mappedresource.Manager,
	key mappedresource.Key,
	scope mappedresource.Scope,
	opts mappedresource.AcquireOptions,
	access *columnVectorGraphSourceAccess,
) (*mappedresource.Handle, error) {
	return acquireColumnVectorGraphSectionHandleWithCipherBound(rootDir, ref, sectionOffset, sectionLength, manager, key, scope, opts, access, nil, false)
}

func acquireColumnVectorGraphSectionHandleWithCipher(
	rootDir string,
	ref ColumnAssetRef,
	sectionOffset int64,
	sectionLength int64,
	manager *mappedresource.Manager,
	key mappedresource.Key,
	scope mappedresource.Scope,
	opts mappedresource.AcquireOptions,
	access *columnVectorGraphSourceAccess,
	cipher *crypto.FrameCipher,
) (*mappedresource.Handle, error) {
	return acquireColumnVectorGraphSectionHandleWithCipherBound(rootDir, ref, sectionOffset, sectionLength, manager, key, scope, opts, access, cipher, true)
}

func acquireColumnVectorGraphSectionHandleWithCipherBound(
	rootDir string,
	ref ColumnAssetRef,
	sectionOffset int64,
	sectionLength int64,
	manager *mappedresource.Manager,
	key mappedresource.Key,
	scope mappedresource.Scope,
	opts mappedresource.AcquireOptions,
	access *columnVectorGraphSourceAccess,
	cipher *crypto.FrameCipher,
	cipherBound bool,
) (*mappedresource.Handle, error) {
	effectiveCipher := cipher
	if !cipherBound {
		effectiveCipher = columnAssetCipherOrRoot(cipher, rootDir)
	}
	if effectiveCipher != nil || columnAssetIsEncryptedOnDisk(rootDir, ref) {
		var sectionBytes []byte
		if err := withColumnVectorGraphSourceAssetWithCipherBound(access, nil, rootDir, ref, opts.Reason, cipher, cipherBound, func(raw []byte) error {
			plain := raw
			if hasColumnAssetEncryptedEnvelope(raw) {
				var decErr error
				plain, decErr = OpenColumnAssetBlock(effectiveCipher, ref.FileID, ref.Offset, raw)
				if decErr != nil {
					return decErr
				}
			}
			relOff := sectionOffset - ref.Offset
			if relOff < 0 || sectionLength < 0 || relOff+sectionLength > int64(len(plain)) {
				return fmt.Errorf("collections: decrypted section range [%d:%d] outside asset length=%d", relOff, relOff+sectionLength, len(plain))
			}
			sectionBytes = bytes.Clone(plain[relOff : relOff+sectionLength])
			return nil
		}); err != nil {
			return nil, err
		}
		return manager.AcquireBytes(key, scope, mappedresource.SourceHeapCopy, sectionBytes, opts)
	}
	if access != nil {
		return access.acquireRange(nil, rootDir, ref, manager, key, scope, opts)
	}
	path, pathErr := columnAssetSegmentPath(rootDir, ref)
	if pathErr != nil {
		return nil, pathErr
	}
	opts.ResourcePath = path
	return manager.AcquireFileRange(key, scope, path, opts)
}

func columnAssetMatchesDecryptedRef(raw []byte, ref ColumnAssetRef) (encrypted bool, ok bool) {
	if int64(len(raw)) == ref.Length {
		return false, true
	}
	if int64(len(raw))+columnAssetEncryptedOverhead == ref.Length {
		return true, true
	}
	return false, false
}

// SealColumnAssetBlock encrypts a .tca asset payload with AAD bound to
// (file_kind="tca", asset_id=fileID, block_offset=blockOffset).
// When fc is nil, payload is returned unchanged with zero overhead.
func SealColumnAssetBlock(fc *crypto.FrameCipher, fileID uint32, blockOffset int64, payload []byte) ([]byte, error) {
	if fc == nil {
		return payload, nil
	}
	var aadBuf [20]byte
	aad := crypto.AppendTCAAAD(aadBuf[:0], uint64(fileID), uint64(blockOffset))
	dst := make([]byte, columnAssetEncryptedHeaderLen, columnAssetEncryptedHeaderLen+len(payload)+fc.Overhead())
	copy(dst[:4], columnAssetEncryptedMagic[:])
	dst[4] = columnAssetEncryptedVersion
	return fc.SealFrame(dst, payload, aad)
}

// OpenColumnAssetBlock decrypts an encrypted .tca asset block, failing closed
// with crypto.ErrMissingKeyRing when fc is nil. Unencrypted blocks are returned
// unchanged with zero overhead.
func OpenColumnAssetBlock(fc *crypto.FrameCipher, fileID uint32, blockOffset int64, raw []byte) ([]byte, error) {
	if !hasColumnAssetEncryptedEnvelope(raw) {
		return raw, nil
	}
	if fc == nil {
		return nil, crypto.ErrMissingKeyRing
	}
	var aadBuf [20]byte
	aad := crypto.AppendTCAAAD(aadBuf[:0], uint64(fileID), uint64(blockOffset))
	return fc.OpenFrame(nil, raw[columnAssetEncryptedHeaderLen:], aad)
}

// columnAssetIsEncryptedOnDisk probes the first 5 bytes of ref on disk to check
// whether this specific asset carries the TCAE\x01 encrypted envelope header
// (so mixed plaintext + encrypted databases never miscompute logical lengths).
func columnAssetIsEncryptedOnDisk(rootDir string, ref ColumnAssetRef) bool {
	if ref.Length < columnAssetEncryptedOverhead {
		return false
	}
	path, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	var hdr [columnAssetEncryptedHeaderLen]byte
	n, err := f.ReadAt(hdr[:], ref.Offset)
	if err != nil || n < columnAssetEncryptedHeaderLen {
		return false
	}
	return hasColumnAssetEncryptedMagic(hdr[:])
}
