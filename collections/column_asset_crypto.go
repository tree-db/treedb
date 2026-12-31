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

type explicitColumnAssetCipherEntry struct {
	regID uint64
	fc    *crypto.FrameCipher
}

// columnAssetCipherStamp is a leak-free, order-sensitive 128-bit+count digest
// over the exact active explicit registrations matching a handle's
// [assetRoot, filepath.Dir(assetRoot), dbDir] lookup scope. The zero value
// means no active explicit registrations match. Because every registration
// gets a strictly monotonic regID and unregistering deletes empty stacks,
// retired directories retain zero memory while A->empty->A cycles never collide.
type columnAssetCipherStamp struct {
	count uint64
	hash  uint64
	mix   uint64
}

func (s *columnAssetCipherStamp) mixUint64(v uint64) {
	if s.count == 0 && s.hash == 0 && s.mix == 0 {
		s.hash = 14695981039346656037 // FNV-1a offset basis
		s.mix = 0x9e3779b97f4a7c15
	}
	s.hash ^= v
	s.hash *= 1099511628211 // FNV-1a prime
	z := s.mix + v + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	s.mix = z ^ (z >> 31)
}

func (s *columnAssetCipherStamp) mixDirAndReg(dir string, regID uint64) {
	for i := 0; i < len(dir); i++ {
		s.mixUint64(uint64(dir[i]))
	}
	s.mixUint64(0xff)
	s.mixUint64(regID)
	s.count++
}

var (
	explicitColumnAssetCiphersMu sync.RWMutex
	explicitColumnAssetCiphers   = make(map[string][]explicitColumnAssetCipherEntry)
	nextExplicitCipherRegID      atomic.Uint64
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
			regID := nextExplicitCipherRegID.Add(1)
			explicitColumnAssetCiphers[clean] = append(explicitColumnAssetCiphers[clean], explicitColumnAssetCipherEntry{regID: regID, fc: fc})
		} else if stack := explicitColumnAssetCiphers[clean]; len(stack) > 1 {
			stack[len(stack)-1] = explicitColumnAssetCipherEntry{}
			explicitColumnAssetCiphers[clean] = stack[:len(stack)-1]
		} else {
			delete(explicitColumnAssetCiphers, clean)
		}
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
	cipher, bound, _ = resolveHandleColumnAssetCipherWithStamp(db)
	return cipher, bound
}

// resolveHandleColumnAssetCipherWithStamp returns the handle's bound cipher
// policy together with a leak-free comparable stamp over the active explicit
// registrations matching this handle (asset root, its immediate parent, and
// exact db.Dir()). Both cipher selection and stamp are captured under the same
// read lock so unrelated databases' registrations never change the stamp.
func resolveHandleColumnAssetCipherWithStamp(db *backenddb.DB) (cipher *crypto.FrameCipher, bound bool, stamp columnAssetCipherStamp) {
	if db == nil {
		return nil, true, columnAssetCipherStamp{}
	}
	return resolveHandleColumnAssetCipherFromIdentityWithStamp(db.FrameCipher(), db.ColumnAssetRootDir(), db.Dir())
}

// ColumnAssetCipherPolicyStamp is an opaque, comparable token representing the
// active handle-scoped column-asset cipher policy for a collection's database.
// Downstream caches keyed by CollectionStateToken can include this stamp so
// explicit cipher registration/unregistration invalidates stale cached state.
type ColumnAssetCipherPolicyStamp struct {
	stamp columnAssetCipherStamp
}

// ColumnAssetCipherPolicyStamp returns the current opaque handle-scoped
// column-asset cipher policy stamp for this collection's backing database.
func (c *Collection) ColumnAssetCipherPolicyStamp() ColumnAssetCipherPolicyStamp {
	if c == nil {
		return ColumnAssetCipherPolicyStamp{}
	}
	db := c.db
	if db == nil && c.nativeJSON != nil {
		db = c.nativeJSON.db
	}
	if db == nil {
		return ColumnAssetCipherPolicyStamp{}
	}
	return ColumnAssetCipherPolicyStamp{stamp: resolveHandleColumnAssetCipherStamp(db)}
}

// resolveHandleColumnAssetCipherStamp returns the authoritative explicit
// cipher stamp for db without allocating cipher slices or combined rings.
func resolveHandleColumnAssetCipherStamp(db *backenddb.DB) columnAssetCipherStamp {
	if db == nil {
		return columnAssetCipherStamp{}
	}
	explicitColumnAssetCiphersMu.RLock()
	stamp := resolveHandleColumnAssetCipherStampLocked(db)
	explicitColumnAssetCiphersMu.RUnlock()
	return stamp
}

// resolveHandleColumnAssetCipherWithStampLocked resolves db's full bound
// cipher policy together with its authoritative explicit cipher stamp. Callers
// MUST hold explicitColumnAssetCiphersMu.RLock().
func resolveHandleColumnAssetCipherWithStampLocked(db *backenddb.DB) (cipher *crypto.FrameCipher, bound bool, stamp columnAssetCipherStamp) {
	if db == nil {
		return nil, true, columnAssetCipherStamp{}
	}
	return resolveHandleColumnAssetCipherFromIdentityWithStampLocked(db.FrameCipher(), db.ColumnAssetRootDir(), db.Dir())
}

// resolveHandleColumnAssetCipherStampLocked returns the authoritative explicit
// cipher stamp for db. Callers MUST hold explicitColumnAssetCiphersMu.RLock().
// Lock ordering contract: callers that also hold vectorBufferedSearchMu acquire
// vectorBufferedSearchMu before explicitColumnAssetCiphersMu; explicitColumnAssetCiphersMu
// is a leaf lock with respect to all collection cache mutexes.
func resolveHandleColumnAssetCipherStampLocked(db *backenddb.DB) (stamp columnAssetCipherStamp) {
	if db == nil || len(explicitColumnAssetCiphers) == 0 {
		return columnAssetCipherStamp{}
	}
	assetRoot := db.ColumnAssetRootDir()
	dbDir := db.Dir()
	var seen [3]string
	seenN := 0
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
		if stack := explicitColumnAssetCiphers[clean]; len(stack) > 0 {
			for i := len(stack) - 1; i >= 0; i-- {
				stamp.mixDirAndReg(clean, stack[i].regID)
			}
		}
	}
	appendDir(assetRoot)
	if assetRoot != "" {
		clean := filepath.Clean(assetRoot)
		if parent := filepath.Dir(clean); parent != clean {
			appendDir(parent)
		}
	}
	appendDir(dbDir)
	return stamp
}

func resolveHandleColumnAssetCipherFromIdentity(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) (cipher *crypto.FrameCipher, bound bool) {
	cipher, bound, _ = resolveHandleColumnAssetCipherFromIdentityWithStamp(frameCipher, assetRoot, dbDir)
	return cipher, bound
}

func resolveHandleColumnAssetCipherFromIdentityWithStamp(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) (cipher *crypto.FrameCipher, bound bool, stamp columnAssetCipherStamp) {
	explicitColumnAssetCiphersMu.RLock()
	cipher, bound, stamp = resolveHandleColumnAssetCipherFromIdentityWithStampLocked(frameCipher, assetRoot, dbDir)
	explicitColumnAssetCiphersMu.RUnlock()
	return cipher, bound, stamp
}

func resolveHandleColumnAssetCipherFromIdentityWithStampLocked(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) (cipher *crypto.FrameCipher, bound bool, stamp columnAssetCipherStamp) {
	if len(explicitColumnAssetCiphers) == 0 {
		if frameCipher == nil {
			return nil, true, columnAssetCipherStamp{}
		}
		return crypto.NewCombinedFrameCipher(frameCipher), true, columnAssetCipherStamp{}
	}
	var ciphers []*crypto.FrameCipher
	if frameCipher != nil {
		ciphers = append(ciphers, frameCipher)
	}
	var seen [3]string
	seenN := 0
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
		if stack := explicitColumnAssetCiphers[clean]; len(stack) > 0 {
			for i := len(stack) - 1; i >= 0; i-- {
				ciphers = append(ciphers, stack[i].fc)
				stamp.mixDirAndReg(clean, stack[i].regID)
			}
		}
	}
	appendDir(assetRoot)
	if assetRoot != "" {
		clean := filepath.Clean(assetRoot)
		if parent := filepath.Dir(clean); parent != clean {
			appendDir(parent)
		}
	}
	appendDir(dbDir)
	if len(ciphers) == 0 {
		return nil, true, stamp
	}
	return crypto.NewCombinedFrameCipher(ciphers...), true, stamp
}

func handleColumnAssetCipher(db *backenddb.DB) *crypto.FrameCipher {
	fc, _ := resolveHandleColumnAssetCipher(db)
	return fc
}

// resolveHandleColumnAssetWriteCipher returns the bound cipher policy for
// writes owned by db. Explicit RegisterColumnAssetCipher registrations matching
// db's asset root (or its immediate parent) and exact db.Dir() take precedence
// over db.FrameCipher() (newest-first), while sibling handles' DirCipher
// registrations are never inherited. Reads continue to use
// resolveHandleColumnAssetCipher (which decrypts across both handle and
// explicit keys).
func resolveHandleColumnAssetWriteCipher(db *backenddb.DB) (cipher *crypto.FrameCipher, bound bool) {
	if db == nil {
		return nil, true
	}
	return resolveHandleColumnAssetWriteCipherFromIdentity(db.FrameCipher(), db.ColumnAssetRootDir(), db.Dir())
}

// resolveHandleColumnAssetPolicyWithStamp atomically resolves both the read
// and write cipher policies together with the authoritative cipher stamp under
// a single explicitColumnAssetCiphersMu.RLock() acquisition.
func resolveHandleColumnAssetPolicyWithStamp(db *backenddb.DB) (readCipher, writeCipher *crypto.FrameCipher, bound bool, stamp columnAssetCipherStamp) {
	if db == nil {
		return nil, nil, true, columnAssetCipherStamp{}
	}
	explicitColumnAssetCiphersMu.RLock()
	defer explicitColumnAssetCiphersMu.RUnlock()
	readCipher, bound, stamp = resolveHandleColumnAssetCipherWithStampLocked(db)
	writeCipher = resolveHandleColumnAssetWriteCipherFromIdentityLocked(db.FrameCipher(), db.ColumnAssetRootDir(), db.Dir())
	return readCipher, writeCipher, bound, stamp
}

func resolveHandleColumnAssetWriteCipherFromIdentity(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) (cipher *crypto.FrameCipher, bound bool) {
	explicitColumnAssetCiphersMu.RLock()
	defer explicitColumnAssetCiphersMu.RUnlock()
	return resolveHandleColumnAssetWriteCipherFromIdentityLocked(frameCipher, assetRoot, dbDir), true
}

func resolveHandleColumnAssetWriteCipherFromIdentityLocked(frameCipher *crypto.FrameCipher, assetRoot, dbDir string) *crypto.FrameCipher {
	if len(explicitColumnAssetCiphers) == 0 {
		if frameCipher == nil {
			return nil
		}
		return crypto.NewCombinedFrameCipher(frameCipher)
	}
	var ciphers []*crypto.FrameCipher
	var seen [3]string
	seenN := 0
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
		if stack := explicitColumnAssetCiphers[clean]; len(stack) > 0 {
			for i := len(stack) - 1; i >= 0; i-- {
				ciphers = append(ciphers, stack[i].fc)
			}
		}
	}
	appendDir(assetRoot)
	if assetRoot != "" {
		clean := filepath.Clean(assetRoot)
		if parent := filepath.Dir(clean); parent != clean {
			appendDir(parent)
		}
	}
	appendDir(dbDir)
	if frameCipher != nil {
		ciphers = append(ciphers, frameCipher)
	}
	if len(ciphers) == 0 {
		return nil
	}
	return crypto.NewCombinedFrameCipher(ciphers...)
}

func handleColumnAssetWriteCipher(db *backenddb.DB) *crypto.FrameCipher {
	fc, _ := resolveHandleColumnAssetWriteCipher(db)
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
