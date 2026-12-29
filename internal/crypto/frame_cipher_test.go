package crypto

import (
	"bytes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func testKey(seed byte) []byte {
	k := make([]byte, AES256KeySize)
	for i := range k {
		k[i] = seed + byte(i)
	}
	return k
}

func TestFrameCipherRoundTripAndTampering(t *testing.T) {
	ring, err := NewSingleKeyRing(1, testKey(0x10))
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}

	plaintext := []byte("hello compressed treedb frame payload")
	aad := AppendValueLogAAD(nil, 42, 1024)

	sealed, err := fc.SealFrame(nil, plaintext, aad)
	if err != nil {
		t.Fatalf("SealFrame: %v", err)
	}
	if len(sealed) != len(plaintext)+FrameOverhead {
		t.Fatalf("sealed len=%d want %d", len(sealed), len(plaintext)+FrameOverhead)
	}
	if gotID := binary.LittleEndian.Uint32(sealed[:4]); gotID != 1 {
		t.Fatalf("key_id=%d want 1", gotID)
	}

	opened, err := fc.OpenFrame(nil, sealed, aad)
	if err != nil {
		t.Fatalf("OpenFrame: %v", err)
	}
	if !bytes.Equal(opened, plaintext) {
		t.Fatalf("opened=%q want %q", opened, plaintext)
	}

	// Bit flip in ciphertext must fail with ErrAuthFailed.
	flipped := append([]byte(nil), sealed...)
	flipped[len(flipped)-1] ^= 0x01
	if _, err := fc.OpenFrame(nil, flipped, aad); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("flipped ciphertext err=%v want ErrAuthFailed", err)
	}

	// Bit flip in key_id must fail (either ErrKeyNotFound or ErrAuthFailed).
	flippedID := append([]byte(nil), sealed...)
	flippedID[0] ^= 0x01
	if _, err := fc.OpenFrame(nil, flippedID, aad); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("flipped key_id err=%v want ErrKeyNotFound", err)
	}

	// Swapped frame offset in AAD must fail with ErrAuthFailed.
	wrongOffsetAAD := AppendValueLogAAD(nil, 42, 2048)
	if _, err := fc.OpenFrame(nil, sealed, wrongOffsetAAD); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("wrong offset AAD err=%v want ErrAuthFailed", err)
	}

	// Swapped file_id in AAD must fail with ErrAuthFailed.
	wrongFileAAD := AppendValueLogAAD(nil, 43, 1024)
	if _, err := fc.OpenFrame(nil, sealed, wrongFileAAD); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("wrong file_id AAD err=%v want ErrAuthFailed", err)
	}

	// Wrong key under same key_id must fail with ErrAuthFailed.
	wrongRing, err := NewSingleKeyRing(1, testKey(0x99))
	if err != nil {
		t.Fatalf("NewSingleKeyRing(wrong): %v", err)
	}
	wrongFC, err := NewFrameCipher(wrongRing)
	if err != nil {
		t.Fatalf("NewFrameCipher(wrong): %v", err)
	}
	if _, err := wrongFC.OpenFrame(nil, sealed, aad); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("wrong key err=%v want ErrAuthFailed", err)
	}

	// Nil FrameCipher must fail closed with ErrMissingKeyRing.
	var nilFC *FrameCipher
	if _, err := nilFC.OpenFrame(nil, sealed, aad); !errors.Is(err, ErrMissingKeyRing) {
		t.Fatalf("nil cipher OpenFrame err=%v want ErrMissingKeyRing", err)
	}
}

func TestFrameCipherKeyRotation(t *testing.T) {
	k1 := testKey(0x11)
	k2 := testKey(0x22)
	ring1, err := NewSingleKeyRing(1, k1)
	if err != nil {
		t.Fatalf("ring1: %v", err)
	}
	fc1, _ := NewFrameCipher(ring1)

	aad1 := AppendWALAAD(nil, 1, 2, 100)
	ct1, err := fc1.SealFrame(nil, []byte("old-key-frame"), aad1)
	if err != nil {
		t.Fatalf("SealFrame(k1): %v", err)
	}

	// Dual-key ring: active=2, historical=1.
	ring12, err := NewStaticKeyRing(2, map[uint32][]byte{1: k1, 2: k2})
	if err != nil {
		t.Fatalf("ring12: %v", err)
	}
	fc12, _ := NewFrameCipher(ring12)

	// Can still open old key_id=1 frame.
	got1, err := fc12.OpenFrame(nil, ct1, aad1)
	if err != nil || string(got1) != "old-key-frame" {
		t.Fatalf("OpenFrame(k1 via ring12) = %q, %v", got1, err)
	}

	// New frame is sealed under key_id=2.
	aad2 := AppendTCAAAD(nil, 7, 4096)
	ct2, err := fc12.SealFrame(nil, []byte("new-key-frame"), aad2)
	if err != nil {
		t.Fatalf("SealFrame(k2): %v", err)
	}
	if gotID := binary.LittleEndian.Uint32(ct2[:4]); gotID != 2 {
		t.Fatalf("new frame key_id=%d want 2", gotID)
	}

	// Key-2-only ring opens ct2, fails on ct1 with ErrKeyNotFound.
	ring2, err := NewSingleKeyRing(2, k2)
	if err != nil {
		t.Fatalf("ring2: %v", err)
	}
	fc2, _ := NewFrameCipher(ring2)
	if got2, err := fc2.OpenFrame(nil, ct2, aad2); err != nil || string(got2) != "new-key-frame" {
		t.Fatalf("OpenFrame(k2 via ring2) = %q, %v", got2, err)
	}
	if _, err := fc2.OpenFrame(nil, ct1, aad1); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("OpenFrame(k1 via ring2) err=%v want ErrKeyNotFound", err)
	}
}

func BenchmarkFrameCipherSealOpen4096(b *testing.B) {
	ring, err := NewSingleKeyRing(1, testKey(0x55))
	if err != nil {
		b.Fatal(err)
	}
	fc, err := NewFrameCipher(ring)
	if err != nil {
		b.Fatal(err)
	}
	plain := bytes.Repeat([]byte("a"), 4096)
	var aadBuf [16]byte
	aad := AppendValueLogAAD(aadBuf[:0], 7, 4096)
	ctBuf := make([]byte, 0, len(plain)+FrameOverhead)
	ptBuf := make([]byte, 0, len(plain))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ct, err := fc.SealFrame(ctBuf[:0], plain, aad)
		if err != nil {
			b.Fatal(err)
		}
		pt, err := fc.OpenFrame(ptBuf[:0], ct, aad)
		if err != nil {
			b.Fatal(err)
		}
		if len(pt) != len(plain) {
			b.Fatal("length mismatch")
		}
	}
}

func TestRegisterDirCipherHandle_UnregistersExactHandleOutOfOrder(t *testing.T) {
	dir := t.TempDir()
	ring1, err := NewSingleKeyRing(1, testKey(0x11))
	if err != nil {
		t.Fatal(err)
	}
	ring2, err := NewSingleKeyRing(2, testKey(0x22))
	if err != nil {
		t.Fatal(err)
	}
	fc1, err := NewFrameCipher(ring1)
	if err != nil {
		t.Fatal(err)
	}
	fc2, err := NewFrameCipher(ring2)
	if err != nil {
		t.Fatal(err)
	}

	var aadBuf [16]byte
	aad := AppendValueLogAAD(aadBuf[:0], 9, 128)
	ct1, err := fc1.SealFrame(nil, []byte("from-ring-1"), aad)
	if err != nil {
		t.Fatal(err)
	}
	ct2, err := fc2.SealFrame(nil, []byte("from-ring-2"), aad)
	if err != nil {
		t.Fatal(err)
	}

	unreg1 := RegisterDirCipherHandle(dir, fc1)
	unreg2 := RegisterDirCipherHandle(dir, fc2)
	t.Cleanup(func() {
		unreg2()
		unreg1()
	})

	// While both handles are open, merged cipher decrypts both keys.
	merged := DirCipher(dir)
	if merged == nil {
		t.Fatal("expected merged DirCipher")
	}
	if pt1, err := merged.OpenFrame(nil, ct1, aad); err != nil || string(pt1) != "from-ring-1" {
		t.Fatalf("merged OpenFrame(ct1) = (%q, %v)", pt1, err)
	}
	if pt2, err := merged.OpenFrame(nil, ct2, aad); err != nil || string(pt2) != "from-ring-2" {
		t.Fatalf("merged OpenFrame(ct2) = (%q, %v)", pt2, err)
	}

	// Close OLDER handle first: newer handle's key 2 MUST remain active while
	// closed handle's key 1 is removed. Calling unreg1 again must be a no-op.
	unreg1()
	unreg1()
	after := DirCipher(dir)
	if after == nil {
		t.Fatal("expected surviving DirCipher after closing older handle")
	}
	if pt2, err := after.OpenFrame(nil, ct2, aad); err != nil || string(pt2) != "from-ring-2" {
		t.Fatalf("surviving OpenFrame(ct2) = (%q, %v)", pt2, err)
	}
	if _, err := after.OpenFrame(nil, ct1, aad); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected closed handle key 1 removed (ErrKeyNotFound), got %v", err)
	}

	unreg2()
	if got := DirCipher(dir); got != nil {
		t.Fatalf("expected nil DirCipher after all handles closed, got %v", got)
	}
}

func TestRegisterDirCipher_LegacyUnregisterSkipsHandleRegistrations(t *testing.T) {
	dir := t.TempDir()
	ring1, err := NewSingleKeyRing(1, testKey(0x31))
	if err != nil {
		t.Fatal(err)
	}
	ring2, err := NewSingleKeyRing(2, testKey(0x42))
	if err != nil {
		t.Fatal(err)
	}
	fc1, err := NewFrameCipher(ring1)
	if err != nil {
		t.Fatal(err)
	}
	fc2, err := NewFrameCipher(ring2)
	if err != nil {
		t.Fatal(err)
	}
	var aadBuf [16]byte
	aad := AppendValueLogAAD(aadBuf[:0], 3, 64)
	ct1, err := fc1.SealFrame(nil, []byte("legacy"), aad)
	if err != nil {
		t.Fatal(err)
	}
	ct2, err := fc2.SealFrame(nil, []byte("handle"), aad)
	if err != nil {
		t.Fatal(err)
	}

	// Register legacy first, then handle.
	RegisterDirCipher(dir, fc1)
	unregHandle := RegisterDirCipherHandle(dir, fc2)
	t.Cleanup(func() {
		unregHandle()
		UnregisterDirCipher(dir)
	})

	// Legacy unregister MUST pop only legacy fc1 and preserve handle fc2.
	UnregisterDirCipher(dir)
	got := DirCipher(dir)
	if got == nil {
		t.Fatal("expected handle registration preserved after legacy UnregisterDirCipher")
	}
	if pt2, err := got.OpenFrame(nil, ct2, aad); err != nil || string(pt2) != "handle" {
		t.Fatalf("handle OpenFrame(ct2) = (%q, %v)", pt2, err)
	}
	if _, err := got.OpenFrame(nil, ct1, aad); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected legacy key 1 removed (ErrKeyNotFound), got %v", err)
	}

	// Calling legacy UnregisterDirCipher again with no legacy entries must be a no-op.
	UnregisterDirCipher(dir)
	if got := DirCipher(dir); got == nil {
		t.Fatal("expected extra legacy UnregisterDirCipher not to pop handle registration")
	}
	unregHandle()
	if got := DirCipher(dir); got != nil {
		t.Fatalf("expected nil DirCipher after handle unregister, got %v", got)
	}
}

type reentrantKeyRing struct {
	inner KeyRing
	dir   string
	calls atomic.Int64
}

func (r *reentrantKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	r.calls.Add(1)
	_ = DirCipher(r.dir)
	return r.inner.ActiveKey()
}

func (r *reentrantKeyRing) KeyByID(keyID uint32) (cipher.AEAD, error) {
	return r.inner.KeyByID(keyID)
}

func TestDirCipherRegistrationNoActiveKeyCallbackUnderLock(t *testing.T) {
	dir := t.TempDir()
	base1, err := NewSingleKeyRing(1, testKey(0x61))
	if err != nil {
		t.Fatal(err)
	}
	base2, err := NewSingleKeyRing(2, testKey(0x72))
	if err != nil {
		t.Fatal(err)
	}
	ring1 := &reentrantKeyRing{inner: base1, dir: dir}
	ring2 := &reentrantKeyRing{inner: base2, dir: dir}
	fc1 := newFrameCipherNoCheck(ring1)
	fc2 := newFrameCipherNoCheck(ring2)

	RegisterDirCipher(dir, fc1)
	unreg := RegisterDirCipherHandle(dir, fc2)
	if calls := ring1.calls.Load() + ring2.calls.Load(); calls != 0 {
		unreg()
		UnregisterDirCipher(dir)
		t.Fatalf("expected 0 ActiveKey callbacks during registration, got %d", calls)
	}

	// Unregistering while multiple entries exist also rebuilds without calling ActiveKey.
	unregExtra := RegisterDirCipherHandle(dir, fc1)
	unreg()
	if calls := ring1.calls.Load() + ring2.calls.Load(); calls != 0 {
		unregExtra()
		UnregisterDirCipher(dir)
		t.Fatalf("expected 0 ActiveKey callbacks during handle unregister, got %d", calls)
	}
	UnregisterDirCipher(dir)
	unregExtra()
	if got := DirCipher(dir); got != nil {
		t.Fatalf("expected nil DirCipher after all unregisters, got %v", got)
	}
}

func TestDirCipherUnregisterClearsBackingArray(t *testing.T) {
	dir := t.TempDir()
	r1, err := NewSingleKeyRing(1, testKey(0x11))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := NewSingleKeyRing(2, testKey(0x22))
	if err != nil {
		t.Fatal(err)
	}
	fc1 := newFrameCipherNoCheck(r1)
	fc2 := newFrameCipherNoCheck(r2)

	// Legacy unregister clears the popped tail slot in the retained backing array.
	RegisterDirCipher(dir, fc1)
	RegisterDirCipher(dir, fc2)
	UnregisterDirCipher(dir)
	dirCipherMu.RLock()
	entry := dirCiphers[filepath.Clean(dir)]
	if len(entry.regs) != 1 || cap(entry.regs) < 2 {
		dirCipherMu.RUnlock()
		t.Fatalf("unexpected legacy regs len=%d cap=%d", len(entry.regs), cap(entry.regs))
	}
	tail := entry.regs[:cap(entry.regs)][1]
	dirCipherMu.RUnlock()
	if tail != (dirCipherRegistration{}) {
		t.Fatalf("expected cleared tail slot after UnregisterDirCipher, got %+v", tail)
	}
	UnregisterDirCipher(dir)

	// Handle-bound unregister clears the removed tail slot in the retained backing array.
	unreg1 := RegisterDirCipherHandle(dir, fc1)
	unreg2 := RegisterDirCipherHandle(dir, fc2)
	unreg1()
	dirCipherMu.RLock()
	entry = dirCiphers[filepath.Clean(dir)]
	if len(entry.regs) != 1 || cap(entry.regs) < 2 {
		dirCipherMu.RUnlock()
		t.Fatalf("unexpected handle regs len=%d cap=%d", len(entry.regs), cap(entry.regs))
	}
	tail = entry.regs[:cap(entry.regs)][1]
	dirCipherMu.RUnlock()
	if tail != (dirCipherRegistration{}) {
		t.Fatalf("expected cleared tail slot after handle unregister, got %+v", tail)
	}
	unreg2()
}
