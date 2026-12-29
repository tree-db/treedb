package db

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/crc"
	"treedb.dev/internal/rootpublication"
)

func TestValidateDurableDependencyContent_ParallelObligationsAndTamperDetection(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "segment-000001.tca")
	const (
		numObligations = 32
		partBytes      = 64 << 10
	)
	payload := make([]byte, numObligations*partBytes)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	if err := os.WriteFile(segPath, payload, 0o600); err != nil {
		t.Fatalf("write segment: %v", err)
	}

	const (
		lane   = "collections/hits/column-assets"
		fileID = uint64(1)
	)
	obligations := make([]rootpublication.StableLogicalObligation, numObligations)
	for i := 0; i < numObligations; i++ {
		off := int64(i * partBytes)
		h := crc.NewIEEE()
		_, _ = h.Write(payload[off : off+partBytes])
		ob := rootpublication.StableLogicalObligation{
			Class:     "column-asset-ref-v1",
			Namespace: lane,
			FileID:    fileID,
			Offset:    off,
			Length:    partBytes,
			Checksum:  h.Sum32(),
		}
		ob.Digest = durableColumnLogicalObligationDigestV1(ob)
		obligations[i] = ob
	}
	entry := rootpublication.DependencyManifestEntryV1{
		Kind:               rootpublication.ResourceTypedColumnAsset,
		LogicalLane:        lane,
		ResourceID:         "1",
		Generation:         fileID,
		Digest:             durableColumnSegmentDigestV1(lane, uint32(fileID)),
		Frontier:           rootpublication.DurableFrontier{Bytes: uint64(len(payload))},
		LogicalObligations: obligations,
	}

	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("open segment: %v", err)
	}
	defer func() { _ = f.Close() }()

	if err := validateDurableDependencyContent(f, entry, false); err != nil {
		t.Fatalf("validate valid parallel obligations: %v", err)
	}

	// Flip a single byte in the 20th obligation and confirm fail-closed mismatch.
	tampered := bytes.Clone(payload)
	tampered[19*partBytes+1234] ^= 0x01
	if err := os.WriteFile(segPath, tampered, 0o600); err != nil {
		t.Fatalf("write tampered segment: %v", err)
	}
	err = validateDurableDependencyContent(f, entry, false)
	if !errors.Is(err, rootpublication.ErrResourceConflict) {
		t.Fatalf("validate tampered obligation err=%v, want ErrResourceConflict", err)
	}
}

func TestValidateDurableDependencyContent_DeferColumnAssetOpenChecksumVerify(t *testing.T) {
	const (
		numObligations = 8
		partBytes      = 16 << 10
		lane           = "collections/hits/column-assets"
		fileID         = uint64(7)
	)
	payload := make([]byte, numObligations*partBytes)
	for i := range payload {
		payload[i] = byte((i*13 + 5) & 0xff)
	}

	makeEntry := func(kind rootpublication.ResourceKind) rootpublication.DependencyManifestEntryV1 {
		obligations := make([]rootpublication.StableLogicalObligation, numObligations)
		for i := 0; i < numObligations; i++ {
			off := int64(i * partBytes)
			h := crc.NewIEEE()
			_, _ = h.Write(payload[off : off+partBytes])
			ob := rootpublication.StableLogicalObligation{
				Class:     "column-asset-ref-v1",
				Namespace: lane,
				FileID:    fileID,
				Offset:    off,
				Length:    partBytes,
				Checksum:  h.Sum32(),
			}
			ob.Digest = durableColumnLogicalObligationDigestV1(ob)
			obligations[i] = ob
		}
		return rootpublication.DependencyManifestEntryV1{
			Kind:               kind,
			LogicalLane:        lane,
			ResourceID:         "7",
			Generation:         fileID,
			DiagnosticPath:     "column_assets/segment-000007.tca",
			Digest:             durableColumnSegmentDigestV1(lane, uint32(fileID)),
			Frontier:           rootpublication.DurableFrontier{Bytes: uint64(len(payload))},
			LogicalObligations: obligations,
		}
	}

	for _, kind := range []rootpublication.ResourceKind{
		rootpublication.ResourceColumnAsset,
		rootpublication.ResourceTypedColumnAsset,
		rootpublication.ResourceVectorGraphPack,
	} {
		t.Run(string(kind), func(t *testing.T) {
			dir := t.TempDir()
			segPath := filepath.Join(dir, "segment-000007.tca")
			if err := os.WriteFile(segPath, payload, 0o600); err != nil {
				t.Fatalf("write segment: %v", err)
			}
			entry := makeEntry(kind)

			// 1. Prove defer=true performs zero payload byte reads: an O_WRONLY fd
			// allows fstat(2) but fails any Read/ReadAt with EBADF.
			wo, err := os.OpenFile(segPath, os.O_WRONLY, 0)
			if err != nil {
				t.Fatalf("open write-only: %v", err)
			}
			if err := validateDurableDependencyContentWithOptions(wo, entry, false, true); err != nil {
				_ = wo.Close()
				t.Fatalf("defer=true on O_WRONLY fd should succeed without reading payload bytes, got: %v", err)
			}
			if err := validateDurableDependencyContentWithOptions(wo, entry, false, false); err == nil {
				_ = wo.Close()
				t.Fatalf("defer=false on O_WRONLY fd should fail when attempting to read payload bytes")
			}
			_ = wo.Close()

			// 2. Tampered payload byte: defer=false rejects with ErrResourceConflict,
			// while defer=true accepts (deferring byte CRC32 check to read time).
			tampered := bytes.Clone(payload)
			tampered[3*partBytes+512] ^= 0x80
			if err := os.WriteFile(segPath, tampered, 0o600); err != nil {
				t.Fatalf("write tampered segment: %v", err)
			}
			f, err := os.Open(segPath)
			if err != nil {
				t.Fatalf("open segment: %v", err)
			}
			defer func() { _ = f.Close() }()

			if err := validateDurableDependencyContentWithOptions(f, entry, false, false); !errors.Is(err, rootpublication.ErrResourceConflict) {
				t.Fatalf("defer=false tampered err=%v want ErrResourceConflict", err)
			}
			if err := validateDurableDependencyContentWithOptions(f, entry, false, true); err != nil {
				t.Fatalf("defer=true tampered err=%v want nil", err)
			}

			// 3. Structural/metadata checks STILL fail closed when defer=true:
			// 3a. Invalid obligation digest.
			badDigestEntry := makeEntry(kind)
			badDigestEntry.LogicalObligations[0].Digest[0] ^= 0xff
			if err := validateDurableDependencyContentWithOptions(f, badDigestEntry, false, true); !errors.Is(err, rootpublication.ErrResourceConflict) {
				t.Fatalf("defer=true bad obligation digest err=%v want ErrResourceConflict", err)
			}
			// 3b. Obligation out of frontier bounds.
			badBoundsEntry := makeEntry(kind)
			badBoundsEntry.LogicalObligations[0].Offset = int64(len(payload))
			badBoundsEntry.LogicalObligations[0].Digest = durableColumnLogicalObligationDigestV1(badBoundsEntry.LogicalObligations[0])
			if err := validateDurableDependencyContentWithOptions(f, badBoundsEntry, false, true); !errors.Is(err, rootpublication.ErrResourceConflict) {
				t.Fatalf("defer=true out-of-bounds obligation err=%v want ErrResourceConflict", err)
			}
			// 3c. Invalid obligation class / namespace / fileID.
			badClassEntry := makeEntry(kind)
			badClassEntry.LogicalObligations[0].Class = "wrong-class"
			badClassEntry.LogicalObligations[0].Digest = durableColumnLogicalObligationDigestV1(badClassEntry.LogicalObligations[0])
			if err := validateDurableDependencyContentWithOptions(f, badClassEntry, false, true); !errors.Is(err, rootpublication.ErrResourceConflict) {
				t.Fatalf("defer=true bad obligation class err=%v want ErrResourceConflict", err)
			}
			// 3d. Invalid segment digest.
			badSegDigest := makeEntry(kind)
			badSegDigest.Digest[0] ^= 0xff
			if err := validateDurableDependencyContentWithOptions(f, badSegDigest, false, true); !errors.Is(err, rootpublication.ErrResourceConflict) {
				t.Fatalf("defer=true bad segment digest err=%v want ErrResourceConflict", err)
			}
			// 3e. Missing logical obligations when physicalOnly=false.
			emptyObligations := makeEntry(kind)
			emptyObligations.LogicalObligations = nil
			if err := validateDurableDependencyContentWithOptions(f, emptyObligations, false, true); !errors.Is(err, rootpublication.ErrUnresolvedResource) {
				t.Fatalf("defer=true empty obligations err=%v want ErrUnresolvedResource", err)
			}
			// 3f. Truncated file (size < Frontier.Bytes) STILL fails with ErrFrontierBeyondResource.
			if err := os.Truncate(segPath, int64(len(payload))-1); err != nil {
				t.Fatalf("truncate segment: %v", err)
			}
			if err := validateDurableDependencyContentWithOptions(f, entry, false, true); !errors.Is(err, rootpublication.ErrFrontierBeyondResource) {
				t.Fatalf("defer=true truncated file err=%v want ErrFrontierBeyondResource", err)
			}
		})
	}

	// Non-column durable dependencies (e.g., outer-leaf manifest) must NOT skip
	// digest verification even when deferColumnAssetChecksums=true.
	t.Run("non_column_manifest_still_verified", func(t *testing.T) {
		dir := t.TempDir()
		manifestPath := filepath.Join(dir, "manifest.json")
		raw := []byte(`{"version":1}`)
		if err := os.WriteFile(manifestPath, raw, 0o600); err != nil {
			t.Fatalf("write manifest: %v", err)
		}
		f, err := os.Open(manifestPath)
		if err != nil {
			t.Fatalf("open manifest: %v", err)
		}
		defer func() { _ = f.Close() }()
		badDigest := sha256.Sum256(raw)
		badDigest[0] ^= 0xff
		entry := rootpublication.DependencyManifestEntryV1{
			Kind:           rootpublication.ResourceOuterLeafManifest,
			ResourceID:     "manifest.json",
			Generation:     1,
			DiagnosticPath: "leaf_vlog/manifest.json",
			Digest:         badDigest,
			Frontier:       rootpublication.DurableFrontier{Bytes: uint64(len(raw))},
		}
		if err := validateDurableDependencyContentWithOptions(f, entry, false, true); !errors.Is(err, rootpublication.ErrResourceConflict) {
			t.Fatalf("defer=true non-column manifest tamper err=%v want ErrResourceConflict", err)
		}
	})
}
