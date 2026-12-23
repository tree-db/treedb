package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	treedb "treedb.dev"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/limits"
	"treedb.dev/internal/valuelog"
)

type valueLogSegmentAudit struct {
	Name  string `json:"name"`
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

type valueLogAuditReport struct {
	Dir            string                       `json:"dir"`
	MainDir        string                       `json:"main_dir"`
	ValueLogDir    string                       `json:"value_log_dir"`
	LeafLogDir     string                       `json:"leaf_log_dir"`
	Segments       []valueLogSegmentAudit       `json:"segments"`
	SegmentsOnDisk int                          `json:"segments_on_disk"`
	BytesOnDisk    int64                        `json:"bytes_on_disk"`
	RIDScan        valueLogRIDAudit             `json:"rid_scan"`
	GCDryRun       treedbdb.ValueLogGCStats     `json:"gc_dry_run"`
	RewritePlan    treedbdb.ValueLogRewritePlan `json:"rewrite_plan"`
	FrameScan      *valueLogFrameScanAudit      `json:"frame_scan,omitempty"`
	Stats          map[string]string            `json:"stats,omitempty"`
}

type valueLogRIDAudit struct {
	Records           int64  `json:"records"`
	DistinctRIDs      int    `json:"distinct_rids"`
	DuplicateRIDs     int    `json:"duplicate_rids"`
	TruncatedSegments int    `json:"truncated_segments,omitempty"`
	FirstDuplicateRID uint64 `json:"first_duplicate_rid,omitempty"`
	MaxRID            uint64 `json:"max_rid"`
	Error             string `json:"error,omitempty"`
}

type valueLogRIDAuditOptions struct {
	StopOnFirstDuplicate bool
	MaxTrackedRIDs       int
}

type valueLogFrameScanAuditOptions struct {
	Enabled    bool
	TopLengths int
}

type valueLogFrameModeAudit struct {
	Frames             int64 `json:"frames"`
	Subrecords         int64 `json:"subrecords"`
	RawPayloadBytes    int64 `json:"raw_payload_bytes"`
	StoredPayloadBytes int64 `json:"stored_payload_bytes"`
}

type valueLogRecordModeAudit struct {
	Records            int64 `json:"records"`
	RawPayloadBytes    int64 `json:"raw_payload_bytes"`
	StoredPayloadBytes int64 `json:"stored_payload_bytes"`
}

type valueLogRecordLengthAudit struct {
	Length      int   `json:"length"`
	Records     int64 `json:"records"`
	Bytes       int64 `json:"bytes"`
	StoredBytes int64 `json:"stored_bytes"`
}

const (
	recordFlagGroupedAudit  byte = 1 << 0
	maxPhysicalFrameBuckets      = 4096

	frameAuditReconciliationRule = "file_bytes_total == header_bytes + encoded_bytes + padding_bytes + unclassified_bytes"
	frameAuditUnrecordedNote     = "Physical frame headers record grouping, codec tag, dict_id, record count, and byte lengths only; ZSTD level, compression policy, and shared dictionary storage cost are not recorded per frame and are not inferred from current options."
	frameAuditDictStorageStatus  = "unrecorded_shared_in_system_tree"
)

type valueLogFrameReconciliation struct {
	Rule       string `json:"rule"`
	Reconciled bool   `json:"reconciled"`
	DeltaBytes int64  `json:"delta_bytes"`
}

type valueLogUnrecordedFields struct {
	ZSTDLevel         string `json:"zstd_level"`
	CompressionPolicy string `json:"compression_policy"`
	DictStorageCost   string `json:"dict_storage_cost"`
	Note              string `json:"note"`
}

type valueLogFrameBucketAudit struct {
	Stream           string `json:"stream"`
	CodecKey         string `json:"codec_key"`
	CodecTag         uint8  `json:"codec_tag"`
	Grouped          bool   `json:"grouped"`
	Compressed       bool   `json:"compressed"`
	KnownCodec       bool   `json:"known_codec"`
	DictID           uint64 `json:"dict_id,omitempty"`
	RecordsPerFrame  int    `json:"records_per_frame"`
	Frames           int64  `json:"frames"`
	Records          int64  `json:"records"`
	HeaderBytes      int64  `json:"header_bytes"`
	EncodedBytes     int64  `json:"encoded_bytes"`
	DecodedBytes     int64  `json:"decoded_bytes"`
	PaddingBytes     int64  `json:"padding_bytes"`
	UnclassifiedByte int64  `json:"unclassified_bytes,omitempty"`
}

type valueLogStreamFrameAudit struct {
	Segments          int                               `json:"segments"`
	FileBytesTotal    int64                             `json:"file_bytes_total"`
	Frames            int64                             `json:"frames"`
	Records           int64                             `json:"records"`
	HeaderBytes       int64                             `json:"header_bytes"`
	EncodedBytes      int64                             `json:"encoded_bytes"`
	DecodedBytes      int64                             `json:"decoded_bytes"`
	PaddingBytes      int64                             `json:"padding_bytes"`
	UnclassifiedBytes int64                             `json:"unclassified_bytes"`
	UnknownFrames     int64                             `json:"unknown_frames,omitempty"`
	TruncatedSegments int                               `json:"truncated_segments,omitempty"`
	CorruptSegments   int                               `json:"corrupt_segments,omitempty"`
	Reconciliation    valueLogFrameReconciliation       `json:"reconciliation"`
	Modes             map[string]valueLogFrameModeAudit `json:"modes,omitempty"`
}

type valueLogSegmentFrameAudit struct {
	Stream            string                      `json:"stream"`
	Name              string                      `json:"name"`
	Path              string                      `json:"path"`
	FileBytes         int64                       `json:"file_bytes"`
	Frames            int64                       `json:"frames"`
	Records           int64                       `json:"records"`
	HeaderBytes       int64                       `json:"header_bytes"`
	EncodedBytes      int64                       `json:"encoded_bytes"`
	DecodedBytes      int64                       `json:"decoded_bytes"`
	PaddingBytes      int64                       `json:"padding_bytes"`
	UnclassifiedBytes int64                       `json:"unclassified_bytes"`
	UnknownFrames     int64                       `json:"unknown_frames,omitempty"`
	Truncated         bool                        `json:"truncated,omitempty"`
	Corrupt           bool                        `json:"corrupt,omitempty"`
	Reconciliation    valueLogFrameReconciliation `json:"reconciliation"`
	Buckets           []valueLogFrameBucketAudit  `json:"buckets,omitempty"`
}

type valueLogDictFrameAudit struct {
	DictID            uint64   `json:"dict_id"`
	CodecTags         []int    `json:"codec_tags"`
	Streams           []string `json:"streams"`
	Segments          int      `json:"segments"`
	Frames            int64    `json:"frames"`
	Records           int64    `json:"records"`
	HeaderBytes       int64    `json:"header_bytes"`
	EncodedBytes      int64    `json:"encoded_bytes"`
	DecodedBytes      int64    `json:"decoded_bytes"`
	StorageCostStatus string   `json:"storage_cost_status"`
}

type valueLogFrameScanAudit struct {
	Complete                bool                                `json:"complete"`
	IncompleteReasons       []string                            `json:"incomplete_reasons,omitempty"`
	RecordsTotal            int64                               `json:"records_total"`
	UngroupedRecords        int64                               `json:"ungrouped_records"`
	UngroupedBytes          int64                               `json:"ungrouped_bytes"`
	GroupedFrames           int64                               `json:"grouped_frames"`
	GroupedSubrecords       int64                               `json:"grouped_subrecords"`
	GroupedRawPayloadBytes  int64                               `json:"grouped_raw_payload_bytes"`
	GroupedStoredPayload    int64                               `json:"grouped_stored_payload_bytes"`
	FileBytesTotal          int64                               `json:"file_bytes_total"`
	HeaderBytes             int64                               `json:"header_bytes"`
	EncodedBytes            int64                               `json:"encoded_bytes"`
	DecodedBytes            int64                               `json:"decoded_bytes"`
	PaddingBytes            int64                               `json:"padding_bytes"`
	UnclassifiedBytes       int64                               `json:"unclassified_bytes"`
	UnknownFrames           int64                               `json:"unknown_frames,omitempty"`
	CorruptSegments         int                                 `json:"corrupt_segments,omitempty"`
	BucketOverflow          bool                                `json:"bucket_overflow,omitempty"`
	Reconciliation          valueLogFrameReconciliation         `json:"reconciliation"`
	UnrecordedFields        valueLogUnrecordedFields            `json:"unrecorded_fields"`
	Streams                 map[string]valueLogStreamFrameAudit `json:"streams"`
	Segments                []valueLogSegmentFrameAudit         `json:"segments"`
	Dictionaries            []valueLogDictFrameAudit            `json:"dictionaries,omitempty"`
	PhysicalBuckets         []valueLogFrameBucketAudit          `json:"physical_buckets,omitempty"`
	PageLike4096Records     int64                               `json:"page_like_4096_records"`
	PageLike4096Bytes       int64                               `json:"page_like_4096_bytes"`
	PageLike4096StoredBytes int64                               `json:"page_like_4096_stored_bytes"`
	PageLike4096Modes       map[string]valueLogRecordModeAudit  `json:"page_like_4096_modes,omitempty"`
	Large40To48KRecords     int64                               `json:"large_40_to_48k_records"`
	Large40To48KBytes       int64                               `json:"large_40_to_48k_bytes"`
	Large40To48KStoredBytes int64                               `json:"large_40_to_48k_stored_bytes"`
	Large40To48KModes       map[string]valueLogRecordModeAudit  `json:"large_40_to_48k_modes,omitempty"`
	TruncatedSegments       int                                 `json:"truncated_segments,omitempty"`
	Modes                   map[string]valueLogFrameModeAudit   `json:"modes,omitempty"`
	TopRecordLengthsByBytes []valueLogRecordLengthAudit         `json:"top_record_lengths_by_bytes,omitempty"`
}

func runVlogAudit(dir string, args []string) {
	fs := flag.NewFlagSet("vlog-audit", flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: treedb vlog-audit <dir> [flags]\n\n")
		fmt.Fprintf(fs.Output(), "Audit value-log filesystem segments, GC dry-run, rewrite plan, and optional physical frame stats.\n")
		fmt.Fprintf(fs.Output(), "Frame stats reconciliation rule:\n  %s\n", frameAuditReconciliationRule)
		fmt.Fprintf(fs.Output(), "With -frame-stats, truncated/corrupt segments or unknown codec/flag frames mark complete=false and exit non-zero.\n")
		fmt.Fprintf(fs.Output(), "Unrecorded per-frame fields (never inferred from current options): zstd_level, compression_policy, dict_storage_cost.\n\n")
		fs.PrintDefaults()
	}
	rw := fs.Bool("rw", false, "Open read-write to allow recovery before auditing")
	asJSON := fs.Bool("json", false, "Emit machine-readable JSON")
	frameStats := fs.Bool("frame-stats", false, "Scan value-log records and report frame-mode + physical stream/codec/dict/reconciliation stats (exits non-zero if incomplete)")
	frameTopLengths := fs.Int("frame-top-lengths", 12, "Number of top record lengths (by retained bytes) to report with -frame-stats")
	maxSegments := fs.Int("rewrite-max-segments", 0, "Rewrite-plan selection cap in segments (0=none)")
	maxBytes := fs.Int64("rewrite-max-bytes", 0, "Rewrite-plan live-byte selection cap (0=none)")
	minStaleRatio := fs.Float64("rewrite-min-stale-ratio", 0, "Rewrite-plan minimum per-segment stale ratio (0..1)")
	minStaleBytes := fs.Int64("rewrite-min-stale-bytes", 0, "Rewrite-plan minimum per-segment stale bytes")
	stopOnFirstDuplicate := fs.Bool("rid-scan-stop-on-first-duplicate", false, "Stop the RID scan after the first duplicate is detected")
	maxTrackedRIDs := fs.Int("rid-scan-max-tracked", 0, "Maximum distinct RIDs to track in-memory during RID scan (0=unbounded exact mode; may use high memory)")
	if dir == "-h" || dir == "--help" || dir == "-help" {
		fs.Usage()
		return
	}
	_ = fs.Parse(args)

	report, err := collectValueLogAudit(dir, !*rw, treedbdb.ValueLogRewriteOnlineOptions{
		MaxSourceSegments:    *maxSegments,
		MaxSourceBytes:       *maxBytes,
		MinSegmentStaleRatio: *minStaleRatio,
		MinSegmentStaleBytes: *minStaleBytes,
	}, valueLogRIDAuditOptions{
		StopOnFirstDuplicate: *stopOnFirstDuplicate,
		MaxTrackedRIDs:       *maxTrackedRIDs,
	}, valueLogFrameScanAuditOptions{
		Enabled:    *frameStats,
		TopLengths: *frameTopLengths,
	})
	if err != nil {
		if report.FrameScan == nil {
			fatalf("ValueLog audit error: %v", err)
		}
		fmt.Fprintf(os.Stderr, "ValueLog audit error: %v\n", err)
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if encErr := enc.Encode(report); encErr != nil {
			fatalf("json encode: %v", encErr)
		}
		if err != nil || (report.FrameScan != nil && !report.FrameScan.Complete) {
			os.Exit(1)
		}
		return
	}

	fmt.Printf("dir=%s\n", report.Dir)
	fmt.Printf("main_dir=%s\n", report.MainDir)
	fmt.Printf("value_log_dir=%s\n", report.ValueLogDir)
	if strings.TrimSpace(report.LeafLogDir) != "" {
		fmt.Printf("leaf_log_dir=%s\n", report.LeafLogDir)
	}
	fmt.Printf("segments_on_disk=%d bytes_on_disk=%d\n", report.SegmentsOnDisk, report.BytesOnDisk)
	fmt.Printf("rid_scan: records=%d distinct=%d duplicates=%d first_duplicate_rid=%d max_rid=%d\n",
		report.RIDScan.Records,
		report.RIDScan.DistinctRIDs,
		report.RIDScan.DuplicateRIDs,
		report.RIDScan.FirstDuplicateRID,
		report.RIDScan.MaxRID,
	)
	if report.RIDScan.TruncatedSegments > 0 {
		fmt.Printf("rid_scan_truncated_segments=%d\n", report.RIDScan.TruncatedSegments)
	}
	if report.RIDScan.Error != "" {
		fmt.Printf("rid_scan_error=%q\n", report.RIDScan.Error)
	}
	fmt.Printf("gc_dry_run: segments_total=%d referenced=%d active=%d protected=%d eligible=%d deleted=%d bytes_total=%d bytes_referenced=%d bytes_active=%d bytes_protected=%d bytes_eligible=%d bytes_deleted=%d\n",
		report.GCDryRun.SegmentsTotal,
		report.GCDryRun.SegmentsReferenced,
		report.GCDryRun.SegmentsActive,
		report.GCDryRun.SegmentsProtected,
		report.GCDryRun.SegmentsEligible,
		report.GCDryRun.SegmentsDeleted,
		report.GCDryRun.BytesTotal,
		report.GCDryRun.BytesReferenced,
		report.GCDryRun.BytesActive,
		report.GCDryRun.BytesProtected,
		report.GCDryRun.BytesEligible,
		report.GCDryRun.BytesDeleted,
	)
	fmt.Printf("rewrite_plan: segments_total=%d selected=%d bytes_total=%d bytes_live=%d bytes_stale=%d selected_bytes_total=%d selected_bytes_live=%d selected_bytes_stale=%d source_file_ids=%v\n",
		report.RewritePlan.SegmentsTotal,
		report.RewritePlan.SegmentsSelected,
		report.RewritePlan.BytesTotal,
		report.RewritePlan.BytesLive,
		report.RewritePlan.BytesStale,
		report.RewritePlan.SelectedBytesTotal,
		report.RewritePlan.SelectedBytesLive,
		report.RewritePlan.SelectedBytesStale,
		report.RewritePlan.SourceFileIDs,
	)
	if report.FrameScan != nil {
		scan := report.FrameScan
		groupedRatio := floatRatio(scan.GroupedStoredPayload, scan.GroupedRawPayloadBytes)
		totalRaw := scan.UngroupedBytes + scan.GroupedRawPayloadBytes
		totalStored := scan.UngroupedBytes + scan.GroupedStoredPayload
		totalRatio := floatRatio(totalStored, totalRaw)
		fmt.Printf("frame_scan: complete=%v records_total=%d grouped_frames=%d grouped_subrecords=%d ungrouped_records=%d unknown_frames=%d truncated_segments=%d corrupt_segments=%d\n",
			scan.Complete,
			scan.RecordsTotal,
			scan.GroupedFrames,
			scan.GroupedSubrecords,
			scan.UngroupedRecords,
			scan.UnknownFrames,
			scan.TruncatedSegments,
			scan.CorruptSegments,
		)
		fmt.Printf("frame_scan_reconcile: reconciled=%v delta=%d file_bytes=%d header_bytes=%d encoded_bytes=%d decoded_bytes=%d padding_bytes=%d unclassified_bytes=%d rule=%q\n",
			scan.Reconciliation.Reconciled,
			scan.Reconciliation.DeltaBytes,
			scan.FileBytesTotal,
			scan.HeaderBytes,
			scan.EncodedBytes,
			scan.DecodedBytes,
			scan.PaddingBytes,
			scan.UnclassifiedBytes,
			scan.Reconciliation.Rule,
		)
		if len(scan.IncompleteReasons) > 0 {
			fmt.Printf("frame_scan_incomplete_reasons=%v\n", scan.IncompleteReasons)
		}
		fmt.Printf("frame_scan_bytes: grouped_raw=%d grouped_stored=%d grouped_ratio=%.6f ungrouped=%d total_ratio=%.6f\n",
			scan.GroupedRawPayloadBytes,
			scan.GroupedStoredPayload,
			groupedRatio,
			scan.UngroupedBytes,
			totalRatio,
		)
		fmt.Printf("frame_scan_focus: page_4096_records=%d page_4096_bytes=%d large_40_to_48k_records=%d large_40_to_48k_bytes=%d\n",
			scan.PageLike4096Records,
			scan.PageLike4096Bytes,
			scan.Large40To48KRecords,
			scan.Large40To48KBytes,
		)
		fmt.Printf("frame_scan_focus_bytes: page_4096_stored=%d page_4096_ratio=%.6f large_40_to_48k_stored=%d large_40_to_48k_ratio=%.6f\n",
			scan.PageLike4096StoredBytes,
			floatRatio(scan.PageLike4096StoredBytes, scan.PageLike4096Bytes),
			scan.Large40To48KStoredBytes,
			floatRatio(scan.Large40To48KStoredBytes, scan.Large40To48KBytes),
		)
		printRecordModeBreakdown("page_4096", scan.PageLike4096Modes)
		printRecordModeBreakdown("large_40_to_48k", scan.Large40To48KModes)
		if len(scan.Modes) > 0 {
			keys := make([]string, 0, len(scan.Modes))
			for k := range scan.Modes {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			fmt.Println("frame_scan_modes:")
			for _, k := range keys {
				mode := scan.Modes[k]
				fmt.Printf("  %s frames=%d subrecords=%d raw=%d stored=%d ratio=%.6f\n",
					k,
					mode.Frames,
					mode.Subrecords,
					mode.RawPayloadBytes,
					mode.StoredPayloadBytes,
					floatRatio(mode.StoredPayloadBytes, mode.RawPayloadBytes),
				)
			}
		}
		if len(scan.TopRecordLengthsByBytes) > 0 {
			fmt.Println("frame_scan_top_record_lengths:")
			for _, row := range scan.TopRecordLengthsByBytes {
				fmt.Printf("  len=%d records=%d raw=%d stored=%d ratio=%.6f\n",
					row.Length,
					row.Records,
					row.Bytes,
					row.StoredBytes,
					floatRatio(row.StoredBytes, row.Bytes),
				)
			}
		}
	}
	if len(report.Stats) > 0 {
		keys := make([]string, 0, len(report.Stats))
		for k := range report.Stats {
			if strings.HasPrefix(k, "treedb.") || strings.HasPrefix(k, "cosmos.db.") {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		fmt.Println("stats:")
		for _, k := range keys {
			fmt.Printf("  %s=%s\n", k, report.Stats[k])
		}
	}
	if len(report.Segments) > 0 {
		fmt.Println("segments:")
		for _, seg := range report.Segments {
			fmt.Printf("  %s bytes=%d\n", seg.Path, seg.Bytes)
		}
	}
	if err != nil || (report.FrameScan != nil && !report.FrameScan.Complete) {
		os.Exit(1)
	}
}

func collectValueLogAudit(dir string, readOnly bool, rewriteOpts treedbdb.ValueLogRewriteOnlineOptions, ridOpts valueLogRIDAuditOptions, frameOpts valueLogFrameScanAuditOptions) (report valueLogAuditReport, err error) {
	report = valueLogAuditReport{Dir: dir}
	mainDir, err := resolveTreemapMainDir(dir)
	if err != nil {
		return report, err
	}
	rootDir := resolveTreemapRootDir(filepath.Clean(dir), mainDir)
	report.MainDir = mainDir
	report.ValueLogDir = treedbdb.ValueLogDirPath(mainDir)
	report.LeafLogDir = treedbdb.LeafLogDirPath(mainDir)

	segs, bytesOnDisk, err := listValueLogSegments(report.ValueLogDir, report.LeafLogDir)
	if err != nil {
		return report, err
	}
	report.Segments = segs
	report.SegmentsOnDisk = len(segs)
	report.BytesOnDisk = bytesOnDisk
	report.RIDScan, err = scanValueLogRIDs(segs, ridOpts)
	if err != nil {
		if !frameOpts.Enabled {
			return report, err
		}
		ridErr := err
		report.RIDScan.Error = ridErr.Error()
		var frameErr error
		report.FrameScan, frameErr = scanValueLogFrames(segs, frameOpts)
		if frameErr != nil {
			return report, errors.Join(ridErr, frameErr)
		}
		if report.FrameScan != nil && report.FrameScan.Complete {
			report.FrameScan.Complete = false
			report.FrameScan.IncompleteReasons = append(report.FrameScan.IncompleteReasons, "rid_scan_error")
			sort.Strings(report.FrameScan.IncompleteReasons)
		}
		return report, ridErr
	}
	if frameOpts.Enabled {
		report.FrameScan, err = scanValueLogFrames(segs, frameOpts)
		if err != nil {
			return report, err
		}
	}

	backend, cleanup, err := treedb.OpenBackend(treedb.Options{Dir: rootDir, ReadOnly: readOnly})
	if err != nil {
		return report, err
	}
	defer func() {
		if cleanup == nil {
			return
		}
		if cerr := cleanup(); cerr != nil {
			if err == nil {
				err = cerr
			} else {
				err = errors.Join(err, cerr)
			}
		}
	}()

	report.Stats = backend.Stats()
	report.GCDryRun, err = backend.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{DryRun: true})
	if err != nil {
		return report, err
	}
	report.RewritePlan, err = backend.ValueLogRewritePlan(context.Background(), rewriteOpts)
	if err != nil {
		return report, err
	}
	return report, nil
}

func makeFrameReconciliation(fileBytes, headerBytes, encodedBytes, paddingBytes, unclassifiedBytes int64) valueLogFrameReconciliation {
	delta := fileBytes - (headerBytes + encodedBytes + paddingBytes + unclassifiedBytes)
	return valueLogFrameReconciliation{
		Rule:       frameAuditReconciliationRule,
		Reconciled: delta == 0,
		DeltaBytes: delta,
	}
}

func valueLogStreamForSegment(seg valueLogSegmentAudit) string {
	parent := filepath.Base(filepath.Dir(filepath.Clean(seg.Path)))
	if parent == "leaf_vlog" {
		return "leaf_vlog"
	}
	if fileID, ok := parseValueLogAuditFileID(seg.Name); ok {
		lane, _ := valuelog.DecodeFileID(fileID)
		if lane == valuelog.ReservedLeafLogLaneID {
			return "leaf_vlog"
		}
	}
	return "value_vlog"
}

func classifyPhysicalFrame(grouped bool, h valuelog.FrameHeader) (codecKey string, codecTag uint8, compressed bool, known bool) {
	if !grouped {
		return "raw_ungrouped", 0, false, true
	}
	if h.Flags&^(valuelog.FrameFlagCompressed|valuelog.FrameFlagHasValuePtrSummary) != 0 {
		return "grouped_unknown_flags", h.Reserved, h.Flags&valuelog.FrameFlagCompressed != 0, false
	}
	if h.Flags&valuelog.FrameFlagCompressed == 0 {
		return "grouped_raw", 0, false, true
	}
	if h.DictID != 0 {
		switch valuelog.BlockCodec(h.Reserved) {
		case valuelog.BlockCodecNone:
			return "grouped_dict_zstd", h.Reserved, true, true
		case valuelog.BlockCodecLZ4:
			return "grouped_dict_lz4", h.Reserved, true, true
		default:
			return fmt.Sprintf("grouped_dict_unknown_tag_%d", h.Reserved), h.Reserved, true, false
		}
	}
	switch valuelog.BlockCodec(h.Reserved) {
	case valuelog.BlockCodecNone:
		// decodeFramePayloadTo routes compressed DictID==0, Reserved==0 frames
		// to getNoDictDecoder() (legacy no-dictionary ZSTD). Keep codecTag=0.
		return "grouped_block_zstd", h.Reserved, true, true
	case valuelog.BlockCodecSnappy:
		return "grouped_block_snappy", h.Reserved, true, true
	case valuelog.BlockCodecLZ4:
		return "grouped_block_lz4", h.Reserved, true, true
	case valuelog.BlockCodecZSTD:
		return "grouped_block_zstd", h.Reserved, true, true
	case valuelog.BlockCodecZSTDByteSplit4:
		return "grouped_block_zstd_bytesplit4", h.Reserved, true, true
	case valuelog.BlockCodecMinLZ:
		return "grouped_block_minlz", h.Reserved, true, true
	default:
		return fmt.Sprintf("grouped_block_unknown_tag_%d", h.Reserved), h.Reserved, true, false
	}
}

type physicalBucketKey struct {
	stream          string
	codecKey        string
	codecTag        uint8
	grouped         bool
	compressed      bool
	knownCodec      bool
	dictID          uint64
	recordsPerFrame int
}

type dictAuditAgg struct {
	dictID       uint64
	codecTags    map[uint8]struct{}
	streams      map[string]struct{}
	segments     map[string]struct{}
	frames       int64
	records      int64
	headerBytes  int64
	encodedBytes int64
	decodedBytes int64
}

func scanValueLogFrames(segments []valueLogSegmentAudit, opts valueLogFrameScanAuditOptions) (*valueLogFrameScanAudit, error) {
	topN := opts.TopLengths
	if topN <= 0 {
		topN = 10
	}
	maxValueLen := int64(^uint32(0))
	if limits.MaxRecordSize > 0 {
		maxValueLen = limits.MaxRecordSize - int64(valuelog.HeaderSize)
		if maxValueLen < 0 {
			maxValueLen = 0
		}
	}
	out := &valueLogFrameScanAudit{
		Complete:          true,
		Modes:             make(map[string]valueLogFrameModeAudit),
		PageLike4096Modes: make(map[string]valueLogRecordModeAudit),
		Large40To48KModes: make(map[string]valueLogRecordModeAudit),
		Streams:           make(map[string]valueLogStreamFrameAudit),
		Segments:          make([]valueLogSegmentFrameAudit, 0, len(segments)),
		UnrecordedFields: valueLogUnrecordedFields{
			ZSTDLevel:         "unrecorded",
			CompressionPolicy: "unrecorded",
			DictStorageCost:   frameAuditDictStorageStatus,
			Note:              frameAuditUnrecordedNote,
		},
	}
	reasonSet := make(map[string]struct{})
	addReason := func(reason string) {
		out.Complete = false
		reasonSet[reason] = struct{}{}
	}
	byLength := make(map[int]valueLogRecordLengthAudit)
	addLen := func(modeKey string, rawBytes, storedBytes int64) {
		if rawBytes < 0 || rawBytes > maxValueLen {
			return
		}
		length := int(rawBytes)
		row := byLength[length]
		row.Length = length
		row.Records++
		row.Bytes += rawBytes
		row.StoredBytes += storedBytes
		byLength[length] = row
		if length == 4096 {
			out.PageLike4096Records++
			out.PageLike4096Bytes += rawBytes
			out.PageLike4096StoredBytes += storedBytes
			addRecordModeContribution(out.PageLike4096Modes, modeKey, rawBytes, storedBytes)
		}
		if length >= (40<<10) && length <= (48<<10) {
			out.Large40To48KRecords++
			out.Large40To48KBytes += rawBytes
			out.Large40To48KStoredBytes += storedBytes
			addRecordModeContribution(out.Large40To48KModes, modeKey, rawBytes, storedBytes)
		}
	}

	globalBuckets := make(map[physicalBucketKey]*valueLogFrameBucketAudit)
	dictAggs := make(map[uint64]*dictAuditAgg)
	overflowKey := physicalBucketKey{
		stream:   "overflow",
		codecKey: "overflow",
	}
	addBucket := func(dst map[physicalBucketKey]*valueLogFrameBucketAudit, key physicalBucketKey, frames, records, headerBytes, encodedBytes, decodedBytes, paddingBytes, unclassifiedBytes int64) {
		if _, exists := dst[key]; !exists && len(dst) >= maxPhysicalFrameBuckets {
			key = overflowKey
			out.BucketOverflow = true
		}
		b, exists := dst[key]
		if !exists {
			b = &valueLogFrameBucketAudit{
				Stream:          key.stream,
				CodecKey:        key.codecKey,
				CodecTag:        key.codecTag,
				Grouped:         key.grouped,
				Compressed:      key.compressed,
				KnownCodec:      key.knownCodec,
				DictID:          key.dictID,
				RecordsPerFrame: key.recordsPerFrame,
			}
			dst[key] = b
		}
		b.Frames += frames
		b.Records += records
		b.HeaderBytes += headerBytes
		b.EncodedBytes += encodedBytes
		b.DecodedBytes += decodedBytes
		b.PaddingBytes += paddingBytes
		b.UnclassifiedByte += unclassifiedBytes
	}

	var (
		payloadBuf    []byte
		offsetsBuf    [valuelog.MaxFrameK + 1]uint32
		rawLengthsBuf [valuelog.MaxFrameK]int64
		reader        *bufio.Reader
	)

	for _, seg := range segments {
		f, err := os.Open(seg.Path)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		fileSize := info.Size()
		if reader == nil {
			reader = bufio.NewReaderSize(f, 1<<20)
		} else {
			reader.Reset(f)
		}

		stream := valueLogStreamForSegment(seg)
		st := out.Streams[stream]
		if st.Modes == nil {
			st.Modes = make(map[string]valueLogFrameModeAudit)
		}
		st.Segments++
		st.FileBytesTotal += fileSize
		out.FileBytesTotal += fileSize

		segAudit := valueLogSegmentFrameAudit{
			Stream:    stream,
			Name:      seg.Name,
			Path:      seg.Path,
			FileBytes: fileSize,
		}
		segBuckets := make(map[physicalBucketKey]*valueLogFrameBucketAudit)

		var pos int64
		for {
			var header [valuelog.HeaderSize]byte
			n, err := io.ReadFull(reader, header[:])
			if err != nil {
				if errors.Is(err, io.EOF) && n == 0 {
					break
				}
				rem := fileSize - pos
				if rem < 0 {
					rem = int64(n)
				}
				segAudit.Truncated = true
				segAudit.UnclassifiedBytes += rem
				st.TruncatedSegments++
				st.UnclassifiedBytes += rem
				out.TruncatedSegments++
				out.UnclassifiedBytes += rem
				addReason("truncated_segment")
				break
			}
			valueLen := int64(binary.LittleEndian.Uint32(header[16:20]))
			if valueLen > maxValueLen {
				_ = f.Close()
				return nil, valuelog.ErrRecordTooLarge
			}
			if header[4] != valuelog.Version {
				rem := fileSize - pos
				if rem < 0 {
					rem = int64(valuelog.HeaderSize)
				}
				segAudit.Corrupt = true
				segAudit.UnclassifiedBytes += rem
				st.CorruptSegments++
				st.UnclassifiedBytes += rem
				out.CorruptSegments++
				out.UnclassifiedBytes += rem
				addReason("corrupt_frame")
				break
			}
			payloadLen := int(valueLen)
			if cap(payloadBuf) < payloadLen {
				payloadBuf = make([]byte, payloadLen)
			}
			payload := payloadBuf[:payloadLen]
			if _, err := io.ReadFull(reader, payload); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					rem := fileSize - pos
					if rem < 0 {
						rem = int64(valuelog.HeaderSize)
					}
					segAudit.Truncated = true
					segAudit.UnclassifiedBytes += rem
					st.TruncatedSegments++
					st.UnclassifiedBytes += rem
					out.TruncatedSegments++
					out.UnclassifiedBytes += rem
					addReason("truncated_segment")
					break
				}
				_ = f.Close()
				return nil, err
			}
			recSpanBytes := int64(valuelog.HeaderSize) + valueLen
			pos += recSpanBytes

			flags := header[5]
			if flags&^recordFlagGroupedAudit != 0 {
				segAudit.Corrupt = true
				segAudit.UnclassifiedBytes += recSpanBytes
				st.CorruptSegments++
				st.UnclassifiedBytes += recSpanBytes
				out.CorruptSegments++
				out.UnclassifiedBytes += recSpanBytes
				rem := fileSize - pos
				if rem > 0 {
					segAudit.UnclassifiedBytes += rem
					st.UnclassifiedBytes += rem
					out.UnclassifiedBytes += rem
				}
				addReason("corrupt_frame")
				break
			}

			if flags&recordFlagGroupedAudit == 0 {
				hdrBytes := int64(valuelog.HeaderSize)
				encBytes := valueLen
				out.RecordsTotal++
				out.UngroupedRecords++
				out.UngroupedBytes += valueLen
				out.HeaderBytes += hdrBytes
				out.EncodedBytes += encBytes
				out.DecodedBytes += valueLen
				addLen("raw_ungrouped", valueLen, valueLen)

				mode := out.Modes["raw_ungrouped"]
				mode.Frames++
				mode.Subrecords++
				mode.RawPayloadBytes += valueLen
				mode.StoredPayloadBytes += valueLen
				out.Modes["raw_ungrouped"] = mode

				sMode := st.Modes["raw_ungrouped"]
				sMode.Frames++
				sMode.Subrecords++
				sMode.RawPayloadBytes += valueLen
				sMode.StoredPayloadBytes += valueLen
				st.Modes["raw_ungrouped"] = sMode
				st.Frames++
				st.Records++
				st.HeaderBytes += hdrBytes
				st.EncodedBytes += encBytes
				st.DecodedBytes += valueLen

				segAudit.Frames++
				segAudit.Records++
				segAudit.HeaderBytes += hdrBytes
				segAudit.EncodedBytes += encBytes
				segAudit.DecodedBytes += valueLen

				bk := physicalBucketKey{
					stream:          stream,
					codecKey:        "raw_ungrouped",
					codecTag:        0,
					grouped:         false,
					compressed:      false,
					knownCodec:      true,
					dictID:          0,
					recordsPerFrame: 1,
				}
				addBucket(globalBuckets, bk, 1, 1, hdrBytes, encBytes, valueLen, 0, 0)
				addBucket(segBuckets, bk, 1, 1, hdrBytes, encBytes, valueLen, 0, 0)
				continue
			}

			// Parse grouped frame header and tables in place (zero payload copy, zero slice allocs).
			if len(payload) < valuelog.FrameHeaderSize || payload[0] != valuelog.FrameVersion {
				segAudit.Corrupt = true
				segAudit.UnclassifiedBytes += recSpanBytes
				st.CorruptSegments++
				st.UnclassifiedBytes += recSpanBytes
				out.CorruptSegments++
				out.UnclassifiedBytes += recSpanBytes
				if rem := fileSize - pos; rem > 0 {
					segAudit.UnclassifiedBytes += rem
					st.UnclassifiedBytes += rem
					out.UnclassifiedBytes += rem
				}
				addReason("corrupt_frame")
				break
			}
			k := int(payload[2])
			headerEnd := valuelog.FrameHeaderSize + (k * 8) + ((k + 1) * 4)
			if k <= 0 || k > valuelog.MaxFrameK || len(payload) < headerEnd {
				segAudit.Corrupt = true
				segAudit.UnclassifiedBytes += recSpanBytes
				st.CorruptSegments++
				st.UnclassifiedBytes += recSpanBytes
				out.CorruptSegments++
				out.UnclassifiedBytes += recSpanBytes
				if rem := fileSize - pos; rem > 0 {
					segAudit.UnclassifiedBytes += rem
					st.UnclassifiedBytes += rem
					out.UnclassifiedBytes += rem
				}
				addReason("corrupt_frame")
				break
			}
			frameHeader := valuelog.FrameHeader{
				Version:  payload[0],
				Flags:    payload[1],
				K:        uint8(k),
				Reserved: payload[3],
				DictID:   binary.LittleEndian.Uint64(payload[4:12]),
			}
			off := valuelog.FrameHeaderSize
			badFrame := false
			for i := 0; i < k; i++ {
				if binary.LittleEndian.Uint64(payload[off:off+8]) == 0 {
					badFrame = true
					break
				}
				off += 8
			}
			prev := uint32(0)
			if !badFrame {
				for i := 0; i <= k; i++ {
					cur := binary.LittleEndian.Uint32(payload[off : off+4])
					if cur < prev {
						badFrame = true
						break
					}
					offsetsBuf[i] = cur
					prev = cur
					off += 4
				}
			}
			storedPayloadBytes := int64(len(payload) - headerEnd)
			if badFrame || (storedPayloadBytes == 0 && offsetsBuf[k] != 0) {
				segAudit.Corrupt = true
				segAudit.UnclassifiedBytes += recSpanBytes
				st.CorruptSegments++
				st.UnclassifiedBytes += recSpanBytes
				out.CorruptSegments++
				out.UnclassifiedBytes += recSpanBytes
				if rem := fileSize - pos; rem > 0 {
					segAudit.UnclassifiedBytes += rem
					st.UnclassifiedBytes += rem
					out.UnclassifiedBytes += rem
				}
				addReason("corrupt_frame")
				break
			}

			codecKey, codecTag, compressed, knownCodec := classifyPhysicalFrame(true, frameHeader)
			if !knownCodec {
				// Valid frame framing, unrecognized codec tag or flags: charge the full
				// frame span to unclassified_bytes (no double-counting) and continue
				// scanning remaining frames so the operator gets a complete diagnostic.
				out.UnknownFrames++
				out.UnclassifiedBytes += recSpanBytes
				st.UnknownFrames++
				st.UnclassifiedBytes += recSpanBytes
				segAudit.UnknownFrames++
				segAudit.UnclassifiedBytes += recSpanBytes
				if frameHeader.Flags&^valuelog.FrameFlagCompressed != 0 {
					addReason("unknown_frame_flags")
				} else {
					addReason("unknown_codec_tag")
				}
				bk := physicalBucketKey{
					stream:          stream,
					codecKey:        codecKey,
					codecTag:        codecTag,
					grouped:         true,
					compressed:      compressed,
					knownCodec:      false,
					dictID:          frameHeader.DictID,
					recordsPerFrame: k,
				}
				addBucket(globalBuckets, bk, 1, int64(k), 0, 0, 0, 0, recSpanBytes)
				addBucket(segBuckets, bk, 1, int64(k), 0, 0, 0, 0, recSpanBytes)
				continue
			}

			hdrBytes := int64(valuelog.HeaderSize) + int64(headerEnd)
			rawPayloadBytes := int64(offsetsBuf[k])
			subrecords := int64(k)

			out.RecordsTotal += subrecords
			out.GroupedFrames++
			out.GroupedSubrecords += subrecords
			out.GroupedRawPayloadBytes += rawPayloadBytes
			out.GroupedStoredPayload += storedPayloadBytes
			out.HeaderBytes += hdrBytes
			out.EncodedBytes += storedPayloadBytes
			out.DecodedBytes += rawPayloadBytes

			// Preserve existing aggregate Modes keys and grouped_dict semantics.
			modeKey := groupedFrameModeName(frameHeader)
			mode := out.Modes[modeKey]
			mode.Frames++
			mode.Subrecords += subrecords
			mode.RawPayloadBytes += rawPayloadBytes
			mode.StoredPayloadBytes += storedPayloadBytes
			out.Modes[modeKey] = mode

			sMode := st.Modes[codecKey]
			sMode.Frames++
			sMode.Subrecords += subrecords
			sMode.RawPayloadBytes += rawPayloadBytes
			sMode.StoredPayloadBytes += storedPayloadBytes
			st.Modes[codecKey] = sMode
			st.Frames++
			st.Records += subrecords
			st.HeaderBytes += hdrBytes
			st.EncodedBytes += storedPayloadBytes
			st.DecodedBytes += rawPayloadBytes

			segAudit.Frames++
			segAudit.Records += subrecords
			segAudit.HeaderBytes += hdrBytes
			segAudit.EncodedBytes += storedPayloadBytes
			segAudit.DecodedBytes += rawPayloadBytes

			bk := physicalBucketKey{
				stream:          stream,
				codecKey:        codecKey,
				codecTag:        codecTag,
				grouped:         true,
				compressed:      compressed,
				knownCodec:      true,
				dictID:          frameHeader.DictID,
				recordsPerFrame: k,
			}
			addBucket(globalBuckets, bk, 1, subrecords, hdrBytes, storedPayloadBytes, rawPayloadBytes, 0, 0)
			addBucket(segBuckets, bk, 1, subrecords, hdrBytes, storedPayloadBytes, rawPayloadBytes, 0, 0)

			if frameHeader.DictID != 0 {
				da, ok := dictAggs[frameHeader.DictID]
				if !ok {
					da = &dictAuditAgg{
						dictID:    frameHeader.DictID,
						codecTags: make(map[uint8]struct{}),
						streams:   make(map[string]struct{}),
						segments:  make(map[string]struct{}),
					}
					dictAggs[frameHeader.DictID] = da
				}
				da.codecTags[codecTag] = struct{}{}
				da.streams[stream] = struct{}{}
				da.segments[seg.Path] = struct{}{}
				da.frames++
				da.records += subrecords
				da.headerBytes += hdrBytes
				da.encodedBytes += storedPayloadBytes
				da.decodedBytes += rawPayloadBytes
			}

			recordRawLengths := rawLengthsBuf[:k]
			for i := 0; i < k; i++ {
				recordRawLengths[i] = int64(offsetsBuf[i+1] - offsetsBuf[i])
			}
			recordStoredShares := apportionStoredBytesByRaw(recordRawLengths, storedPayloadBytes)
			for i := 0; i < k; i++ {
				addLen(modeKey, recordRawLengths[i], recordStoredShares[i])
			}
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		segAudit.Reconciliation = makeFrameReconciliation(segAudit.FileBytes, segAudit.HeaderBytes, segAudit.EncodedBytes, segAudit.PaddingBytes, segAudit.UnclassifiedBytes)
		if !segAudit.Reconciliation.Reconciled {
			addReason("reconciliation_mismatch")
		}
		segAudit.Buckets = sortedFrameBuckets(segBuckets)
		out.Segments = append(out.Segments, segAudit)
		out.Streams[stream] = st
	}

	// Finalize per-stream reconciliation.
	for name, st := range out.Streams {
		st.Reconciliation = makeFrameReconciliation(st.FileBytesTotal, st.HeaderBytes, st.EncodedBytes, st.PaddingBytes, st.UnclassifiedBytes)
		if !st.Reconciliation.Reconciled {
			addReason("reconciliation_mismatch")
		}
		out.Streams[name] = st
	}

	out.PhysicalBuckets = sortedFrameBuckets(globalBuckets)
	if len(dictAggs) > 0 {
		out.Dictionaries = make([]valueLogDictFrameAudit, 0, len(dictAggs))
		for _, da := range dictAggs {
			tags := make([]int, 0, len(da.codecTags))
			for tag := range da.codecTags {
				tags = append(tags, int(tag))
			}
			sort.Ints(tags)
			streams := make([]string, 0, len(da.streams))
			for s := range da.streams {
				streams = append(streams, s)
			}
			sort.Strings(streams)
			out.Dictionaries = append(out.Dictionaries, valueLogDictFrameAudit{
				DictID:            da.dictID,
				CodecTags:         tags,
				Streams:           streams,
				Segments:          len(da.segments),
				Frames:            da.frames,
				Records:           da.records,
				HeaderBytes:       da.headerBytes,
				EncodedBytes:      da.encodedBytes,
				DecodedBytes:      da.decodedBytes,
				StorageCostStatus: frameAuditDictStorageStatus,
			})
		}
		sort.Slice(out.Dictionaries, func(i, j int) bool { return out.Dictionaries[i].DictID < out.Dictionaries[j].DictID })
	}

	sort.Slice(out.Segments, func(i, j int) bool {
		if out.Segments[i].Stream == out.Segments[j].Stream {
			return out.Segments[i].Name < out.Segments[j].Name
		}
		return out.Segments[i].Stream < out.Segments[j].Stream
	})

	out.Reconciliation = makeFrameReconciliation(out.FileBytesTotal, out.HeaderBytes, out.EncodedBytes, out.PaddingBytes, out.UnclassifiedBytes)
	if !out.Reconciliation.Reconciled {
		addReason("reconciliation_mismatch")
	}
	if len(reasonSet) > 0 {
		out.IncompleteReasons = make([]string, 0, len(reasonSet))
		for r := range reasonSet {
			out.IncompleteReasons = append(out.IncompleteReasons, r)
		}
		sort.Strings(out.IncompleteReasons)
	}

	lengths := make([]valueLogRecordLengthAudit, 0, len(byLength))
	for _, row := range byLength {
		lengths = append(lengths, row)
	}
	sort.Slice(lengths, func(i, j int) bool {
		if lengths[i].Bytes == lengths[j].Bytes {
			return lengths[i].Length < lengths[j].Length
		}
		return lengths[i].Bytes > lengths[j].Bytes
	})
	if len(lengths) > topN {
		lengths = lengths[:topN]
	}
	out.TopRecordLengthsByBytes = lengths
	return out, nil
}

func sortedFrameBuckets(m map[physicalBucketKey]*valueLogFrameBucketAudit) []valueLogFrameBucketAudit {
	if len(m) == 0 {
		return nil
	}
	out := make([]valueLogFrameBucketAudit, 0, len(m))
	for _, b := range m {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Stream != out[j].Stream {
			return out[i].Stream < out[j].Stream
		}
		if out[i].CodecKey != out[j].CodecKey {
			return out[i].CodecKey < out[j].CodecKey
		}
		if out[i].DictID != out[j].DictID {
			return out[i].DictID < out[j].DictID
		}
		if out[i].CodecTag != out[j].CodecTag {
			return out[i].CodecTag < out[j].CodecTag
		}
		return out[i].RecordsPerFrame < out[j].RecordsPerFrame
	})
	return out
}

func groupedFrameModeName(h valuelog.FrameHeader) string {
	if h.Flags&valuelog.FrameFlagCompressed == 0 {
		return "grouped_raw"
	}
	if h.DictID != 0 {
		return "grouped_dict"
	}
	switch valuelog.BlockCodec(h.Reserved) {
	case valuelog.BlockCodecSnappy:
		return "grouped_block_snappy"
	case valuelog.BlockCodecLZ4:
		return "grouped_block_lz4"
	case valuelog.BlockCodecZSTD:
		return "grouped_block_zstd"
	case valuelog.BlockCodecZSTDByteSplit4:
		return "grouped_block_zstd_bytesplit4"
	case valuelog.BlockCodecMinLZ:
		return "grouped_block_minlz"
	case valuelog.BlockCodecNone:
		return "grouped_block_none"
	default:
		return fmt.Sprintf("grouped_block_codec_%d", h.Reserved)
	}
}

func floatRatio(num, den int64) float64 {
	if den <= 0 {
		return 0
	}
	return float64(num) / float64(den)
}

func addRecordModeContribution(dst map[string]valueLogRecordModeAudit, modeKey string, rawBytes, storedBytes int64) {
	row := dst[modeKey]
	row.Records++
	row.RawPayloadBytes += rawBytes
	row.StoredPayloadBytes += storedBytes
	dst[modeKey] = row
}

func apportionStoredBytesByRaw(rawLengths []int64, storedTotal int64) []int64 {
	if len(rawLengths) == 0 {
		return nil
	}
	shares := make([]int64, len(rawLengths))
	if storedTotal <= 0 {
		return shares
	}
	var rawTotal int64
	for _, n := range rawLengths {
		if n > 0 {
			rawTotal += n
		}
	}
	if rawTotal <= 0 {
		shares[len(shares)-1] = storedTotal
		return shares
	}
	type remainder struct {
		idx  int
		frac int64
		raw  int64
	}
	ranked := make([]remainder, 0, len(rawLengths))
	var assigned int64
	den := big.NewInt(rawTotal)
	var numerBig big.Int
	var nBig big.Int
	var baseBig big.Int
	var remBig big.Int
	maxSafeN := int64(math.MaxInt64)
	if storedTotal > 0 {
		maxSafeN = math.MaxInt64 / storedTotal
	}
	for i, n := range rawLengths {
		if n <= 0 {
			continue
		}
		var base int64
		var frac int64
		if n <= maxSafeN {
			numer := storedTotal * n
			base = numer / rawTotal
			frac = numer % rawTotal
		} else {
			numerBig.SetInt64(storedTotal)
			nBig.SetInt64(n)
			numerBig.Mul(&numerBig, &nBig)
			baseBig.QuoRem(&numerBig, den, &remBig)
			base = baseBig.Int64()
			frac = remBig.Int64()
		}
		shares[i] = base
		assigned += base
		ranked = append(ranked, remainder{
			idx:  i,
			frac: frac,
			raw:  n,
		})
	}
	leftover := storedTotal - assigned
	if leftover <= 0 || len(ranked) == 0 {
		return shares
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].frac == ranked[j].frac {
			if ranked[i].raw == ranked[j].raw {
				return ranked[i].idx < ranked[j].idx
			}
			return ranked[i].raw > ranked[j].raw
		}
		return ranked[i].frac > ranked[j].frac
	})
	if maxLeftover := int64(len(ranked)); leftover > maxLeftover {
		leftover = maxLeftover
	}
	for i := int64(0); i < leftover; i++ {
		idx := ranked[i].idx
		shares[idx]++
	}
	return shares
}

func printRecordModeBreakdown(label string, modes map[string]valueLogRecordModeAudit) {
	if len(modes) == 0 {
		return
	}
	keys := make([]string, 0, len(modes))
	for k := range modes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Printf("frame_scan_focus_modes(%s):\n", label)
	for _, k := range keys {
		row := modes[k]
		fmt.Printf("  %s records=%d raw=%d stored=%d ratio=%.6f\n",
			k,
			row.Records,
			row.RawPayloadBytes,
			row.StoredPayloadBytes,
			floatRatio(row.StoredPayloadBytes, row.RawPayloadBytes),
		)
	}
}

func resolveTreemapMainDir(dir string) (string, error) {
	clean := filepath.Clean(dir)
	info, err := os.Stat(clean)
	if err == nil && info.IsDir() {
		if _, err := os.Stat(filepath.Join(clean, "index.db")); err == nil {
			return clean, nil
		}
	}
	return "", fmt.Errorf("could not resolve database dir (missing index.db) under %q", dir)
}

func resolveTreemapRootDir(inputDir, _ string) string {
	return filepath.Clean(inputDir)
}

func listValueLogSegments(dirs ...string) ([]valueLogSegmentAudit, int64, error) {
	var (
		segs  []valueLogSegmentAudit
		total int64
	)
	for _, dir := range dirs {
		if strings.TrimSpace(dir) == "" {
			continue
		}
		info, err := os.Stat(dir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, 0, err
		}
		if !info.IsDir() {
			return nil, 0, fmt.Errorf("value-log dir is not a directory: %s", dir)
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, 0, err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !strings.HasPrefix(name, "value-") || !strings.HasSuffix(name, ".log") {
				continue
			}
			path := filepath.Join(dir, name)
			stat, err := entry.Info()
			if err != nil {
				return nil, 0, err
			}
			segs = append(segs, valueLogSegmentAudit{
				Name:  name,
				Path:  path,
				Bytes: stat.Size(),
			})
			total += stat.Size()
		}
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].Name == segs[j].Name {
			return segs[i].Path < segs[j].Path
		}
		return segs[i].Name < segs[j].Name
	})
	return segs, total, nil
}

func scanValueLogRIDs(segments []valueLogSegmentAudit, opts valueLogRIDAuditOptions) (valueLogRIDAudit, error) {
	var report valueLogRIDAudit
	seen := make(map[uint64]struct{})
	for _, seg := range segments {
		fileID, ok := parseValueLogAuditFileID(seg.Name)
		if !ok {
			continue
		}
		reader, err := valuelog.NewReader(seg.Path, fileID)
		if err != nil {
			return report, err
		}
		reader.DisableValueDecode()
		for {
			rid, _, _, err := reader.ReadNext()
			if err == nil {
				report.Records++
				if rid > report.MaxRID {
					report.MaxRID = rid
				}
				if _, ok := seen[rid]; ok {
					report.DuplicateRIDs++
					if report.FirstDuplicateRID == 0 {
						report.FirstDuplicateRID = rid
					}
					if opts.StopOnFirstDuplicate {
						_ = reader.Close()
						report.DistinctRIDs = len(seen)
						return report, nil
					}
				} else {
					if opts.MaxTrackedRIDs > 0 && len(seen) >= opts.MaxTrackedRIDs {
						_ = reader.Close()
						return report, fmt.Errorf("rid scan exceeded max tracked rids: max=%d", opts.MaxTrackedRIDs)
					}
					seen[rid] = struct{}{}
				}
				continue
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				report.TruncatedSegments++
				break
			}
			_ = reader.Close()
			return report, err
		}
		if err := reader.Close(); err != nil {
			return report, err
		}
	}
	report.DistinctRIDs = len(seen)
	return report, nil
}

func parseValueLogAuditFileID(name string) (uint32, bool) {
	if !strings.HasPrefix(name, "value-") || !strings.HasSuffix(name, ".log") {
		return 0, false
	}
	rest := strings.TrimSuffix(strings.TrimPrefix(name, "value-"), ".log")
	if strings.HasPrefix(rest, "l") {
		parts := strings.SplitN(strings.TrimPrefix(rest, "l"), "-", 2)
		if len(parts) != 2 {
			return 0, false
		}
		lane, err := strconv.ParseUint(parts[0], 10, 32)
		if err != nil {
			return 0, false
		}
		seq, err := strconv.ParseUint(parts[1], 10, 32)
		if err != nil {
			return 0, false
		}
		fileID, err := valuelog.EncodeFileID(uint32(lane), uint32(seq))
		if err != nil {
			return 0, false
		}
		return fileID, true
	}
	seq, err := strconv.ParseUint(rest, 10, 32)
	if err != nil {
		return 0, false
	}
	fileID, err := valuelog.EncodeFileID(0, uint32(seq))
	if err != nil {
		return 0, false
	}
	return fileID, true
}
