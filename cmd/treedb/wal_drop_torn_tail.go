package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	treedbdb "treedb.dev/engine/db"
)

func runWALDropTornTail(dir string, args []string) {
	fs := flag.NewFlagSet("wal-drop-torn-tail", flag.ExitOnError)
	apply := fs.Bool("apply", false, "Explicitly drop the single terminal torn durable WAL record (never automatic; requires -backup)")
	backupPath := fs.String("backup", "", "Path to write and fsync a backup copy of the removed raw bytes before mutating the segment (required with -apply)")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON output")
	_ = fs.Parse(args)

	mainDir := resolveMainDBDir(resolveTreeDBRootDir(dir))
	opts := treedbdb.Options{
		Dir: mainDir,
	}

	if !*apply {
		plan, err := treedbdb.InspectTerminalTornDurableWALRecord(opts)
		if err != nil {
			fatalf("wal-drop-torn-tail inspect failed: %v", err)
		}
		if *jsonOut {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(plan); err != nil {
				fatalf("encode json: %v", err)
			}
			return
		}
		fmt.Printf("Terminal torn durable WAL tail found (read-only preview; no bytes modified):\n")
		fmt.Printf("  segment:          %s\n", plan.Segment)
		fmt.Printf("  segment_path:     %s\n", plan.SegmentPath)
		fmt.Printf("  lsn:              %d\n", plan.LSN)
		fmt.Printf("  durable_frontier: %d\n", plan.DurableFrontier)
		fmt.Printf("  applied_lsn:      %d\n", plan.AppliedLSN)
		fmt.Printf("  logical_range:    %d..%d\n", plan.StartOffset, plan.EndOffset)
		fmt.Printf("  physical_range:   %d..%d (%d bytes, fixed_wal=%t)\n", plan.PhysicalStart, plan.PhysicalEnd, plan.RemovedBytes, plan.IsFixedWAL)
		fmt.Printf("  warning:          %s\n", plan.Warning)
		fmt.Printf("\nTo drop ONLY this terminal torn record, re-run with: -apply -backup <path>\n")
		return
	}

	if *backupPath == "" {
		fatalf("wal-drop-torn-tail -apply requires -backup <path>")
	}
	res, err := treedbdb.DropTerminalTornDurableWALRecord(opts, *backupPath)
	if err != nil {
		fatalf("wal-drop-torn-tail apply failed: %v", err)
	}
	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fatalf("encode json: %v", err)
		}
		return
	}
	fmt.Printf("Dropped terminal torn durable WAL tail:\n")
	fmt.Printf("  segment:          %s\n", res.Segment)
	fmt.Printf("  segment_path:     %s\n", res.SegmentPath)
	fmt.Printf("  lsn:              %d\n", res.LSN)
	fmt.Printf("  durable_frontier: %d\n", res.DurableFrontier)
	fmt.Printf("  applied_lsn:      %d\n", res.AppliedLSN)
	fmt.Printf("  logical_range:    %d..%d\n", res.StartOffset, res.EndOffset)
	fmt.Printf("  physical_range:   %d..%d (%d bytes, fixed_wal=%t)\n", res.PhysicalStart, res.PhysicalEnd, res.RemovedBytes, res.IsFixedWAL)
	fmt.Printf("  backup_path:      %s\n", res.BackupPath)
	fmt.Printf("  warning:          %s\n", res.Warning)
}
