"""Run from checkout after loaded_footprint_probe.py. Data gathered after final disk sample."""
from pathlib import Path
p = Path('internal/compactioncert/scenarios.go')
s = p.read_text()
needle = 'footprintAudit.report(res.ID)'
assert s.count(needle)==1
s=s.replace(needle, needle+'\n\t\tif valueReport != "" { fmt.Println("footprint values", valueReport) }')
needle='var footprintAudit *footprintProbeAudit'
assert s.count(needle)==1
s=s.replace(needle, 'var valueReport string\n\t'+needle)
needle = '\treturn nil\n}\n\nvar ('
assert s.count(needle) == 1
s = s.replace(needle, '''    if probe != nil && ctx.Err() == nil {
        probeCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
        valueReport = reopenedDB.FootprintProbeValues(probeCtx)
        cancel()
    }
''' + needle)
p.write_text(s)
Path('engine/db/footprint_probe_values.go').write_text('''package db

import (
    "context"
    "encoding/json"
    "fmt"

    "treedb.dev/engine/page"
    "treedb.dev/internal/node"
    "treedb.dev/internal/tree"
    "treedb.dev/internal/valuelog"
)

func (db *DB) FootprintProbeValues(ctx context.Context) string {
    snap := db.AcquireSnapshot()
    if snap == nil { return "snapshot unavailable" }
    defer snap.Close()
    roots, err := maintenanceRootsForSnapshotWithContext(ctx,snap)
    if err != nil { return err.Error() }
    type key struct { id uint32; off uint64 }
    type frame struct { ptr page.ValuePtr; used [valuelog.MaxFrameK]bool }
    type counts struct {
        FileBytes, LiveFrames, LiveFrameBytes, LiveSlots, LiveRawBytes, DeadSlots, DeadRawBytes, EstDeadPayload, DuplicateRefs, PartialFrames, MaxK int64
    }
    report := struct{
        Seq uint64
        ByFile map[uint32]*counts
        Total counts
    }{Seq:snap.state.CommitSeq, ByFile:make(map[uint32]*counts)}
    frames := make(map[key]*frame)
    for _, root := range dedupeMaintenanceRootsByRootID(roots) {
        if root.rootID==0 { continue }
        it := tree.New(snap.idx.pager,&snap.reader,root.rootID).IteratorWithOptions(nil,nil,tree.IteratorOptions{Mode:tree.IteratorModePointerProjection})
        for ; it.Valid(); it.Next() {
            if ctx.Err()!=nil { _=it.Close(); return ctx.Err().Error() }
            _, ptr, flags := it.UnsafeEntry()
            if flags&node.FlagPointer==0 || !page.IsValueLogFileID(ptr.FileID) { continue }
            k:=key{ptr.FileID,ptr.Offset}
            if frames[k]==nil { frames[k]=&frame{ptr:ptr} }
            idx:=page.ValuePtrSubIndex(ptr)
            if int(idx)>=valuelog.MaxFrameK { _=it.Close(); return "bad slot" }
            if frames[k].used[idx] { report.Total.DuplicateRefs++ }
            frames[k].used[idx]=true
        }
        err=it.Error()
        _=it.Close()
        if err!=nil { return err.Error() }
    }
    for k,fr:=range frames {
        if ctx.Err()!=nil { return ctx.Err().Error() }
        file:=snap.state.ValueLogSet.Files[k.id]
        if file==nil || file.File==nil { return fmt.Sprintf("no local file %d", k.id) }
        raw,err:=readRawRecord(file.File,fr.ptr)
        if err!=nil { return err.Error() }
        h,_,offs,payload,err:=valuelog.DecodeFrame(raw[valuelog.HeaderSize:])
        if err!=nil { return err.Error() }
        if report.ByFile[k.id]==nil {
            report.ByFile[k.id]=&counts{FileBytes:file.SizeBestEffort()}
            report.Total.FileBytes+=report.ByFile[k.id].FileBytes
        }
        for _,v:=range []*counts{report.ByFile[k.id], &report.Total} {
            v.LiveFrames++
            v.LiveFrameBytes+=int64(len(raw))
            v.MaxK=max(v.MaxK,int64(h.K))
            var dead int64
            for i:=0;i<int(h.K);i++ {
                size:=int64(offs[i+1]-offs[i])
                if fr.used[i] { v.LiveSlots++; v.LiveRawBytes+=size } else { v.DeadSlots++; dead+=size }
            }
            if dead!=0 {
                v.PartialFrames++
                v.DeadRawBytes+=dead
                v.EstDeadPayload+=int64(len(payload))*dead/int64(offs[h.K])
            }
        }
    }
    b,err:=json.Marshal(report)
    if err!=nil { return err.Error() }
    return string(b)
}
''')
