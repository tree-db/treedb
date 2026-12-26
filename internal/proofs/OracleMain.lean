/-
  TreeDB Lean 4 Persistent NDJSON Oracle Server (`treedb-lean-oracle`)
  ====================================================================
  Reads NDJSON request lines from stdin, dispatches to the 8 domain handlers
  (plus built-in `"ping"`), flushes one JSON response line per request to stdout,
  and exits 0 on clean EOF.
-/

import TreedbProofs
import TreedbProofs.OracleJSON

open TreeDBProofs
open TreeDBProofs.OracleJSON

private def okResponse (id : Int) (result : Json) : String :=
  Json.render (.obj [
    ("id", .num id),
    ("ok", .bool true),
    ("result", result)
  ])

private def errResponse (id : Int) (msg : String) : String :=
  Json.render (.obj [
    ("id", .num id),
    ("ok", .bool false),
    ("error", .str msg)
  ])

private def dispatchDomain (domain op : String) (payload : Json) : Except String Json :=
  match domain with
  | "ping" =>
    match op with
    | "" =>
      .ok (.obj [
        ("protocol", .str "treedb-lean-oracle/v1"),
        ("lean_version", .str Lean.versionString)
      ])
    | "echo" => .ok payload
    | _ => .error s!"unsupported ping op: {op}"
  | "crc" => CRC.handleOracle op payload
  | "command_wal" => CommandWAL.handleOracle op payload
  | "capsule_storeid" => CapsuleStoreID.handleOracle op payload
  | "cow_prefix" => COWFrontiers.handleOracle op payload
  | "cache_snapshot" => Contracts.handleOracle op payload
  | "crash_protocol" => CrashProtocol.handleOracle op payload
  | "compaction_liveness" => CompactionLiveness.handleOracle op payload
  | "twig_frontiers" => TwigFrontiers.handleOracle op payload
  | _ => .error s!"unknown domain: {domain}"

private def handleLine (line : String) : String :=
  match OracleJSON.parse line with
  | .error e => errResponse 0 s!"invalid json: {e}"
  | .ok req =>
    let id : Int :=
      match req.getObjVal? "id" >>= Json.getInt? with
      | some n => if n ≥ 0 then n else 0
      | none => 0
    match req.getObjVal? "domain" >>= Json.getStr? with
    | none => errResponse id "missing or non-string 'domain' field"
    | some domain =>
      let op : String :=
        match req.getObjVal? "op" >>= Json.getStr? with
        | some s => s
        | none => ""
      let payload : Json :=
        match req.getObjVal? "payload" with
        | some p => p
        | none => .null
      match dispatchDomain domain op payload with
      | .ok res => okResponse id res
      | .error msg => errResponse id msg

def main : IO UInt32 := do
  let stdin ← IO.getStdin
  let stdout ← IO.getStdout
  while true do
    let line ← stdin.getLine
    if line.isEmpty then
      break
    let resp := handleLine line
    stdout.putStrLn resp
    stdout.flush
  return 0
