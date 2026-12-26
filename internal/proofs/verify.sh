#!/usr/bin/env bash
set -euo pipefail

PROOFS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

trim_ascii_ws() {
  local LC_ALL=C
  local ws=$' \t\r\n\v\f'
  local s="$1"
  s="${s#"${s%%[!$ws]*}"}"
  s="${s%"${s##*[!$ws]}"}"
  printf '%s' "$s"
}

is_valid_toolchain_spec() {
  local LC_ALL=C
  local s="$1"
  [ -n "$s" ] && [ "$s" != "." ] && [ "$s" != ".." ] && [[ "$s" != *..* ]] && [[ "$s" != *\\* ]] && [[ "$s" != *[![:graph:]]* ]]
}

if [ -n "${HOME:-}" ] && [ -d "$HOME/.elan/bin" ]; then
  export PATH="$HOME/.elan/bin${PATH:+:$PATH}"
fi

if ! command -v lean >/dev/null 2>&1 || ! command -v lake >/dev/null 2>&1; then
  if [ -n "${HOME:-}" ] && [ -f "$PROOFS_DIR/lean-toolchain" ] && [ -r "$PROOFS_DIR/lean-toolchain" ]; then
    RAW_TOOLCHAIN=""
    if ! IFS= read -r -d '' RAW_TOOLCHAIN < "$PROOFS_DIR/lean-toolchain"; then
      RAW_TOOLCHAIN="$(trim_ascii_ws "$RAW_TOOLCHAIN")"
      if is_valid_toolchain_spec "$RAW_TOOLCHAIN"; then
        ENCODED_TOOLCHAIN="${RAW_TOOLCHAIN//\//--}"
        ENCODED_TOOLCHAIN="${ENCODED_TOOLCHAIN//:/---}"
        if [ -n "$ENCODED_TOOLCHAIN" ] && [ "$ENCODED_TOOLCHAIN" != "." ] && [ "$ENCODED_TOOLCHAIN" != ".." ] && [[ "$ENCODED_TOOLCHAIN" != */* ]]; then
          CAND_BIN="$HOME/.elan/toolchains/$ENCODED_TOOLCHAIN/bin"
          if [ -f "$CAND_BIN/lean" ] && [ -x "$CAND_BIN/lean" ] && [ -f "$CAND_BIN/lake" ] && [ -x "$CAND_BIN/lake" ]; then
            export PATH="$CAND_BIN${PATH:+:$PATH}"
          fi
        fi
      fi
    fi
  fi
fi

if ! command -v lean >/dev/null 2>&1 || ! command -v lake >/dev/null 2>&1; then
  echo "ERROR: lean/lake not found on PATH (ensure elan is installed and on PATH)" >&2
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required for Lean proof verification" >&2
  exit 1
fi

if [ ! -f "$PROOFS_DIR/lean-toolchain" ] || [ ! -r "$PROOFS_DIR/lean-toolchain" ]; then
  echo "ERROR: missing or unreadable $PROOFS_DIR/lean-toolchain" >&2
  exit 1
fi
RAW_PINNED_TOOLCHAIN=""
if IFS= read -r -d '' RAW_PINNED_TOOLCHAIN < "$PROOFS_DIR/lean-toolchain"; then
  echo "ERROR: $PROOFS_DIR/lean-toolchain contains invalid NUL byte" >&2
  exit 1
fi
TOOLCHAIN_SPEC="$(trim_ascii_ws "$RAW_PINNED_TOOLCHAIN")"
if [ -z "$TOOLCHAIN_SPEC" ]; then
  echo "ERROR: $PROOFS_DIR/lean-toolchain is empty" >&2
  exit 1
fi
if ! is_valid_toolchain_spec "$TOOLCHAIN_SPEC"; then
  echo "ERROR: $PROOFS_DIR/lean-toolchain contains invalid toolchain spec" >&2
  exit 1
fi
EXPECTED_VERSION="${TOOLCHAIN_SPEC##*:}"
EXPECTED_VERSION="${EXPECTED_VERSION#v}"

echo "==> Checking pinned Lean toolchain ($TOOLCHAIN_SPEC)"
LEAN_VERSION_OUT="$(cd "$PROOFS_DIR" && lean --version)"
echo "    $LEAN_VERSION_OUT"
if [[ "$LEAN_VERSION_OUT" != *"$EXPECTED_VERSION"* ]]; then
  echo "ERROR: lean --version does not match pinned toolchain $TOOLCHAIN_SPEC (expected substring '$EXPECTED_VERSION')" >&2
  exit 1
fi

echo "==> Building Lake package (warningAsError = true)"
(cd "$PROOFS_DIR" && lake build)

echo "==> Building Lean NDJSON oracle executable (treedb-lean-oracle)"
(cd "$PROOFS_DIR" && lake build treedb-lean-oracle)

check_root_imports() {
  local target_dir="$1"
  python3 - "$target_dir" <<'PY'
import os
import re
import sys

target_dir = sys.argv[1]
root_file = os.path.join(target_dir, "TreedbProofs.lean")
submod_dir = os.path.join(target_dir, "TreedbProofs")

if not os.path.isfile(root_file):
    print(f"ERROR: missing root library file {root_file}", file=sys.stderr)
    sys.exit(1)

CHAR_LIT_RE = re.compile(r"'(?:\\x[0-9A-Fa-f]{2}|\\u[0-9A-Fa-f]{4}|\\[^\r\n]|[^'\\\r\n])'")

def is_ident_prev(ch: str) -> bool:
    return ch.isalnum() or ch in "_'»"

def strip_comments_and_strings(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    in_str = False
    in_raw_str = False
    raw_hashes = 0
    while i < n:
        if in_raw_str:
            if src[i] == '"' and (raw_hashes == 0 or src[i + 1 : i + 1 + raw_hashes] == '#' * raw_hashes):
                in_raw_str = False
                out.append(' ' * (1 + raw_hashes))
                i += 1 + raw_hashes
            elif src[i] == '\n':
                out.append('\n')
                i += 1
            else:
                out.append(' ')
                i += 1
        elif in_str:
            if src[i] == '\\' and i + 1 < n:
                out.append('  ' if src[i + 1] != '\n' else ' \n')
                i += 2
            elif src[i] == '"':
                in_str = False
                out.append(' ')
                i += 1
            elif src[i] == '\n':
                out.append('\n')
                i += 1
            else:
                out.append(' ')
                i += 1
        elif block_depth > 0:
            if i + 1 < n and src[i] == '/' and src[i + 1] == '-':
                block_depth += 1
                out.append('  ')
                i += 2
            elif i + 1 < n and src[i] == '-' and src[i + 1] == '/':
                block_depth -= 1
                out.append('  ')
                i += 2
            elif src[i] == '\n':
                out.append('\n')
                i += 1
            else:
                out.append(' ')
                i += 1
        else:
            if i + 1 < n and src[i] == '/' and src[i + 1] == '-':
                block_depth = 1
                out.append('  ')
                i += 2
            elif i + 1 < n and src[i] == '-' and src[i + 1] == '-':
                while i < n and src[i] != '\n':
                    out.append(' ')
                    i += 1
            elif src[i] == 'r' and (i == 0 or not is_ident_prev(src[i - 1])):
                j = i + 1
                while j < n and src[j] == '#':
                    j += 1
                if j < n and src[j] == '"':
                    raw_hashes = j - (i + 1)
                    out.append(' ' * (j - i + 1))
                    i = j + 1
                    in_raw_str = True
                else:
                    out.append(src[i])
                    i += 1
            elif src[i] == "'" and (i == 0 or not is_ident_prev(src[i - 1])):
                m = CHAR_LIT_RE.match(src, i)
                if m:
                    out.append(' ' * (m.end() - i))
                    i = m.end()
                else:
                    out.append(src[i])
                    i += 1
            elif src[i] == '"':
                in_str = True
                out.append(' ')
                i += 1
            else:
                out.append(src[i])
                i += 1
    return ''.join(out)

discovered = set()
if os.path.isdir(submod_dir):
    for root, dirs, files in os.walk(submod_dir):
        dirs[:] = sorted(dirs)
        for fname in sorted(files):
            if fname.endswith('.lean'):
                rel = os.path.relpath(os.path.join(root, fname), target_dir)
                mod = rel[:-len('.lean')].replace(os.sep, '.')
                discovered.add(mod)

with open(root_file, 'r', encoding='utf-8') as fh:
    root_stripped = strip_comments_and_strings(fh.read())

imported = set(re.findall(r'(?:^|\n)[ \t]*import\s+([A-Za-z_][A-Za-z0-9_.]*)', root_stripped))
missing = sorted(discovered - imported)
if missing:
    print(f"ERROR: TreedbProofs.lean does not import discovered submodule(s): {missing}", file=sys.stderr)
    sys.exit(1)

print(f"    Verified TreedbProofs.lean imports all {len(discovered)} discovered submodule(s)")
PY
}

echo "==> Verifying TreedbProofs.lean imports every submodule under TreedbProofs/"
check_root_imports "$PROOFS_DIR"

scan_lean_sources() {
  local target_dir="$1"
  python3 - "$target_dir" <<'PY'
import os
import re
import sys

target_dir = sys.argv[1]

CHAR_LIT_RE = re.compile(r"'(?:\\x[0-9A-Fa-f]{2}|\\u[0-9A-Fa-f]{4}|\\[^\r\n]|[^'\\\r\n])'")

def is_ident_prev(ch: str) -> bool:
    return ch.isalnum() or ch in "_'»"

def strip_comments_and_strings(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    in_str = False
    in_raw_str = False
    raw_hashes = 0
    while i < n:
        if in_raw_str:
            if src[i] == '"' and (raw_hashes == 0 or src[i + 1 : i + 1 + raw_hashes] == '#' * raw_hashes):
                in_raw_str = False
                out.append(' ' * (1 + raw_hashes))
                i += 1 + raw_hashes
            elif src[i] == '\n':
                out.append('\n')
                i += 1
            else:
                out.append(' ')
                i += 1
        elif in_str:
            if src[i] == '\\' and i + 1 < n:
                out.append('  ' if src[i + 1] != '\n' else ' \n')
                i += 2
            elif src[i] == '"':
                in_str = False
                out.append(' ')
                i += 1
            elif src[i] == '\n':
                out.append('\n')
                i += 1
            else:
                out.append(' ')
                i += 1
        elif block_depth > 0:
            if i + 1 < n and src[i] == '/' and src[i + 1] == '-':
                block_depth += 1
                out.append('  ')
                i += 2
            elif i + 1 < n and src[i] == '-' and src[i + 1] == '/':
                block_depth -= 1
                out.append('  ')
                i += 2
            elif src[i] == '\n':
                out.append('\n')
                i += 1
            else:
                out.append(' ')
                i += 1
        else:
            if i + 1 < n and src[i] == '/' and src[i + 1] == '-':
                block_depth = 1
                out.append('  ')
                i += 2
            elif i + 1 < n and src[i] == '-' and src[i + 1] == '-':
                while i < n and src[i] != '\n':
                    out.append(' ')
                    i += 1
            elif src[i] == 'r' and (i == 0 or not is_ident_prev(src[i - 1])):
                j = i + 1
                while j < n and src[j] == '#':
                    j += 1
                if j < n and src[j] == '"':
                    raw_hashes = j - (i + 1)
                    out.append(' ' * (j - i + 1))
                    i = j + 1
                    in_raw_str = True
                else:
                    out.append(src[i])
                    i += 1
            elif src[i] == "'" and (i == 0 or not is_ident_prev(src[i - 1])):
                m = CHAR_LIT_RE.match(src, i)
                if m:
                    out.append(' ' * (m.end() - i))
                    i = m.end()
                else:
                    out.append(src[i])
                    i += 1
            elif src[i] == '"':
                in_str = True
                out.append(' ')
                i += 1
            else:
                out.append(src[i])
                i += 1
    return ''.join(out)

lean_files = []
for root, dirs, files in os.walk(target_dir):
    dirs[:] = [d for d in sorted(dirs) if d != '.lake']
    for f in sorted(files):
        if f.endswith('.lean'):
            lean_files.append(os.path.join(root, f))

if not lean_files:
    print(f"ERROR: no .lean files found under {target_dir}", file=sys.stderr)
    sys.exit(1)

# Match across newlines after stripping comments and string literals so multiline
# declarations such as `axiom\n  bogus : False` are rejected while string
# literals like `"sorry"` do not trigger false positives.
forbidden = [
    ("sorry", re.compile(r'\bsorry\b')),
    ("admit", re.compile(r'\badmit\b')),
    ("axiom", re.compile(r'\baxiom(?:\s|$)')),
    ("implemented_by", re.compile(r'\bimplemented_by\b')),
    ("extern", re.compile(r'\bextern\b')),
    ("unsafe", re.compile(r'\bunsafe\b')),
]

violations = []
for path in lean_files:
    with open(path, 'r', encoding='utf-8') as fh:
        stripped = strip_comments_and_strings(fh.read())
    for label, pat in forbidden:
        for m in pat.finditer(stripped):
            lineno = stripped.count('\n', 0, m.start()) + 1
            rel = os.path.relpath(path, target_dir)
            violations.append(f"{rel}:{lineno}: forbidden '{label}' outside comments/strings")

if violations:
    for v in violations:
        print(f"ERROR: {v}", file=sys.stderr)
    sys.exit(1)

print(f"    Scanned {len(lean_files)} Lean files: 0 'sorry', 0 'admit', 0 'axiom', 0 'implemented_by', 0 'extern', and 0 'unsafe' declarations")
PY
}

echo "==> Scanning Lean sources for forbidden 'sorry', 'admit', 'axiom', 'implemented_by', 'extern', or 'unsafe' declarations"
scan_lean_sources "$PROOFS_DIR"

discover_submodule_files() {
  local base_dir="$1"
  if [ -d "$base_dir/TreedbProofs" ]; then
    (cd "$base_dir" && find TreedbProofs -type f -name '*.lean' | LC_ALL=C sort)
  fi
}

collect_axioms_for_dir() {
  local base_dir="$1"
  local out_file="$2"
  local include_root="${3:-1}"
  : > "$out_file"
  while IFS= read -r rel; do
    [ -n "$rel" ] || continue
    (cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$base_dir/$rel") >> "$out_file"
  done < <(discover_submodule_files "$base_dir")
  if [ "$include_root" = "1" ] && [ -f "$base_dir/TreedbProofs.lean" ]; then
    (cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$base_dir/TreedbProofs.lean") >> "$out_file"
  fi
}

# Authoritative Lean elaborated-environment audit & user-theorem enumerator.
# Uses Lean's own elaborated Environment (zero regex parsing of Lean syntax) to:
#   1. Reject any custom `.axiomInfo` declaration in project/local modules.
#   2. Reject any `unsafe`, `@[implemented_by ...]`, or `@[extern ...]` declaration
#      in project/local modules (immune to lexer/macro bypass).
#   3. Reject any declaration whose transitive axiom set includes anything outside
#      `{propext, Classical.choice, Quot.sound}`.
#   4. Emit canonical `USER_THM=<name>` lines for every exported user-declared
#      theorem so `#print axioms` completeness is checked against Lean's exact
#      elaborated names (handling guillemets, escaped keywords, Unicode,
#      apostrophes, anonymous `end`, and multiline `end`).
run_elaborated_env_audit() {
  local mode="$1"        # "project" or "local"
  local thms_out="$2"
  local extra_code="${3:-}"
  local imports_block="import Lean"$'\n'
  local check_project="false"
  if [ "$mode" = "project" ]; then
    check_project="true"
    imports_block+="import TreedbProofs"$'\n'
    while IFS= read -r rel; do
      [ -n "$rel" ] || continue
      local mod="${rel%.lean}"
      mod="${mod//\//.}"
      imports_block+="import ${mod}"$'\n'
    done < <(discover_submodule_files "$PROOFS_DIR")
    imports_block+="import OracleMain"$'\n'
  fi
  local raw_out rc=0
  raw_out="$(cd "$PROOFS_DIR" && lake env lean --stdin <<EOF
$imports_block
open Lean

set_option Elab.async false

$extra_code

#eval show CoreM Unit from do
  let env ← getEnv
  let allowed : List Name := [\`\`propext, \`\`Classical.choice, \`\`Quot.sound]
  let mut thmCount := 0
  let mut userThms : Array String := #[]
  let mut bad : List String := []
  let checkConst (src : String) (cname : Name) (cinfo : ConstantInfo) : CoreM (Nat × Option String × List String) := do
    let mut errs : List String := []
    if cinfo.isUnsafe then
      errs := s!"unsafe declaration in {src}: {cname}" :: errs
    if let some impl := Compiler.getImplementedBy? env cname then
      errs := s!"declaration {cname} ({src}) uses forbidden @[implemented_by {impl}]" :: errs
    if (getExternAttrData? env cname).isSome then
      errs := s!"declaration {cname} ({src}) uses forbidden @[extern]" :: errs
    match cinfo with
    | .axiomInfo _ =>
      return (0, none, s!"custom axiom declared in {src}: {cname}" :: errs)
    | _ =>
      let (_, st) := (CollectAxioms.collect cname).run env {}
      for ax in st.axioms do
        if !allowed.contains ax then
          errs := s!"declaration {cname} ({src}) uses disallowed axiom {ax}" :: errs
      match cinfo with
      | .thmInfo _ =>
        let hasRange := (← Lean.findDeclarationRanges? cname).isSome
        let userName :=
          if !isPrivateName cname && !cname.hasMacroScopes && hasRange then
            some cname.toString
          else
            none
        return (1, userName, errs)
      | _ =>
        return (0, none, errs)
  if $check_project then
    for idx in [:env.header.moduleNames.size] do
      let modName := env.header.moduleNames[idx]!
      let modStr := modName.toString
      if modStr == "TreedbProofs" || modStr.startsWith "TreedbProofs." || modStr == "OracleMain" then
        let modData := env.header.moduleData[idx]!
        for cname in modData.constNames do
          if let some cinfo := env.find? cname then
            let (c, u, errs) ← checkConst modStr cname cinfo
            thmCount := thmCount + c
            if let some name := u then userThms := userThms.push name
            bad := errs ++ bad
  for (cname, cinfo) in env.constants.map₂.toList do
    let (c, u, errs) ← checkConst "<local>" cname cinfo
    thmCount := thmCount + c
    if let some name := u then userThms := userThms.push name
    bad := errs ++ bad
  if !bad.isEmpty then
    for msg in bad.reverse do
      IO.eprintln s!"ERROR: {msg}"
    throwError "elaborated-environment audit failed"
  for t in userThms.qsort (· < ·) do
    IO.println s!"USER_THM={t}"
  IO.println s!"ENV_SUMMARY={thmCount}:{userThms.size}"
EOF
  )" || rc=$?
  if [ "$rc" -ne 0 ]; then
    printf '%s\n' "$raw_out" >&2
    return "$rc"
  fi
  printf '%s\n' "$raw_out" | sed -n 's/^USER_THM=//p' > "$thms_out"
  local summary
  summary="$(printf '%s\n' "$raw_out" | sed -n 's/^ENV_SUMMARY=//p' | tail -n 1)"
  if [ -n "$summary" ]; then
    local total_c="${summary%%:*}"
    local user_c="${summary##*:}"
    echo "    Elaborated-environment audit passed: ${total_c} theorem constants checked (${user_c} exported user theorems), 0 custom axioms, 0 disallowed axiom dependencies, 0 unsafe/implemented_by/extern declarations"
  fi
}

parse_and_check_axioms() {
  local mode="$1"
  local expected_thms_file="$2"
  local axioms_file="$3"
  local min_theorems="$4"
  python3 - "$mode" "$expected_thms_file" "$axioms_file" "$min_theorems" <<'PY'
import re
import sys

mode = sys.argv[1]
expected_thms_file = sys.argv[2]
axioms_file = sys.argv[3]
min_theorems = int(sys.argv[4])

ALLOWED_AXIOMS = {"propext", "Classical.choice", "Quot.sound"}

with open(axioms_file, 'r', encoding='utf-8') as fh:
    lines = fh.readlines()

# Match using the closing quote followed by Lean's fixed diagnostic suffix so
# theorem names containing or ending in apostrophes (e.g. `foo'`) parse cleanly.
re_deps = re.compile(r"^'(.+)' depends on axioms: \[([^\]]*)\]$")
re_none = re.compile(r"^'(.+)' does not depend on any axioms$")

audited = {}
bad_axioms = []

for raw in lines:
    line = raw.strip()
    if not line:
        continue
    m = re_deps.match(line)
    if m:
        name = m.group(1)
        ax_list = [a.strip() for a in m.group(2).split(',') if a.strip()]
        audited[name] = ax_list
        disallowed = [a for a in ax_list if a not in ALLOWED_AXIOMS]
        if disallowed:
            bad_axioms.append((name, disallowed))
        continue
    m = re_none.match(line)
    if m:
        audited[m.group(1)] = []
        continue

if bad_axioms:
    for name, disallowed in bad_axioms:
        print(f"ERROR: theorem '{name}' uses disallowed axiom(s): {disallowed}", file=sys.stderr)
    sys.exit(1)

if mode == "axioms-only":
    if not audited:
        print("ERROR: no #print axioms output parsed", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)

with open(expected_thms_file, 'r', encoding='utf-8') as fh:
    declared = {line.strip() for line in fh if line.strip()}

missing_audits = sorted(declared - set(audited.keys()))
if missing_audits:
    print(f"ERROR: exported theorem(s) missing #print axioms audit: {missing_audits}", file=sys.stderr)
    sys.exit(1)

if len(declared) < min_theorems:
    print(f"ERROR: expected at least {min_theorems} exported theorems, found elaborated={len(declared)} (audited={len(audited)})", file=sys.stderr)
    sys.exit(1)

print(f"    Audited {len(declared)} exported theorems (elaborated={len(declared)}, #print axioms={len(audited)}): only standard Lean 4 core axioms used")
PY
}

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

ELABORATED_THMS="$TMP_DIR/elaborated_thms.txt"
AXIOMS_OUT="$TMP_DIR/axioms.txt"

echo "==> Running Lean elaborated-environment audit across all discovered TreedbProofs modules and OracleMain"
run_elaborated_env_audit "project" "$ELABORATED_THMS"

echo "==> Running Lean #print axioms audit across all submodules (recursive) and root library"
collect_axioms_for_dir "$PROOFS_DIR" "$AXIOMS_OUT" 1
parse_and_check_axioms "full" "$ELABORATED_THMS" "$AXIOMS_OUT" 61

echo "==> Running positive control 1: apostrophe, guillemet, escaped keyword, anonymous/multiline end, & string literal"
POS_DIR="$TMP_DIR/pos_ctrl"
mkdir -p "$POS_DIR"
cat > "$POS_DIR/PosCtrl.lean" <<'EOF'
def diagnosticLabel : String := "sorry implemented_by extern unsafe"
def quoteChar : Char := '"'
def rawQuote : String := r#"a"b unsafe implemented_by extern"#
-- comment mentioning implemented_by, extern, and unsafe must be ignored
namespace Example
section
end
theorem foo' : True := trivial
theorem «exampleName» : True := trivial
theorem «match» : True := trivial
end
  Example
theorem after_multiline_end : True := trivial
#print axioms Example.foo'
#print axioms Example.exampleName
#print axioms Example.«match»
#print axioms after_multiline_end
EOF
scan_lean_sources "$POS_DIR" >/dev/null
POS_THMS="$TMP_DIR/pos_thms.txt"
run_elaborated_env_audit "local" "$POS_THMS" "$(cat "$POS_DIR/PosCtrl.lean")" >/dev/null
POS_AXIOMS="$TMP_DIR/pos_axioms.txt"
(cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$POS_DIR/PosCtrl.lean") > "$POS_AXIOMS"
parse_and_check_axioms "full" "$POS_THMS" "$POS_AXIOMS" 4 >/dev/null
echo "    Positive control 1 passed (foo', «exampleName», «match», anonymous/multiline end, and \"sorry\" string handled cleanly)"

echo "==> Running positive control 2: nested submodule discovery & axiom collection"
POS_NESTED_DIR="$TMP_DIR/pos_nested"
mkdir -p "$POS_NESTED_DIR/TreedbProofs/Nested"
cat > "$POS_NESTED_DIR/TreedbProofs.lean" <<'EOF'
import TreedbProofs.Nested.Test
EOF
cat > "$POS_NESTED_DIR/TreedbProofs/Nested/Test.lean" <<'EOF'
namespace TreeDBProofs
theorem nested_pos_ctrl : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.nested_pos_ctrl
EOF
check_root_imports "$POS_NESTED_DIR" >/dev/null
scan_lean_sources "$POS_NESTED_DIR" >/dev/null
POS_NESTED_THMS="$TMP_DIR/pos_nested_thms.txt"
run_elaborated_env_audit "local" "$POS_NESTED_THMS" "$(cat "$POS_NESTED_DIR/TreedbProofs/Nested/Test.lean")" >/dev/null
POS_NESTED_AXIOMS="$TMP_DIR/pos_nested_axioms.txt"
collect_axioms_for_dir "$POS_NESTED_DIR" "$POS_NESTED_AXIOMS" 0
parse_and_check_axioms "full" "$POS_NESTED_THMS" "$POS_NESTED_AXIOMS" 1 >/dev/null
echo "    Positive control 2 passed (nested submodule TreedbProofs/Nested/Test.lean discovered and audited)"

echo "==> Running automated negative control 1: invalid proof must fail"
cat > "$TMP_DIR/neg_invalid.lean" <<'EOF'
theorem neg_ctrl_invalid : 1 = 2 := by decide
EOF
NEG1_OUT="$TMP_DIR/neg1.out"
if (cd "$PROOFS_DIR" && lake env lean "$TMP_DIR/neg_invalid.lean") > "$NEG1_OUT" 2>&1; then
  echo "ERROR: negative control 1 failed — Lean unexpectedly accepted invalid proof" >&2
  exit 1
fi
if ! grep -q "tactic 'decide'" "$NEG1_OUT"; then
  echo "ERROR: negative control 1 exited non-zero without expected Lean decide failure diagnostic:" >&2
  cat "$NEG1_OUT" >&2
  exit 1
fi
echo "    Negative control 1 passed (invalid proof rejected non-zero with expected diagnostic)"

echo "==> Running automated negative control 2: incomplete 'sorry' proof must fail"
cat > "$TMP_DIR/neg_sorry.lean" <<'EOF'
theorem neg_ctrl_sorry : 1 = 2 := by sorry
#print axioms neg_ctrl_sorry
EOF
NEG2_WARN_OUT="$TMP_DIR/neg2_warn.out"
if (cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$TMP_DIR/neg_sorry.lean") > "$NEG2_WARN_OUT" 2>&1; then
  echo "ERROR: negative control 2(i) failed — warningAsError=true unexpectedly accepted sorry" >&2
  exit 1
fi
if ! grep -q "declaration uses 'sorry'" "$NEG2_WARN_OUT"; then
  echo "ERROR: negative control 2(i) exited non-zero without expected 'declaration uses sorry' diagnostic:" >&2
  cat "$NEG2_WARN_OUT" >&2
  exit 1
fi
echo "    Negative control 2(i) passed (warningAsError=true rejected sorry with expected diagnostic)"

NEG_SORRY_AXIOMS="$TMP_DIR/neg_sorry_axioms.txt"
(cd "$PROOFS_DIR" && lake env lean "$TMP_DIR/neg_sorry.lean") > "$NEG_SORRY_AXIOMS" 2>&1 || true
if ! grep -q "sorryAx" "$NEG_SORRY_AXIOMS"; then
  echo "ERROR: negative control 2(ii) failed — expected sorryAx in #print axioms output" >&2
  cat "$NEG_SORRY_AXIOMS" >&2
  exit 1
fi
NEG2_PARSE_ERR="$TMP_DIR/neg2_parse.err"
if parse_and_check_axioms "axioms-only" "$ELABORATED_THMS" "$NEG_SORRY_AXIOMS" 1 >/dev/null 2>"$NEG2_PARSE_ERR"; then
  echo "ERROR: negative control 2(ii) failed — axiom parser unexpectedly accepted sorryAx" >&2
  exit 1
fi
if ! grep -q "uses disallowed axiom(s): \['sorryAx'\]" "$NEG2_PARSE_ERR"; then
  echo "ERROR: negative control 2(ii) rejected without expected sorryAx diagnostic:" >&2
  cat "$NEG2_PARSE_ERR" >&2
  exit 1
fi
echo "    Negative control 2(ii) passed (sorryAx emitted and rejected with expected diagnostic)"

echo "==> Running automated negative control 3: multiline axiom/theorem bypass must fail"
NEG_MULTI_DIR="$TMP_DIR/neg_multiline"
mkdir -p "$NEG_MULTI_DIR"
cat > "$NEG_MULTI_DIR/Bypass.lean" <<'EOF'
namespace TreeDBProofs
axiom
  bogus : False
theorem
  unchecked : False := bogus
end TreeDBProofs
EOF
if scan_lean_sources "$NEG_MULTI_DIR" >/dev/null 2>&1; then
  echo "ERROR: negative control 3(i) failed — source scanner unexpectedly accepted multiline axiom" >&2
  exit 1
fi
echo "    Negative control 3(i) passed (multiline axiom rejected non-zero by source scanner)"

NEG3_ENV_OUT="$TMP_DIR/neg3_env.out"
if run_elaborated_env_audit "local" "$TMP_DIR/neg3_thms.txt" "$(cat "$NEG_MULTI_DIR/Bypass.lean")" >"$NEG3_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 3(ii) failed — elaborated-environment audit unexpectedly accepted multiline axiom/theorem" >&2
  exit 1
fi
if ! grep -q "custom axiom declared" "$NEG3_ENV_OUT"; then
  echo "ERROR: negative control 3(ii) rejected without expected custom-axiom diagnostic:" >&2
  cat "$NEG3_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 3(ii) passed (multiline axiom/theorem rejected non-zero by elaborated-environment audit)"

echo "==> Running automated negative control 4: unimported submodule & Unicode native_decide theorem must fail"
NEG_UNIMP_DIR="$TMP_DIR/neg_unimported"
mkdir -p "$NEG_UNIMP_DIR/TreedbProofs"
cp "$PROOFS_DIR/TreedbProofs.lean" "$NEG_UNIMP_DIR/TreedbProofs.lean"
cat > "$NEG_UNIMP_DIR/TreedbProofs/Extra.lean" <<'EOF'
namespace TreeDBProofs
theorem α : True := by native_decide
end TreeDBProofs
EOF
NEG4_IMP_ERR="$TMP_DIR/neg4_imp.err"
if check_root_imports "$NEG_UNIMP_DIR" >/dev/null 2>"$NEG4_IMP_ERR"; then
  echo "ERROR: negative control 4(i) failed — check_root_imports accepted unimported TreedbProofs/Extra.lean" >&2
  exit 1
fi
if ! grep -q "TreedbProofs.Extra" "$NEG4_IMP_ERR"; then
  echo "ERROR: negative control 4(i) failed without naming missing module TreedbProofs.Extra:" >&2
  cat "$NEG4_IMP_ERR" >&2
  exit 1
fi
echo "    Negative control 4(i) passed (unimported TreedbProofs/Extra.lean rejected)"

NEG4_ENV_OUT="$TMP_DIR/neg4_env.out"
if run_elaborated_env_audit "local" "$TMP_DIR/neg4_thms.txt" "$(cat "$NEG_UNIMP_DIR/TreedbProofs/Extra.lean")" >"$NEG4_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 4(ii) failed — elaborated-environment audit accepted native_decide" >&2
  exit 1
fi
if ! grep -q "uses disallowed axiom" "$NEG4_ENV_OUT"; then
  echo "ERROR: negative control 4(ii) failed without expected disallowed-axiom diagnostic:" >&2
  cat "$NEG4_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 4(ii) passed (Unicode theorem TreeDBProofs.α using native_decide rejected by elaborated-environment audit)"

echo "==> Running automated negative control 5: unaudited theorem after anonymous/multiline end must fail"
NEG5_THMS="$TMP_DIR/neg5_thms.txt"
run_elaborated_env_audit "local" "$NEG5_THMS" "namespace TreeDBProofs
section
end
theorem unaudited_after_end : True := trivial
end
  TreeDBProofs" >/dev/null
NEG5_ERR="$TMP_DIR/neg5.err"
if parse_and_check_axioms "full" "$NEG5_THMS" "$AXIOMS_OUT" 1 >/dev/null 2>"$NEG5_ERR"; then
  echo "ERROR: negative control 5 failed — missing #print axioms for TreeDBProofs.unaudited_after_end was not caught" >&2
  exit 1
fi
if ! grep -q "TreeDBProofs.unaudited_after_end" "$NEG5_ERR"; then
  echo "ERROR: negative control 5 failed without naming TreeDBProofs.unaudited_after_end:" >&2
  cat "$NEG5_ERR" >&2
  exit 1
fi
echo "    Negative control 5 passed (TreeDBProofs.unaudited_after_end caught as missing #print axioms)"

echo "==> Running automated negative control 6: unaudited user theorems named eq_replay and _replay must fail"
NEG6_THMS="$TMP_DIR/neg6_thms.txt"
run_elaborated_env_audit "local" "$NEG6_THMS" "namespace TreeDBProofs
theorem eq_replay : True := trivial
theorem _replay : True := trivial
end TreeDBProofs" >/dev/null
NEG6_ERR="$TMP_DIR/neg6.err"
if parse_and_check_axioms "full" "$NEG6_THMS" "$AXIOMS_OUT" 1 >/dev/null 2>"$NEG6_ERR"; then
  echo "ERROR: negative control 6 failed — missing #print axioms for eq_replay/_replay was not caught" >&2
  exit 1
fi
if ! grep -q "TreeDBProofs.eq_replay" "$NEG6_ERR" || ! grep -q "TreeDBProofs._replay" "$NEG6_ERR"; then
  echo "ERROR: negative control 6 failed without naming both TreeDBProofs.eq_replay and TreeDBProofs._replay:" >&2
  cat "$NEG6_ERR" >&2
  exit 1
fi
echo "    Negative control 6 passed (TreeDBProofs.eq_replay and TreeDBProofs._replay caught as missing #print axioms)"

echo "==> Running automated negative control 7: def with #print axioms must not satisfy min_theorems"
NEG7_SRC="$TMP_DIR/neg7_def.lean"
cat > "$NEG7_SRC" <<'EOF'
def not_a_theorem : Nat := 1
#print axioms not_a_theorem
EOF
NEG7_THMS="$TMP_DIR/neg7_thms.txt"
run_elaborated_env_audit "local" "$NEG7_THMS" "$(cat "$NEG7_SRC")" >/dev/null
NEG7_AXIOMS="$TMP_DIR/neg7_axioms.txt"
(cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$NEG7_SRC") > "$NEG7_AXIOMS"
NEG7_ERR="$TMP_DIR/neg7.err"
if parse_and_check_axioms "full" "$NEG7_THMS" "$NEG7_AXIOMS" 1 >/dev/null 2>"$NEG7_ERR"; then
  echo "ERROR: negative control 7 failed — def with #print axioms unexpectedly satisfied min_theorems=1" >&2
  exit 1
fi
if ! grep -q "found elaborated=0" "$NEG7_ERR"; then
  echo "ERROR: negative control 7 failed without expected elaborated=0 diagnostic:" >&2
  cat "$NEG7_ERR" >&2
  exit 1
fi
echo "    Negative control 7 passed (def with #print axioms rejected when below min_theorems)"

echo "==> Running automated negative control 8: def using admit (with warningAsError false) must fail"
NEG8_DIR="$TMP_DIR/neg8_admit"
mkdir -p "$NEG8_DIR"
cat > "$NEG8_DIR/AdmitDef.lean" <<'EOF'
set_option warningAsError false in
def placeholder : False := by admit
EOF
NEG8_SCAN_ERR="$TMP_DIR/neg8_scan.err"
if scan_lean_sources "$NEG8_DIR" >/dev/null 2>"$NEG8_SCAN_ERR"; then
  echo "ERROR: negative control 8(i) failed — source scanner accepted admit" >&2
  exit 1
fi
if ! grep -q "forbidden 'admit'" "$NEG8_SCAN_ERR"; then
  echo "ERROR: negative control 8(i) failed without expected admit diagnostic:" >&2
  cat "$NEG8_SCAN_ERR" >&2
  exit 1
fi
echo "    Negative control 8(i) passed (admit rejected non-zero by source scanner)"

NEG8_ENV_OUT="$TMP_DIR/neg8_env.out"
if run_elaborated_env_audit "local" "$TMP_DIR/neg8_thms.txt" "$(cat "$NEG8_DIR/AdmitDef.lean")" >"$NEG8_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 8(ii) failed — elaborated-environment audit accepted def using admit" >&2
  exit 1
fi
if ! grep -q "uses disallowed axiom sorryAx" "$NEG8_ENV_OUT"; then
  echo "ERROR: negative control 8(ii) failed without expected sorryAx diagnostic:" >&2
  cat "$NEG8_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 8(ii) passed (def using admit rejected non-zero by elaborated-environment audit)"

echo "==> Running automated negative control 9: implemented_by, extern, and unsafe stubs must fail"
NEG9_IMPL_DIR="$TMP_DIR/neg9_implemented_by"
mkdir -p "$NEG9_IMPL_DIR"
cat > "$NEG9_IMPL_DIR/ImplBy.lean" <<'EOF'
def fakeImpl : Nat := 1
@[inline, implemented_by fakeImpl]
def stubbed : Nat := 0
EOF
NEG9_IMPL_ERR="$TMP_DIR/neg9_impl.err"
if scan_lean_sources "$NEG9_IMPL_DIR" >/dev/null 2>"$NEG9_IMPL_ERR"; then
  echo "ERROR: negative control 9(i) failed — source scanner accepted @[inline, implemented_by ...]" >&2
  exit 1
fi
if ! grep -q "forbidden 'implemented_by'" "$NEG9_IMPL_ERR"; then
  echo "ERROR: negative control 9(i) failed without expected implemented_by diagnostic:" >&2
  cat "$NEG9_IMPL_ERR" >&2
  exit 1
fi
echo "    Negative control 9(i) passed (@[inline, implemented_by ...] rejected non-zero by source scanner)"

NEG9_ATTR_DIR="$TMP_DIR/neg9_attr_impl"
mkdir -p "$NEG9_ATTR_DIR"
cat > "$NEG9_ATTR_DIR/AttrImpl.lean" <<'EOF'
def fakeImpl : Nat := 1
def stubbed : Nat := 0
attribute [implemented_by fakeImpl] stubbed
EOF
NEG9_ATTR_ERR="$TMP_DIR/neg9_attr.err"
if scan_lean_sources "$NEG9_ATTR_DIR" >/dev/null 2>"$NEG9_ATTR_ERR"; then
  echo "ERROR: negative control 9(ii) failed — source scanner accepted attribute [implemented_by ...]" >&2
  exit 1
fi
if ! grep -q "forbidden 'implemented_by'" "$NEG9_ATTR_ERR"; then
  echo "ERROR: negative control 9(ii) failed without expected implemented_by diagnostic:" >&2
  cat "$NEG9_ATTR_ERR" >&2
  exit 1
fi
echo "    Negative control 9(ii) passed (attribute [implemented_by ...] rejected non-zero by source scanner)"

NEG9_EXT_DIR="$TMP_DIR/neg9_extern"
mkdir -p "$NEG9_EXT_DIR"
cat > "$NEG9_EXT_DIR/ExternStub.lean" <<'EOF'
@[extern "treedb_fake_c_stub"]
opaque fakeExtern : Nat → Nat
EOF
NEG9_EXT_ERR="$TMP_DIR/neg9_ext.err"
if scan_lean_sources "$NEG9_EXT_DIR" >/dev/null 2>"$NEG9_EXT_ERR"; then
  echo "ERROR: negative control 9(iii) failed — source scanner accepted @[extern ...]" >&2
  exit 1
fi
if ! grep -q "forbidden 'extern'" "$NEG9_EXT_ERR"; then
  echo "ERROR: negative control 9(iii) failed without expected extern diagnostic:" >&2
  cat "$NEG9_EXT_ERR" >&2
  exit 1
fi
echo "    Negative control 9(iii) passed (@[extern ...] rejected non-zero by source scanner)"

NEG9_EXT_ENV_OUT="$TMP_DIR/neg9_ext_env.out"
if run_elaborated_env_audit "local" "$TMP_DIR/neg9_ext_thms.txt" "$(cat "$NEG9_EXT_DIR/ExternStub.lean")" >"$NEG9_EXT_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 9(iii-env) failed — elaborated-environment audit accepted @[extern ...]" >&2
  exit 1
fi
if ! grep -q "uses forbidden @\[extern\]" "$NEG9_EXT_ENV_OUT"; then
  echo "ERROR: negative control 9(iii-env) failed without expected extern diagnostic:" >&2
  cat "$NEG9_EXT_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 9(iii-env) passed (@[extern ...] rejected non-zero by elaborated-environment audit)"

NEG9_UNSAFE_DIR="$TMP_DIR/neg9_unsafe"
mkdir -p "$NEG9_UNSAFE_DIR"
cat > "$NEG9_UNSAFE_DIR/UnsafeStub.lean" <<'EOF'
unsafe def bogusUnsafe : Nat := 42
EOF
NEG9_UNSAFE_ERR="$TMP_DIR/neg9_unsafe.err"
if scan_lean_sources "$NEG9_UNSAFE_DIR" >/dev/null 2>"$NEG9_UNSAFE_ERR"; then
  echo "ERROR: negative control 9(iv) failed — source scanner accepted unsafe declaration" >&2
  exit 1
fi
if ! grep -q "forbidden 'unsafe'" "$NEG9_UNSAFE_ERR"; then
  echo "ERROR: negative control 9(iv) failed without expected unsafe diagnostic:" >&2
  cat "$NEG9_UNSAFE_ERR" >&2
  exit 1
fi
echo "    Negative control 9(iv) passed (unsafe declaration rejected non-zero by source scanner)"

NEG9_UNSAFE_ENV_OUT="$TMP_DIR/neg9_unsafe_env.out"
if run_elaborated_env_audit "local" "$TMP_DIR/neg9_unsafe_thms.txt" "$(cat "$NEG9_UNSAFE_DIR/UnsafeStub.lean")" >"$NEG9_UNSAFE_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 9(iv-env) failed — elaborated-environment audit accepted unsafe declaration" >&2
  exit 1
fi
if ! grep -q "unsafe declaration" "$NEG9_UNSAFE_ENV_OUT"; then
  echo "ERROR: negative control 9(iv-env) failed without expected unsafe diagnostic:" >&2
  cat "$NEG9_UNSAFE_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 9(iv-env) passed (unsafe declaration rejected non-zero by elaborated-environment audit)"

NEG9_QUOTE_UNSAFE_DIR="$TMP_DIR/neg9_quote_unsafe"
mkdir -p "$NEG9_QUOTE_UNSAFE_DIR"
cat > "$NEG9_QUOTE_UNSAFE_DIR/QuoteUnsafe.lean" <<'EOF'
def auditQuote : Char := '"'
unsafe def bogusAfterQuoteChar : Nat := 42
EOF
NEG9_QUOTE_UNSAFE_ERR="$TMP_DIR/neg9_quote_unsafe.err"
if scan_lean_sources "$NEG9_QUOTE_UNSAFE_DIR" >/dev/null 2>"$NEG9_QUOTE_UNSAFE_ERR"; then
  echo "ERROR: negative control 9(v) failed — source scanner missed unsafe after Char literal '\"'" >&2
  exit 1
fi
if ! grep -q "forbidden 'unsafe'" "$NEG9_QUOTE_UNSAFE_ERR"; then
  echo "ERROR: negative control 9(v) failed without expected unsafe diagnostic:" >&2
  cat "$NEG9_QUOTE_UNSAFE_ERR" >&2
  exit 1
fi
echo "    Negative control 9(v) passed (unsafe after Char literal '\"' rejected non-zero by source scanner)"

NEG9_QUOTE_IMPL_DIR="$TMP_DIR/neg9_quote_impl"
mkdir -p "$NEG9_QUOTE_IMPL_DIR"
cat > "$NEG9_QUOTE_IMPL_DIR/QuoteImpl.lean" <<'EOF'
def auditQuote : Char := '"'
def fakeImplAfterQuote : Nat := 1
@[implemented_by fakeImplAfterQuote]
def stubAfterQuote : Nat := 0
EOF
NEG9_QUOTE_IMPL_ERR="$TMP_DIR/neg9_quote_impl.err"
if scan_lean_sources "$NEG9_QUOTE_IMPL_DIR" >/dev/null 2>"$NEG9_QUOTE_IMPL_ERR"; then
  echo "ERROR: negative control 9(vi) failed — source scanner missed implemented_by after Char literal '\"'" >&2
  exit 1
fi
if ! grep -q "forbidden 'implemented_by'" "$NEG9_QUOTE_IMPL_ERR"; then
  echo "ERROR: negative control 9(vi) failed without expected implemented_by diagnostic:" >&2
  cat "$NEG9_QUOTE_IMPL_ERR" >&2
  exit 1
fi
echo "    Negative control 9(vi) passed (implemented_by after Char literal '\"' rejected non-zero by source scanner)"

NEG9_RAW_DIR="$TMP_DIR/neg9_raw_str_impl"
mkdir -p "$NEG9_RAW_DIR"
cat > "$NEG9_RAW_DIR/RawImpl.lean" <<'EOF'
def rawQuote : String := r#"a"b"#
def fakeImplAfterRaw : Nat := 1
@[implemented_by fakeImplAfterRaw]
def auditedValue : Nat := 0
EOF
NEG9_RAW_ERR="$TMP_DIR/neg9_raw.err"
if scan_lean_sources "$NEG9_RAW_DIR" >/dev/null 2>"$NEG9_RAW_ERR"; then
  echo "ERROR: negative control 9(vii) failed — source scanner missed implemented_by after raw string r#\"a\"b\"#" >&2
  exit 1
fi
if ! grep -q "forbidden 'implemented_by'" "$NEG9_RAW_ERR"; then
  echo "ERROR: negative control 9(vii) failed without expected implemented_by diagnostic:" >&2
  cat "$NEG9_RAW_ERR" >&2
  exit 1
fi
echo "    Negative control 9(vii-scan) passed (implemented_by after raw string r#\"a\"b\"# rejected non-zero by source scanner)"

NEG9_RAW_ENV_OUT="$TMP_DIR/neg9_raw_env.out"
if run_elaborated_env_audit "local" "$TMP_DIR/neg9_raw_thms.txt" "$(cat "$NEG9_RAW_DIR/RawImpl.lean")" >"$NEG9_RAW_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 9(vii-env) failed — elaborated-environment audit accepted @[implemented_by ...] after raw string" >&2
  exit 1
fi
if ! grep -q "uses forbidden @\[implemented_by" "$NEG9_RAW_ENV_OUT"; then
  echo "ERROR: negative control 9(vii-env) failed without expected implemented_by diagnostic:" >&2
  cat "$NEG9_RAW_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 9(vii-env) passed (implemented_by after raw string r#\"a\"b\"# rejected non-zero by elaborated-environment audit)"

echo "==> All Lean proof verification checks passed!"
