#!/usr/bin/env bash
set -euo pipefail

PROOFS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ -d "$HOME/.elan/bin" ]; then
  export PATH="$HOME/.elan/bin:$PATH"
fi

if ! command -v lean >/dev/null 2>&1 || ! command -v lake >/dev/null 2>&1; then
  echo "ERROR: lean/lake not found on PATH (ensure elan is installed and on PATH)" >&2
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required for Lean proof verification" >&2
  exit 1
fi

TOOLCHAIN_SPEC="$(tr -d '[:space:]' < "$PROOFS_DIR/lean-toolchain")"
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

def strip_comments_and_strings(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    in_str = False
    while i < n:
        if in_str:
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

def strip_comments_and_strings(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    in_str = False
    while i < n:
        if in_str:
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

# Match across newlines (not per-line) after stripping comments and string literals
# so multiline declarations such as `axiom\n  bogus : False` are reliably rejected
# while string literals like `"sorry"` do not trigger false positives.
forbidden = [
    ("sorry", re.compile(r'\bsorry\b')),
    ("axiom", re.compile(r'\baxiom(?:\s|$)')),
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

print(f"    Scanned {len(lean_files)} Lean files: 0 'sorry' and 0 'axiom' declarations")
PY
}

echo "==> Scanning Lean sources for forbidden 'sorry' or custom 'axiom' declarations"
scan_lean_sources "$PROOFS_DIR"

parse_and_check_axioms() {
  local mode="$1"
  local scan_dir="$2"
  local axioms_file="$3"
  local min_theorems="$4"
  python3 - "$mode" "$scan_dir" "$axioms_file" "$min_theorems" <<'PY'
import os
import re
import sys

mode = sys.argv[1]
scan_dir = sys.argv[2]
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

def strip_comments_and_strings(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    in_str = False
    while i < n:
        if in_str:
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
            elif src[i] == '"':
                in_str = True
                out.append(' ')
                i += 1
            else:
                out.append(src[i])
                i += 1
    return ''.join(out)

# Support multiline declarations, Unicode identifiers (e.g. `α`), apostrophes
# (e.g. `foo'`), and guillemet-escaped Lean names (`«...»`).
IDENT_PART = r"(?:«[^»\n]+»|[^\W\d][\w'₀-₉ₐ-ₜᵢ-ᵥ]*)"
IDENT = rf"{IDENT_PART}(?:\.{IDENT_PART})*"

re_decl = re.compile(
    r'(?:^|\n)[ \t]*(?:'
    rf'(?P<ns>namespace)\s+(?P<ns_name>{IDENT})'
    rf'|(?P<end>end)[ \t]+(?P<end_name>{IDENT})'
    rf'|(?:@\[[^\]]*\]\s*)*(?:(?P<vis>private|protected)\s+)?theorem\s+(?P<thm_name>{IDENT})'
    r')'
)

lean_files = []
for root, dirs, files in os.walk(scan_dir):
    dirs[:] = [d for d in sorted(dirs) if d != '.lake']
    for fname in sorted(files):
        if fname.endswith('.lean'):
            lean_files.append(os.path.join(root, fname))

declared = set()
for fpath in lean_files:
    with open(fpath, 'r', encoding='utf-8') as fh:
        stripped = strip_comments_and_strings(fh.read())
    ns_stack = []
    for m in re_decl.finditer(stripped):
        if m.group('ns'):
            ns_stack.append(m.group('ns_name'))
        elif m.group('end'):
            ename = m.group('end_name')
            if ns_stack and ns_stack[-1] == ename:
                ns_stack.pop()
        elif m.group('thm_name'):
            if m.group('vis') == 'private':
                continue
            tname = m.group('thm_name')
            full_name = ".".join(ns_stack + [tname]) if ns_stack else tname
            declared.add(full_name)

missing_audits = sorted(declared - set(audited.keys()))
if missing_audits:
    print(f"ERROR: exported theorem(s) missing #print axioms audit: {missing_audits}", file=sys.stderr)
    sys.exit(1)

if len(audited) < min_theorems:
    print(f"ERROR: expected at least {min_theorems} audited theorems, found {len(audited)}", file=sys.stderr)
    sys.exit(1)

print(f"    Audited {len(audited)} exported theorems (declared={len(declared)}): only standard Lean 4 core axioms used")
PY
}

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

run_elaborated_env_audit() {
  local extra_code="${1:-}"
  local extra_imports=""
  while IFS= read -r rel; do
    [ -n "$rel" ] || continue
    local mod="${rel%.lean}"
    mod="${mod//\//.}"
    extra_imports+="import ${mod}"$'\n'
  done < <(discover_submodule_files "$PROOFS_DIR")
  (cd "$PROOFS_DIR" && lake env lean --stdin <<EOF
import Lean
import TreedbProofs
$extra_imports
open Lean

$extra_code

#eval show CoreM Unit from do
  let env ← getEnv
  let allowed : List Name := [\`\`propext, \`\`Classical.choice, \`\`Quot.sound]
  let mut thmCount := 0
  let mut bad : List String := []
  let checkConst (src : String) (cname : Name) (cinfo : ConstantInfo) : CoreM (Nat × List String) := do
    match cinfo with
    | .axiomInfo _ =>
      return (0, [s!"custom axiom declared in {src}: {cname}"])
    | .thmInfo _ =>
      let (_, st) := (CollectAxioms.collect cname).run env {}
      let mut errs : List String := []
      for ax in st.axioms do
        if !allowed.contains ax then
          errs := s!"theorem {cname} ({src}) uses disallowed axiom {ax}" :: errs
      return (1, errs)
    | _ => return (0, [])
  for idx in [:env.header.moduleNames.size] do
    let modName := env.header.moduleNames[idx]!
    let modStr := modName.toString
    if modStr == "TreedbProofs" || modStr.startsWith "TreedbProofs." then
      let modData := env.header.moduleData[idx]!
      for cname in modData.constNames do
        if let some cinfo := env.find? cname then
          let (c, errs) ← checkConst modStr cname cinfo
          thmCount := thmCount + c
          bad := errs ++ bad
  for (cname, cinfo) in env.constants.map₂.toList do
    let (c, errs) ← checkConst "<local>" cname cinfo
    thmCount := thmCount + c
    bad := errs ++ bad
  if !bad.isEmpty then
    for msg in bad.reverse do
      IO.eprintln s!"ERROR: {msg}"
    throwError "elaborated-environment audit failed"
  IO.println s!"    Elaborated-environment audit passed: {thmCount} theorem constants checked, 0 custom axioms, 0 disallowed axiom dependencies"
EOF
  )
}

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

AXIOMS_OUT="$TMP_DIR/axioms.txt"
: > "$AXIOMS_OUT"

echo "==> Running Lean axiom audit across all submodules (recursive) and root library"
collect_axioms_for_dir "$PROOFS_DIR" "$AXIOMS_OUT" 1

parse_and_check_axioms "full" "$PROOFS_DIR" "$AXIOMS_OUT" 30

echo "==> Running Lean elaborated-environment audit across all discovered TreedbProofs modules"
run_elaborated_env_audit

echo "==> Running positive control 1: apostrophe theorem name & string literal containing 'sorry'"
POS_DIR="$TMP_DIR/pos_ctrl"
mkdir -p "$POS_DIR"
cat > "$POS_DIR/PosCtrl.lean" <<'EOF'
def diagnosticLabel : String := "sorry"
theorem foo' : True := trivial
#print axioms foo'
EOF
scan_lean_sources "$POS_DIR" >/dev/null
POS_AXIOMS="$TMP_DIR/pos_axioms.txt"
(cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$POS_DIR/PosCtrl.lean") > "$POS_AXIOMS"
parse_and_check_axioms "full" "$POS_DIR" "$POS_AXIOMS" 1 >/dev/null
echo "    Positive control 1 passed (foo' parsed cleanly; string literal \"sorry\" ignored)"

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
POS_NESTED_AXIOMS="$TMP_DIR/pos_nested_axioms.txt"
collect_axioms_for_dir "$POS_NESTED_DIR" "$POS_NESTED_AXIOMS" 0
parse_and_check_axioms "full" "$POS_NESTED_DIR" "$POS_NESTED_AXIOMS" 1 >/dev/null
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
if parse_and_check_axioms "axioms-only" "$PROOFS_DIR" "$NEG_SORRY_AXIOMS" 1 >/dev/null 2>"$NEG2_PARSE_ERR"; then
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

if parse_and_check_axioms "full" "$NEG_MULTI_DIR" "$AXIOMS_OUT" 1 >/dev/null 2>&1; then
  echo "ERROR: negative control 3(ii) failed — theorem collector unexpectedly missed multiline theorem" >&2
  exit 1
fi
echo "    Negative control 3(ii) passed (multiline theorem detected as missing #print axioms)"

if run_elaborated_env_audit "$(cat "$NEG_MULTI_DIR/Bypass.lean")" >/dev/null 2>&1; then
  echo "ERROR: negative control 3(iii) failed — elaborated-environment audit unexpectedly accepted multiline axiom/theorem" >&2
  exit 1
fi
echo "    Negative control 3(iii) passed (multiline axiom/theorem rejected non-zero by elaborated-environment audit)"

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

NEG4_THM_ERR="$TMP_DIR/neg4_thm.err"
if parse_and_check_axioms "full" "$NEG_UNIMP_DIR" "$AXIOMS_OUT" 1 >/dev/null 2>"$NEG4_THM_ERR"; then
  echo "ERROR: negative control 4(ii) failed — theorem collector missed Unicode theorem TreeDBProofs.α" >&2
  exit 1
fi
if ! grep -q "TreeDBProofs.α" "$NEG4_THM_ERR"; then
  echo "ERROR: negative control 4(ii) failed without naming missing theorem TreeDBProofs.α:" >&2
  cat "$NEG4_THM_ERR" >&2
  exit 1
fi
echo "    Negative control 4(ii) passed (Unicode theorem TreeDBProofs.α detected as unaudited)"

NEG4_ENV_OUT="$TMP_DIR/neg4_env.out"
if run_elaborated_env_audit "$(cat "$NEG_UNIMP_DIR/TreedbProofs/Extra.lean")" >"$NEG4_ENV_OUT" 2>&1; then
  echo "ERROR: negative control 4(iii) failed — elaborated-environment audit accepted native_decide" >&2
  exit 1
fi
if ! grep -q "uses disallowed axiom" "$NEG4_ENV_OUT"; then
  echo "ERROR: negative control 4(iii) failed without expected disallowed-axiom diagnostic:" >&2
  cat "$NEG4_ENV_OUT" >&2
  exit 1
fi
echo "    Negative control 4(iii) passed (native_decide disallowed axiom rejected by elaborated-environment audit)"

echo "==> All Lean proof verification checks passed!"
