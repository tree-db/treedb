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

scan_lean_sources() {
  local target_dir="$1"
  python3 - "$target_dir" <<'PY'
import os
import re
import sys

target_dir = sys.argv[1]

def strip_lean_comments(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    while i < n:
        if block_depth > 0:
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

# Match across newlines (not per-line) so multiline declarations such as
# `axiom\n  bogus : False` are reliably rejected.
forbidden = [
    ("sorry", re.compile(r'\bsorry\b')),
    ("axiom", re.compile(r'\baxiom(?:\s|$)')),
]

violations = []
for path in lean_files:
    with open(path, 'r', encoding='utf-8') as fh:
        stripped = strip_lean_comments(fh.read())
    for label, pat in forbidden:
        for m in pat.finditer(stripped):
            lineno = stripped.count('\n', 0, m.start()) + 1
            rel = os.path.relpath(path, target_dir)
            violations.append(f"{rel}:{lineno}: forbidden '{label}' outside comments")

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
  local submod_dir="$2"
  local axioms_file="$3"
  local min_theorems="$4"
  python3 - "$mode" "$submod_dir" "$axioms_file" "$min_theorems" <<'PY'
import os
import re
import sys

mode = sys.argv[1]
submod_dir = sys.argv[2]
axioms_file = sys.argv[3]
min_theorems = int(sys.argv[4])

ALLOWED_AXIOMS = {"propext", "Classical.choice", "Quot.sound"}

with open(axioms_file, 'r', encoding='utf-8') as fh:
    lines = fh.readlines()

re_deps = re.compile(r"^'([^']+)' depends on axioms: \[([^\]]*)\]$")
re_none = re.compile(r"^'([^']+)' does not depend on any axioms$")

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

# Collect all exported (non-private) theorems declared across newlines in submod_dir/*.lean
def strip_lean_comments(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    while i < n:
        if block_depth > 0:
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
            else:
                out.append(src[i])
                i += 1
    return ''.join(out)

# Multiline declaration matcher: `\s+` matches spaces, tabs, and newlines so
# `theorem\n  foo : ...` and `namespace\n  TreeDBProofs` are handled uniformly.
re_decl = re.compile(
    r'(?:^|\n)[ \t]*(?:'
    r'(?P<ns>namespace)\s+(?P<ns_name>[A-Za-z_][A-Za-z0-9_.]*)'
    r'|(?P<end>end)\s+(?P<end_name>[A-Za-z_][A-Za-z0-9_.]*)'
    r'|(?:@\[[^\]]*\]\s*)*(?:(?P<vis>private|protected)\s+)?theorem\s+(?P<thm_name>[A-Za-z_][A-Za-z0-9_.\']*)'
    r')'
)

declared = set()
for fname in sorted(os.listdir(submod_dir)):
    if not fname.endswith('.lean'):
        continue
    fpath = os.path.join(submod_dir, fname)
    with open(fpath, 'r', encoding='utf-8') as fh:
        stripped = strip_lean_comments(fh.read())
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

run_elaborated_env_audit() {
  local extra_code="${1:-}"
  (cd "$PROOFS_DIR" && lake env lean --stdin <<EOF
import Lean
import TreedbProofs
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

echo "==> Running Lean axiom audit across all submodules and root library"
for f in "$PROOFS_DIR"/TreedbProofs/*.lean "$PROOFS_DIR/TreedbProofs.lean"; do
  rel="${f#"$PROOFS_DIR"/}"
  (cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$rel") >> "$AXIOMS_OUT"
done

parse_and_check_axioms "full" "$PROOFS_DIR/TreedbProofs" "$AXIOMS_OUT" 30

echo "==> Running Lean elaborated-environment audit across TreedbProofs.*"
run_elaborated_env_audit

echo "==> Running automated negative control 1: invalid proof must fail"
cat > "$TMP_DIR/neg_invalid.lean" <<'EOF'
theorem neg_ctrl_invalid : 1 = 2 := by decide
EOF
if (cd "$PROOFS_DIR" && lake env lean "$TMP_DIR/neg_invalid.lean") >/dev/null 2>&1; then
  echo "ERROR: negative control 1 failed — Lean unexpectedly accepted invalid proof" >&2
  exit 1
fi
echo "    Negative control 1 passed (invalid proof rejected non-zero)"

echo "==> Running automated negative control 2: incomplete 'sorry' proof must fail"
cat > "$TMP_DIR/neg_sorry.lean" <<'EOF'
theorem neg_ctrl_sorry : 1 = 2 := by sorry
#print axioms neg_ctrl_sorry
EOF
if (cd "$PROOFS_DIR" && lake env lean -DwarningAsError=true "$TMP_DIR/neg_sorry.lean") >/dev/null 2>&1; then
  echo "ERROR: negative control 2(i) failed — warningAsError=true unexpectedly accepted sorry" >&2
  exit 1
fi
echo "    Negative control 2(i) passed (warningAsError=true rejected sorry non-zero)"

NEG_SORRY_AXIOMS="$TMP_DIR/neg_sorry_axioms.txt"
(cd "$PROOFS_DIR" && lake env lean "$TMP_DIR/neg_sorry.lean") > "$NEG_SORRY_AXIOMS" 2>&1 || true
if ! grep -q "sorryAx" "$NEG_SORRY_AXIOMS"; then
  echo "ERROR: negative control 2(ii) failed — expected sorryAx in #print axioms output" >&2
  cat "$NEG_SORRY_AXIOMS" >&2
  exit 1
fi
if parse_and_check_axioms "axioms-only" "$PROOFS_DIR/TreedbProofs" "$NEG_SORRY_AXIOMS" 1 >/dev/null 2>&1; then
  echo "ERROR: negative control 2(ii) failed — axiom parser unexpectedly accepted sorryAx" >&2
  exit 1
fi
echo "    Negative control 2(ii) passed (sorryAx emitted and rejected non-zero by axiom parser)"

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

echo "==> All Lean proof verification checks passed!"
