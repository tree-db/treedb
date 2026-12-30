#!/usr/bin/env python3
"""Detect and run newly added or modified Go Test* functions under -race on PRs."""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import pathlib
import re
import shlex
import subprocess
import sys
import tempfile
import unicodedata
from typing import Iterable


HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


@dataclasses.dataclass(frozen=True)
class FuncSpan:
    name: str
    start_line: int
    end_line: int


@dataclasses.dataclass(frozen=True)
class HunkSpan:
    new_start: int
    new_count: int

    def intersects(self, fn: FuncSpan) -> bool:
        if self.new_count == 0:
            # Pure deletion between new_start and new_start + 1 in the new file:
            # match only when the deletion point lies strictly inside [start_line, end_line].
            return fn.start_line <= self.new_start < fn.end_line
        hunk_end = self.new_start + self.new_count - 1
        return not (hunk_end < fn.start_line or self.new_start > fn.end_line)


@dataclasses.dataclass
class PackagePlan:
    module_dir: str  # POSIX relative path from repo root ("." for root module)
    package: str     # "./..." relative to module_dir ("." for module root package)
    touched_files: list[str]
    tests: list[str]
    file_tests: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    test_main_files: list[str] = dataclasses.field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        if self.tests:
            mode = "run_tests"
            run_regex: str | None = f"^({'|'.join(self.tests)})$"
        elif self.test_main_files:
            mode = "run_testmain"
            run_regex = "^$"
        else:
            mode = "compile_only"
            run_regex = None
        return {
            "module_dir": self.module_dir,
            "package": self.package,
            "mode": mode,
            "touched_files": list(self.touched_files),
            "tests": list(self.tests),
            "file_tests": {k: list(v) for k, v in sorted(self.file_tests.items())},
            "test_main_files": list(self.test_main_files),
            "run_regex": run_regex,
        }


def _is_go_test_name(name: str) -> bool:
    """Follow Go testing rules: TestXxx where char after 'Test' is not Unicode category Ll (`unicode.IsLower`).

    Note: `TestMain(m *testing.M)` is excluded by `_is_single_testing_t_param`,
    whereas `TestMain(t *testing.T)` is a normal runnable test in `go test`.
    """
    if not name.startswith("Test"):
        return False
    if len(name) == 4:
        return True
    ch = name[4]
    return unicodedata.category(ch) != "Ll"


def tokenize_go(source: str) -> list[tuple[str, str, int, int]]:
    """Comment/string/raw-backtick-aware Go tokenizer returning (kind, text, start_line, end_line)."""
    tokens: list[tuple[str, str, int, int]] = []
    n = len(source)
    i = 0
    line = 1

    while i < n:
        ch = source[i]
        if ch == "\n":
            line += 1
            i += 1
            continue
        if ch in (" ", "\t", "\r", "\f", "\v"):
            i += 1
            continue

        # Line comment //
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
            continue

        # Block comment /* ... */
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            i += 2
            while i < n:
                if source[i] == "\n":
                    line += 1
                    i += 1
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    i += 2
                    break
                else:
                    i += 1
            continue

        # Raw string literal `...` (no backslash escapes; may span lines)
        if ch == "`":
            start_line = line
            start = i
            i += 1
            while i < n:
                c = source[i]
                if c == "\n":
                    line += 1
                    i += 1
                elif c == "`":
                    i += 1
                    break
                else:
                    i += 1
            tokens.append(("STR", source[start:i], start_line, line))
            continue

        # Interpreted string literal "..." or rune literal '...'
        if ch in ('"', "'"):
            quote = ch
            start_line = line
            start = i
            i += 1
            while i < n:
                c = source[i]
                if c == "\\":
                    if i + 1 < n and source[i + 1] == "\n":
                        line += 1
                    i += 2
                elif c == "\n":
                    line += 1
                    i += 1
                    break
                elif c == quote:
                    i += 1
                    break
                else:
                    i += 1
            tokens.append(("STR", source[start:i], start_line, line))
            continue

        # Identifier
        if ch == "_" or ch.isalpha():
            start = i
            i += 1
            while i < n and (source[i] == "_" or source[i].isalnum()):
                i += 1
            tokens.append(("IDENT", source[start:i], line, line))
            continue

        # Number literal (consume contiguous alnum so identifiers inside hex literals aren't misread)
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] == "_"):
                i += 1
            tokens.append(("NUM", source[start:i], line, line))
            continue

        tokens.append(("PUNCT", ch, line, line))
        i += 1

    return tokens


def _unquote_go_import_path(token_text: str) -> str:
    if len(token_text) >= 2 and token_text[0] == "`" and token_text[-1] == "`":
        return token_text[1:-1]
    if len(token_text) >= 2 and token_text[0] == '"' and token_text[-1] == '"':
        return token_text[1:-1]
    return ""


def _find_testing_import_qualifiers(tokens: list[tuple[str, str, int, int]]) -> set[str]:
    """Return all package qualifiers bound to standard package `"testing"` ("" means dot-import)."""
    qualifiers: set[str] = set()
    m = len(tokens)
    idx = 0
    brace_depth = 0

    def record_spec(alias: str | None, path_tok: str) -> None:
        if _unquote_go_import_path(path_tok) != "testing":
            return
        if alias is None:
            qualifiers.add("testing")
        elif alias == ".":
            qualifiers.add("")
        elif alias != "_":
            qualifiers.add(alias)

    while idx < m:
        kind, text, _, _ = tokens[idx]
        if kind == "PUNCT":
            if text == "{":
                brace_depth += 1
            elif text == "}" and brace_depth > 0:
                brace_depth -= 1
            idx += 1
            continue

        if brace_depth == 0 and kind == "IDENT" and text == "import":
            j = idx + 1
            if j < m and tokens[j][:2] == ("PUNCT", "("):
                j += 1
                while j < m and tokens[j][:2] != ("PUNCT", ")"):
                    if tokens[j][:2] == ("PUNCT", ";"):
                        j += 1
                        continue
                    if tokens[j][0] == "STR":
                        record_spec(None, tokens[j][1])
                        j += 1
                    elif (
                        (tokens[j][0] == "IDENT" or tokens[j][:2] == ("PUNCT", "."))
                        and j + 1 < m
                        and tokens[j + 1][0] == "STR"
                    ):
                        record_spec(tokens[j][1], tokens[j + 1][1])
                        j += 2
                    else:
                        j += 1
                idx = j + 1
                continue
            if j < m and tokens[j][0] == "STR":
                record_spec(None, tokens[j][1])
                idx = j + 1
                continue
            if (
                j + 1 < m
                and (tokens[j][0] == "IDENT" or tokens[j][:2] == ("PUNCT", "."))
                and tokens[j + 1][0] == "STR"
            ):
                record_spec(tokens[j][1], tokens[j + 1][1])
                idx = j + 2
                continue
        idx += 1

    return qualifiers


def _is_single_testing_param(
    param_tokens: list[tuple[str, str, int, int]],
    testing_qualifiers: set[str],
    expected_type: str,
) -> bool:
    """Return True iff parameter tokens represent a single `*testing.<expected_type>` (or alias)."""
    cleaned = [(k, t) for (k, t, _, _) in param_tokens]
    if cleaned and cleaned[-1] == ("PUNCT", ","):
        cleaned = cleaned[:-1]
    if any(tok == ("PUNCT", ",") for tok in cleaned):
        return False
    # Optional leading parameter name before `*`
    if len(cleaned) >= 2 and cleaned[0][0] == "IDENT" and cleaned[1] == ("PUNCT", "*"):
        type_tokens = cleaned[1:]
    else:
        type_tokens = cleaned

    # Qualified pointer type: `*qual.<expected_type>`
    if (
        len(type_tokens) == 4
        and type_tokens[0] == ("PUNCT", "*")
        and type_tokens[1][0] == "IDENT"
        and type_tokens[2] == ("PUNCT", ".")
        and type_tokens[3][0] == "IDENT"
    ):
        qual = type_tokens[1][1]
        type_name = type_tokens[3][1]
        if type_name != expected_type:
            return False
        if qual == "testing" and testing_qualifiers and "testing" not in testing_qualifiers:
            # File explicitly imported `"testing"` under an alias/dot rather than `testing`.
            return False
        return True

    # Unqualified pointer type: `*<expected_type>` (dot-import or `type T = testing.T` alias)
    if len(type_tokens) == 2 and type_tokens[0] == ("PUNCT", "*") and type_tokens[1][0] == "IDENT":
        return type_tokens[1][1] == expected_type

    return False


def _is_single_testing_t_param(
    fn_name: str,
    param_tokens: list[tuple[str, str, int, int]],
    testing_qualifiers: set[str],
) -> bool:
    """Return True iff parameter tokens can represent a single `*testing.T` (including type aliases)."""
    return _is_single_testing_param(param_tokens, testing_qualifiers, "T")


def _parse_go_test_and_main_functions(source: str) -> tuple[list[FuncSpan], list[FuncSpan]]:
    """Extract top-level `func TestXxx(t *testing.T)` and `func TestMain(m *testing.M)` spans."""
    tokens = tokenize_go(source)
    testing_qualifiers = _find_testing_import_qualifiers(tokens)
    m = len(tokens)
    idx = 0
    brace_depth = 0
    tests: list[FuncSpan] = []
    test_mains: list[FuncSpan] = []

    while idx < m:
        kind, text, start_line, _ = tokens[idx]
        if kind == "PUNCT":
            if text == "{":
                brace_depth += 1
            elif text == "}" and brace_depth > 0:
                brace_depth -= 1
            idx += 1
            continue

        if brace_depth == 0 and kind == "IDENT" and text == "func":
            func_line = start_line
            j = idx + 1
            # Method receiver: func (r *Recv) Name(...)
            if j < m and tokens[j][:2] == ("PUNCT", "("):
                pdepth = 1
                j += 1
                while j < m and pdepth > 0:
                    if tokens[j][:2] == ("PUNCT", "("):
                        pdepth += 1
                    elif tokens[j][:2] == ("PUNCT", ")"):
                        pdepth -= 1
                    j += 1
                idx = j
                continue

            if j >= m or tokens[j][0] != "IDENT":
                idx += 1
                continue
            fn_name = tokens[j][1]
            j += 1

            # Generic functions `func TestFoo[T any](...)` are not runnable by `go test`.
            if j >= m or tokens[j][:2] != ("PUNCT", "("):
                idx = j
                continue

            # Collect parameter list `(...)`
            param_tokens: list[tuple[str, str, int, int]] = []
            pdepth = 1
            j += 1
            while j < m and pdepth > 0:
                tk = tokens[j]
                if tk[:2] == ("PUNCT", "("):
                    pdepth += 1
                    param_tokens.append(tk)
                elif tk[:2] == ("PUNCT", ")"):
                    pdepth -= 1
                    if pdepth > 0:
                        param_tokens.append(tk)
                else:
                    param_tokens.append(tk)
                j += 1

            # Runnable `func TestXxx(t *testing.T)` or `func TestMain(m *testing.M)`
            # has no return signature (or an empty result list `()`), followed by `{`.
            body_idx = j
            if (
                body_idx + 1 < m
                and tokens[body_idx][:2] == ("PUNCT", "(")
                and tokens[body_idx + 1][:2] == ("PUNCT", ")")
            ):
                body_idx += 2
            is_test = (
                _is_go_test_name(fn_name)
                and _is_single_testing_t_param(fn_name, param_tokens, testing_qualifiers)
            )
            is_test_main = (
                fn_name == "TestMain"
                and _is_single_testing_param(param_tokens, testing_qualifiers, "M")
            )
            if (is_test or is_test_main) and body_idx < m and tokens[body_idx][:2] == ("PUNCT", "{"):
                j = body_idx
                bdepth = 1
                end_line = tokens[j][3]
                j += 1
                while j < m and bdepth > 0:
                    tk = tokens[j]
                    if tk[:2] == ("PUNCT", "{"):
                        bdepth += 1
                    elif tk[:2] == ("PUNCT", "}"):
                        bdepth -= 1
                        if bdepth == 0:
                            end_line = tk[3]
                    j += 1
                span = FuncSpan(name=fn_name, start_line=func_line, end_line=end_line)
                if is_test:
                    tests.append(span)
                else:
                    test_mains.append(span)
                idx = j
                continue

        idx += 1

    return tests, test_mains


def parse_go_test_functions(source: str) -> list[FuncSpan]:
    """Extract top-level `func TestXxx(t *testing.T)` (including type aliases) line spans from Go source."""
    tests, _ = _parse_go_test_and_main_functions(source)
    return tests


def parse_diff_hunks(diff_text: str) -> list[HunkSpan]:
    hunks: list[HunkSpan] = []
    for line in diff_text.split("\n"):
        match = HUNK_RE.match(line)
        if not match:
            continue
        new_start = int(match.group(1))
        new_count = int(match.group(2)) if match.group(2) is not None else 1
        hunks.append(HunkSpan(new_start=new_start, new_count=new_count))
    return hunks


def _run_git(repo_root: str, args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=repo_root,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _run_git_bytes(repo_root: str, args: list[str], check: bool = True) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["git", *args],
        cwd=repo_root,
        text=False,
        capture_output=True,
        check=check,
    )


def _run_git_lf_text(repo_root: str, args: list[str], check: bool = True) -> str:
    """Run git and decode stdout as UTF-8 without universal newline translation.

    Preserves exact LF-based line numbers matching Git diff hunks even when a
    Go comment or raw string contains standalone CR (`\\r`) bytes.
    """
    proc = _run_git_bytes(repo_root, args, check=check)
    if proc.returncode != 0:
        return ""
    return proc.stdout.decode("utf-8", errors="replace")


def _is_excluded_test_path(rel_posix: str) -> bool:
    if not rel_posix.endswith("_test.go"):
        return True
    parts = pathlib.PurePosixPath(rel_posix).parts
    for part in parts:
        if part in ("vendor", "testdata") or part.startswith(("_", ".")):
            return True
    return False


def _blob_exists_at_commit(repo_root: str, commit: str, rel_posix: str) -> bool:
    proc = _run_git(repo_root, ["cat-file", "-e", f"{commit}:{rel_posix}"], check=False)
    return proc.returncode == 0


def _resolve_module_and_package(repo_root: str, commit: str, rel_posix: str) -> tuple[str, str]:
    pure = pathlib.PurePosixPath(rel_posix)
    pkg_dir = pure.parent
    cur = pkg_dir
    mod_dir = pathlib.PurePosixPath(".")
    while True:
        gomod_rel = "go.mod" if str(cur) in ("", ".") else f"{cur.as_posix()}/go.mod"
        if _blob_exists_at_commit(repo_root, commit, gomod_rel):
            mod_dir = cur
            break
        if str(cur) in ("", "."):
            break
        cur = cur.parent

    mod_str = "." if str(mod_dir) in ("", ".") else mod_dir.as_posix()
    if pkg_dir == mod_dir:
        pkg_arg = "."
    elif mod_str == ".":
        pkg_arg = f"./{pkg_dir.as_posix()}"
    else:
        rel_pkg = pkg_dir.relative_to(mod_dir).as_posix()
        pkg_arg = f"./{rel_pkg}"
    return mod_str, pkg_arg


_KNOWN_GOOS = frozenset({
    "aix", "android", "darwin", "dragonfly", "freebsd", "hurd", "illumos",
    "ios", "js", "linux", "nacl", "netbsd", "openbsd", "plan9", "solaris",
    "wasip1", "windows", "zos",
})
_KNOWN_GOARCH = frozenset({
    "386", "amd64", "amd64p32", "arm", "armbe", "arm64", "arm64be",
    "loong64", "mips", "mipsle", "mips64", "mips64le", "mips64p32",
    "mips64p32le", "ppc", "ppc64", "ppc64le", "riscv", "riscv64",
    "s390", "s390x", "sparc", "sparc64", "wasm",
})


_GO_BUILD_LINE_RE = re.compile(r"^//go:build(?:[ \t].*)?$")
_PLUS_BUILD_LINE_RE = re.compile(r"^//[ \t]*\+build(?:[ \t].*)?$")


def _extract_build_constraint_lines(source: str) -> tuple[str, ...]:
    """Return effective leading Go build constraints before the `package` clause.

    Follows Go `go/build` rules:
    - `//go:build` directives apply anywhere before `package` (no blank line required,
      even after `/* ... */` block comments) and supersede legacy `// +build` directives.
    - Legacy `// +build` directives are only recognized in the leading run of blank
      lines and `//` line comments before any `/* ... */` block comment or code token,
      and apply only when followed by at least one blank line before the boundary.
    """
    go_build: list[str] = []
    plus_pending: list[str] = []
    plus_effective: list[str] = []
    allow_plus_build = True
    in_block_comment = False

    text = source.lstrip("\ufeff")
    for raw_line in text.split("\n"):
        line = raw_line.strip()
        started_outside_block = not in_block_comment and not line.startswith("/*")
        if in_block_comment:
            end_idx = line.find("*/")
            if end_idx == -1:
                continue
            in_block_comment = False
            line = line[end_idx + 2 :].strip()
            if not line:
                continue

        if not line:
            if allow_plus_build and plus_pending:
                plus_effective.extend(plus_pending)
                plus_pending.clear()
            continue

        # Any `/* ... */` block comment terminates the legacy `// +build` header
        # boundary (un-separated pending `// +build` lines become doc comments),
        # while `//go:build` scanning continues on subsequent physical lines until
        # the `package` clause.
        if line.startswith("/*"):
            allow_plus_build = False
            plus_pending.clear()
            while line.startswith("/*"):
                end_idx = line.find("*/", 2)
                if end_idx == -1:
                    in_block_comment = True
                    line = ""
                    break
                line = line[end_idx + 2 :].strip()
            if not line:
                continue

        if line.startswith("//"):
            if started_outside_block:
                if _GO_BUILD_LINE_RE.match(line):
                    go_build.append(" ".join(line.split()))
                elif allow_plus_build and _PLUS_BUILD_LINE_RE.match(line):
                    plus_pending.append(" ".join(line.split()))
            continue

        # Any non-comment, non-blank token (normally `package ...`) ends the
        # build-constraint header; any pending `// +build` lines without a
        # separating blank line are doc comments, not build constraints.
        break

    if go_build:
        return ("go:build", *go_build)
    if plus_effective:
        return ("+build", *plus_effective)
    return ()


def _go_filename_constraint_suffix(rel_posix: str) -> tuple[str, ...]:
    """Return any implicit Go _GOOS / _GOARCH build-constraint tokens on a *_test.go filename."""
    base = pathlib.PurePosixPath(rel_posix).name
    if not base.endswith("_test.go"):
        return ()
    stem = base[: -len("_test.go")]
    parts = stem.split("_")
    if len(parts) >= 3 and parts[-2] in _KNOWN_GOOS and parts[-1] in _KNOWN_GOARCH:
        return (parts[-2], parts[-1])
    if len(parts) >= 2 and (parts[-1] in _KNOWN_GOOS or parts[-1] in _KNOWN_GOARCH):
        return (parts[-1],)
    return ()


_REGULAR_FILE_MODES = frozenset({"100644", "100755"})


@dataclasses.dataclass(frozen=True)
class _DiffEntry:
    old_mode: str
    new_mode: str
    old_oid: str
    new_oid: str
    status: str
    old_path: str | None
    new_path: str


def _parse_raw_diff_z(raw: bytes) -> list[_DiffEntry]:
    """Parse `git diff --raw --no-abbrev -M -z` records."""
    tokens = raw.split(b"\x00")
    entries: list[_DiffEntry] = []
    i = 0
    n = len(tokens)
    while i < n:
        if not tokens[i]:
            i += 1
            continue
        meta = os.fsdecode(tokens[i]).lstrip(":")
        parts = meta.split()
        i += 1
        if len(parts) < 5:
            continue
        old_mode, new_mode, old_oid, new_oid, status = parts[:5]
        if status.startswith(("R", "C")):
            if i + 1 >= n:
                break
            old_p = os.fsdecode(tokens[i])
            new_p = os.fsdecode(tokens[i + 1])
            i += 2
            entries.append(_DiffEntry(old_mode, new_mode, old_oid, new_oid, status, old_p, new_p))
        else:
            if i >= n:
                break
            new_p = os.fsdecode(tokens[i])
            i += 1
            entries.append(_DiffEntry(old_mode, new_mode, old_oid, new_oid, status, None, new_p))
    return entries


def build_execution_plan(repo_root: str, base_ref: str, head_ref: str) -> tuple[str, str, list[PackagePlan]]:
    head_sha = _run_git(repo_root, ["rev-parse", "--verify", f"{head_ref}^{{commit}}"]).stdout.strip()
    base_sha = _run_git(repo_root, ["rev-parse", "--verify", f"{base_ref}^{{commit}}"]).stdout.strip()
    merge_base = _run_git(repo_root, ["merge-base", base_sha, head_sha]).stdout.strip()

    raw_bytes = _run_git_bytes(
        repo_root,
        ["diff", "--raw", "--no-abbrev", "-M", "-z", "--diff-filter=AMRT", f"{merge_base}..{head_sha}"],
    ).stdout
    entries = _parse_raw_diff_z(raw_bytes)

    grouped: dict[tuple[str, str], tuple[list[str], dict[str, set[str]], set[str]]] = {}
    for entry in sorted(entries, key=lambda e: e.new_path):
        rel_posix = entry.new_path
        if _is_excluded_test_path(rel_posix):
            continue
        if entry.new_mode not in _REGULAR_FILE_MODES:
            # Skip non-regular entries at HEAD (e.g. symlinks or gitlinks).
            continue
        src = _run_git_lf_text(repo_root, ["show", f"{head_sha}:{rel_posix}"])
        funcs, test_mains = _parse_go_test_and_main_functions(src)
        test_main_touched = False

        if entry.status.startswith("R") and entry.old_path is not None:
            old_posix = entry.old_path
            same_pkg = pathlib.PurePosixPath(old_posix).parent == pathlib.PurePosixPath(rel_posix).parent
            same_suffix = _go_filename_constraint_suffix(old_posix) == _go_filename_constraint_suffix(rel_posix)
            was_regular = entry.old_mode in _REGULAR_FILE_MODES
            base_src = _run_git_lf_text(repo_root, ["show", f"{merge_base}:{old_posix}"], check=False) if was_regular else ""
            same_tags = was_regular and (_extract_build_constraint_lines(base_src) == _extract_build_constraint_lines(src))
            if was_regular and same_pkg and same_suffix and same_tags and not _is_excluded_test_path(old_posix):
                if entry.old_oid and entry.old_oid == entry.new_oid:
                    matched: set[str] = set()
                else:
                    diff_out = _run_git_lf_text(
                        repo_root,
                        [
                            "diff",
                            "--text",
                            "--no-textconv",
                            "-U0",
                            "-M",
                            f"{merge_base}..{head_sha}",
                            "--",
                            f":(literal){old_posix}",
                            f":(literal){rel_posix}",
                        ],
                    )
                    hunks = parse_diff_hunks(diff_out)
                    matched = {fn.name for fn in funcs if any(h.intersects(fn) for h in hunks)}
                    test_main_touched = any(h.intersects(tm) for tm in test_mains for h in hunks)
            else:
                # Moved into a new package, renamed from non-test/non-regular file, or
                # filename/header build constraint changed -> run all runnable tests in file.
                matched = {fn.name for fn in funcs}
                test_main_touched = bool(test_mains)
        elif entry.status in ("A", "T"):
            # Newly added regular *_test.go file or typechange (e.g. symlink -> regular
            # file): select all runnable tests directly and retain for compile coverage.
            matched = {fn.name for fn in funcs}
            test_main_touched = bool(test_mains)
        else:
            if entry.old_oid and entry.old_oid == entry.new_oid:
                # Pure metadata/mode-only change with identical blob content.
                continue
            diff_out = _run_git_lf_text(
                repo_root,
                [
                    "diff",
                    "--text",
                    "--no-textconv",
                    "-U0",
                    "--no-renames",
                    f"{merge_base}..{head_sha}",
                    "--",
                    f":(literal){rel_posix}",
                ],
            )
            hunks = parse_diff_hunks(diff_out)
            base_src = _run_git_lf_text(repo_root, ["show", f"{merge_base}:{rel_posix}"], check=False)
            tags_changed = _extract_build_constraint_lines(base_src) != _extract_build_constraint_lines(src)
            if tags_changed:
                # A build-tag edit (e.g. `!race` -> `race` or block comment above
                # legacy `// +build !race`) can make existing tests newly eligible
                # without touching any function body lines.
                matched = {fn.name for fn in funcs}
                test_main_touched = bool(test_mains)
            else:
                matched = {fn.name for fn in funcs if any(h.intersects(fn) for h in hunks)}
                test_main_touched = any(h.intersects(tm) for tm in test_mains for h in hunks)

        key = _resolve_module_and_package(repo_root, head_sha, rel_posix)
        if key not in grouped:
            grouped[key] = ([], {}, set())
        grouped[key][0].append(rel_posix)
        grouped[key][1][rel_posix] = matched
        if test_main_touched:
            grouped[key][2].add(rel_posix)

    plans: list[PackagePlan] = []
    for (mod_dir, pkg_arg) in sorted(grouped.keys()):
        files, by_file, tm_files = grouped[(mod_dir, pkg_arg)]
        all_tests = sorted({t for ts in by_file.values() for t in ts})
        plans.append(
            PackagePlan(
                module_dir=mod_dir,
                package=pkg_arg,
                touched_files=sorted(files),
                tests=all_tests,
                file_tests={f: sorted(ts) for f, ts in sorted(by_file.items())},
                test_main_files=sorted(tm_files),
            )
        )
    return merge_base, head_sha, plans


def _is_go_list_no_files_error(err_msg: str) -> bool:
    """Match Go `go/build` no-files/constraint-exclusion diagnostics, not arbitrary import-path text."""
    lower = err_msg.strip().lower()
    return (
        "build constraints exclude all go files in " in lower
        or lower.startswith("no go files in ")
        or ": no go files in " in lower
    )


def _active_package_test_files(mod_cwd: str, pkg_arg: str, env: dict[str, str]) -> tuple[set[str] | None, str]:
    """Return active test filenames (TestGoFiles + XTestGoFiles) under `go list -race`, or None to let `go test` surface compile errors."""
    proc = subprocess.run(
        [
            "go",
            "list",
            "-race",
            "-e",
            "-json",
            pkg_arg,
        ],
        cwd=mod_cwd,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    out = proc.stdout.strip()
    if not out:
        err_msg = proc.stderr.strip()
        if _is_go_list_no_files_error(err_msg):
            return set(), err_msg
        return None, ""
    try:
        info = json.loads(out)
    except json.JSONDecodeError:
        return None, ""
    err_obj = info.get("Error") or {}
    err_msg = str(err_obj.get("Err") or "").strip()
    if err_msg:
        if _is_go_list_no_files_error(err_msg):
            return set(), err_msg
        # Surface genuine syntax/type/import errors via `go test` so the step fails loudly.
        return None, ""
    active: set[str] = set()
    for key in ("TestGoFiles", "XTestGoFiles"):
        for fname in info.get(key) or []:
            active.add(str(fname))
    if not active:
        return set(), "0 active *_test.go files for current GOOS/GOARCH/tags"
    return active, ""


SKIP_LINE_RE = re.compile(r"^\s*--- SKIP:\s+(\S+)\s+\(")


def parse_skipped_tests(output: str) -> list[str]:
    """Return deduplicated Go test/subtest names that emitted `--- SKIP:` in order."""
    skipped: list[str] = []
    seen: set[str] = set()
    for line in output.splitlines():
        m = SKIP_LINE_RE.match(line)
        if not m:
            continue
        name = m.group(1)
        if name not in seen:
            seen.add(name)
            skipped.append(name)
    return skipped


def _escape_gha_message(msg: str) -> str:
    return msg.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _report_short_skips(
    module_dir: str,
    pkg_arg: str,
    skipped: list[str],
    run_regex: str,
) -> None:
    if not skipped:
        return
    names = ", ".join(skipped)
    base_cmd = f"go test -race -count=1 {pkg_arg} -run '{run_regex}'"
    if module_dir not in ("", "."):
        rerun_cmd = f"(cd {shlex.quote(module_dir)} && {base_cmd})"
    else:
        rerun_cmd = base_cmd
    print(
        f"[warn-short-skip] module={module_dir} pkg={pkg_arg}: "
        f"{len(skipped)} selected test(s) called t.Skip under -short: {names}; "
        f"rerun without -short: {rerun_cmd}",
        flush=True,
    )
    if os.environ.get("GITHUB_ACTIONS") == "true":
        title = "Touched Go test skipped under -short"
        msg = f"module={module_dir} pkg={pkg_arg} skipped {len(skipped)} test(s) under -short: {names}"
        print(f"::warning title={title}::{_escape_gha_message(msg)}", flush=True)
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if summary_path:
        try:
            with open(summary_path, "a", encoding="utf-8") as fh:
                fh.write(f"### Skipped touched Go tests under `-short` (`{module_dir}` `{pkg_arg}`)\n\n")
                for name in skipped:
                    fh.write(f"- `{name}`\n")
                fh.write(f"\nRerun without `-short`:\n```sh\n{rerun_cmd}\n```\n\n")
        except OSError as exc:
            print(f"[warn-short-skip] failed to write GITHUB_STEP_SUMMARY: {exc}", file=sys.stderr, flush=True)


def execute_plans(
    repo_root: str,
    plans: Iterable[PackagePlan],
    timeout: str = "15m",
    short: bool = False,
) -> int:
    plan_list = list(plans)
    if not plan_list:
        print("No touched *_test.go packages found; nothing to run.", flush=True)
        return 0

    env = os.environ.copy()
    env["CGO_ENABLED"] = "1"

    for plan in plan_list:
        mod_cwd = repo_root if plan.module_dir == "." else os.path.join(repo_root, *plan.module_dir.split("/"))
        active_files, skip_reason = _active_package_test_files(mod_cwd, plan.package, env)
        if active_files is not None:
            if not active_files:
                print(
                    f"[skip] module={plan.module_dir} pkg={plan.package}: {skip_reason}",
                    flush=True,
                )
                continue
            active_touched = [
                rel for rel in plan.touched_files if pathlib.PurePosixPath(rel).name in active_files
            ]
            if not active_touched:
                print(
                    f"[skip] module={plan.module_dir} pkg={plan.package}: touched *_test.go files excluded by -race build constraints",
                    flush=True,
                )
                continue
            if plan.file_tests:
                selected_tests = sorted(
                    {
                        t
                        for rel in active_touched
                        for t in plan.file_tests.get(rel, [])
                    }
                )
            else:
                selected_tests = list(plan.tests)
            active_touched_set = set(active_touched)
            run_test_main = any(rel in active_touched_set for rel in plan.test_main_files)
        else:
            selected_tests = list(plan.tests)
            run_test_main = bool(plan.test_main_files)

        if selected_tests or run_test_main:
            run_regex = f"^({'|'.join(selected_tests)})$" if selected_tests else "^$"
            cmd = [
                "go",
                "test",
                "-trimpath",
                "-race",
                "-count=1",
                "-timeout",
                timeout,
            ]
            if short:
                cmd.append("-short")
            cmd.extend(["-v", plan.package, "-run", run_regex])
            print(
                f"[run-touched-tests] (module={plan.module_dir}) {' '.join(cmd)}",
                flush=True,
            )
            if short:
                proc = subprocess.Popen(
                    cmd,
                    cwd=mod_cwd,
                    env=env,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
                skipped: list[str] = []
                seen_skipped: set[str] = set()
                assert proc.stdout is not None
                for line in proc.stdout:
                    sys.stdout.write(line)
                    sys.stdout.flush()
                    m = SKIP_LINE_RE.match(line)
                    if m:
                        name = m.group(1)
                        if name not in seen_skipped:
                            seen_skipped.add(name)
                            skipped.append(name)
                rc = proc.wait()
                if skipped:
                    _report_short_skips(plan.module_dir, plan.package, skipped, run_regex)
                if rc != 0:
                    return rc
            else:
                res = subprocess.run(cmd, cwd=mod_cwd, env=env, check=False)
                if res.returncode != 0:
                    return res.returncode
        else:
            with tempfile.TemporaryDirectory(prefix="treedb-touched-test-") as tmpdir:
                out_bin = os.path.join(tmpdir, "pkg.test")
                cmd = [
                    "go",
                    "test",
                    "-trimpath",
                    "-c",
                    "-race",
                    "-o",
                    out_bin,
                    plan.package,
                ]
                print(
                    f"[compile-touched-test-pkg] (module={plan.module_dir}) {' '.join(cmd)}",
                    flush=True,
                )
                res = subprocess.run(cmd, cwd=mod_cwd, env=env, check=False)
                if res.returncode != 0:
                    return res.returncode

    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run newly added or modified Go Test* functions under -race."
    )
    parser.add_argument("--repo-root", default=".", help="Path to git repository root (default: .)")
    parser.add_argument("--base", required=True, help="Base commit/ref (resolved via git merge-base)")
    parser.add_argument("--head", default="HEAD", help="Head commit/ref (default: HEAD)")
    parser.add_argument("--timeout", default="15m", help="Per-package go test -timeout (default: 15m)")
    parser.add_argument("--short", action="store_true", help="Pass -short to go test")
    parser.add_argument("--dry-run", action="store_true", help="Emit JSON execution plan without running go test")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = os.path.abspath(args.repo_root)
    merge_base, head_sha, plans = build_execution_plan(repo_root, args.base, args.head)
    payload = {
        "merge_base": merge_base,
        "head": head_sha,
        "packages": [p.to_dict() for p in plans],
    }
    if args.dry_run:
        print(json.dumps(payload, indent=2), flush=True)
        return 0
    checked_out_head = _run_git(repo_root, ["rev-parse", "--verify", "HEAD^{commit}"]).stdout.strip()
    if head_sha != checked_out_head:
        print(
            f"error: --head {head_sha} does not match checked-out HEAD {checked_out_head}; "
            "checkout that commit before executing tests or pass --dry-run",
            file=sys.stderr,
            flush=True,
        )
        return 2
    print(
        f"Touched Go test plan ({merge_base[:12]}..{head_sha[:12]}): {len(plans)} package(s)",
        flush=True,
    )
    return execute_plans(repo_root, plans, timeout=args.timeout, short=args.short)


if __name__ == "__main__":
    sys.exit(main())
