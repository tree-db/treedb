from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import run_touched_go_tests


def _git(cwd: str, *args: str) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=cwd,
        text=True,
        capture_output=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_repo(tmp: str) -> None:
    _git(tmp, "init", "-b", "main")
    _git(tmp, "config", "user.name", "Test Bot")
    _git(tmp, "config", "user.email", "test@example.invalid")


def _write(root: str, rel: str, content: str) -> None:
    full = os.path.join(root, *rel.split("/"))
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", encoding="utf-8") as fh:
        fh.write(content)


class RunTouchedGoTestsUnitTest(unittest.TestCase):
    def test_lexer_ignores_unbalanced_braces_in_raw_strings_quotes_and_comments(self) -> None:
        src = '''package sample

import "testing"

// func TestFakeInLineComment(t *testing.T) {
/*
func TestFakeInBlockComment(t *testing.T) {
    {{{
*/

func TestSQLWithRawBackticksAndBraces(
\tt *testing.T,
) {
\tq := `SELECT '{"unbalanced": {{{' FROM hits WHERE x = "}"`
\ts := "escaped quote \\" and brace {{{"
\tr := '{'
\t_ = q
\t_ = s
\t_ = r
}

func TestMain(m *testing.M) {
\t_ = m
}

func TesthelperLowercaseNotRunnable(t *testing.T) {
\t_ = t
}

func TestMultiArgHelper(t *testing.T, x int) {
\t_ = x
}

type suite struct{}

func (s *suite) TestMethodReceiverIgnored(t *testing.T) {
\t_ = t
}

func TestSecondValid_1(t *testing.T) {
\tt.Log("ok")
}
'''
        spans = run_touched_go_tests.parse_go_test_functions(src)
        self.assertEqual(
            [(s.name, s.start_line, s.end_line) for s in spans],
            [
                ("TestSQLWithRawBackticksAndBraces", 11, 20),
                ("TestSecondValid_1", 40, 42),
            ],
        )

    def test_plan_detects_added_modified_and_pure_deleted_lines_and_merge_base(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "collections/cache_test.go",
                """package collections

import "testing"

func TestUntouchedBefore(t *testing.T) {
\tt.Log("before")
}

func TestExistingBodyModified(t *testing.T) {
\ta := 1
\tb := 2
\t_ = a + b
}

func TestExistingLineDeleted(t *testing.T) {
\ta := 1
\tb := 2
\tc := 3
\t_ = a + b + c
}
""",
            )
            _write(
                tmp,
                "engine/helper_only_test.go",
                """package engine

import "testing"

func TestMain(m *testing.M) {
\tm.Run()
}

func helperVal() int { return 1 }
""",
            )
            _write(
                tmp,
                "oldpkg/removed_test.go",
                """package oldpkg

import "testing"

func TestWillBeDeleted(t *testing.T) {}
""",
            )
            _write(tmp, "query/simdgen/go.mod", "module example.com/simdgen\n\ngo 1.26.0\n")
            _write(
                tmp,
                "query/simdgen/gen_test.go",
                """package simdgen

import "testing"

func TestExistingSimd(t *testing.T) {}
""",
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "initial")
            branch_point = _git(tmp, "rev-parse", "HEAD")

            # Feature branch off branch_point
            _git(tmp, "checkout", "-b", "feat/pr")
            _write(
                tmp,
                "collections/cache_test.go",
                """package collections

import "testing"

func TestUntouchedBefore(t *testing.T) {
\tt.Log("before")
}

func TestExistingBodyModified(t *testing.T) {
\ta := 1
\tb := 42
\t_ = a + b
}

func TestExistingLineDeleted(t *testing.T) {
\ta := 1
\tc := 3
\t_ = a + c
}

func TestNewlyAdded(
\tt *testing.T,
) {
\traw := `{"brace": {{{`
\t_ = raw
}
""",
            )
            _write(
                tmp,
                "engine/helper_only_test.go",
                """package engine

import "testing"

func TestMain(m *testing.M) {
\tm.Run()
}

func helperVal() int { return 2 }
""",
            )
            os.remove(os.path.join(tmp, "oldpkg", "removed_test.go"))
            _write(
                tmp,
                "query/simdgen/sub/kern_test.go",
                """package sub

import "testing"

func TestNestedGoModKernel(t *testing.T) {}
""",
            )
            _write(
                tmp,
                "testdata/ignored_test.go",
                """package testdata

import "testing"

func TestIgnoredInTestdata(t *testing.T) {}
""",
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "pr changes")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            # Advance main independently so merge-base(main, pr_head) == branch_point != main!
            _git(tmp, "checkout", "main")
            _write(
                tmp,
                "other/main_advance_test.go",
                """package other

import "testing"

func TestAddedOnMainAfterBranch(t *testing.T) {}
""",
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "advance main")
            main_tip = _git(tmp, "rev-parse", "HEAD")

            merge_base, head_sha, plans = run_touched_go_tests.build_execution_plan(
                tmp, main_tip, pr_head
            )
            self.assertEqual(merge_base, branch_point)
            self.assertEqual(head_sha, pr_head)

            by_key = {(p.module_dir, p.package): p.to_dict() for p in plans}
            self.assertEqual(
                set(by_key.keys()),
                {
                    (".", "./collections"),
                    (".", "./engine"),
                    ("query/simdgen", "./sub"),
                },
            )
            self.assertEqual(
                by_key[(".", "./collections")]["tests"],
                [
                    "TestExistingBodyModified",
                    "TestExistingLineDeleted",
                    "TestNewlyAdded",
                ],
            )
            self.assertEqual(by_key[(".", "./collections")]["mode"], "run_tests")
            self.assertEqual(by_key[(".", "./engine")]["tests"], [])
            self.assertEqual(by_key[(".", "./engine")]["mode"], "compile_only")
            self.assertEqual(
                by_key[("query/simdgen", "./sub")]["tests"],
                ["TestNestedGoModKernel"],
            )

            # Verify CLI --dry-run JSON output
            with mock.patch("builtins.print") as mocked_print:
                rc = run_touched_go_tests.main(
                    ["--repo-root", tmp, "--base", main_tip, "--head", pr_head, "--dry-run"]
                )
            self.assertEqual(rc, 0)
            printed = mocked_print.call_args[0][0]
            parsed = json.loads(printed)
            self.assertEqual(parsed["merge_base"], branch_point)
            self.assertEqual(len(parsed["packages"]), 3)

    def test_execute_plans_uses_tempdir_for_compile_only_and_cleans_up(self) -> None:
        recorded_cmds: list[tuple[list[str], str, str]] = []
        created_bins: list[str] = []

        def fake_run(cmd: list[str], cwd: str, env: dict[str, str], **kwargs):
            if cmd[:2] == ["go", "list"]:
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout=json.dumps({"TestGoFiles": ["a_test.go", "helper_test.go"]}),
                    stderr="",
                )
            recorded_cmds.append((list(cmd), cwd, env.get("CGO_ENABLED", "")))
            if "-o" in cmd:
                out_path = cmd[cmd.index("-o") + 1]
                created_bins.append(out_path)
                with open(out_path, "wb") as fh:
                    fh.write(b"fake-test-bin")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as tmp:
            plans = [
                run_touched_go_tests.PackagePlan(
                    module_dir=".",
                    package="./collections",
                    touched_files=["collections/a_test.go"],
                    tests=["TestAlpha", "TestBeta"],
                ),
                run_touched_go_tests.PackagePlan(
                    module_dir=".",
                    package="./engine",
                    touched_files=["engine/helper_test.go"],
                    tests=[],
                ),
            ]
            with mock.patch.object(subprocess, "run", side_effect=fake_run):
                rc = run_touched_go_tests.execute_plans(tmp, plans, timeout="10m")
            self.assertEqual(rc, 0)
            self.assertEqual(len(recorded_cmds), 2)
            self.assertEqual(recorded_cmds[0][2], "1")
            self.assertIn("-race", recorded_cmds[0][0])
            self.assertIn("^(TestAlpha|TestBeta)$", recorded_cmds[0][0])
            self.assertIn("-c", recorded_cmds[1][0])
            self.assertEqual(len(created_bins), 1)
            # Temporary directory and compiled test binary must be cleaned up!
            self.assertFalse(os.path.exists(created_bins[0]))
            self.assertEqual(os.listdir(tmp), [])

    def test_preflight_passes_race_build_flag_for_race_tagged_packages(self) -> None:
        list_cmds: list[list[str]] = []
        test_cmds: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str, env: dict[str, str], **kwargs):
            if cmd[:2] == ["go", "list"]:
                list_cmds.append(list(cmd))
                # Simulate a package where only_race_test.go is active under -race,
                # while excluded_norace_test.go is NOT active under -race.
                if "-race" in cmd:
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        stdout=json.dumps({"TestGoFiles": ["only_race_test.go", "other_active_test.go"]}),
                        stderr="",
                    )
                return subprocess.CompletedProcess(
                    cmd, 0, stdout=json.dumps({"TestGoFiles": []}), stderr=""
                )
            test_cmds.append(list(cmd))
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as tmp:
            plans = [
                run_touched_go_tests.PackagePlan(
                    module_dir=".",
                    package="./raceonly",
                    touched_files=["raceonly/only_race_test.go", "raceonly/excluded_norace_test.go"],
                    tests=["TestExcludedNoRace", "TestRaceOnly"],
                    file_tests={
                        "raceonly/only_race_test.go": ["TestRaceOnly"],
                        "raceonly/excluded_norace_test.go": ["TestExcludedNoRace"],
                    },
                ),
                run_touched_go_tests.PackagePlan(
                    module_dir=".",
                    package="./noraceonly",
                    touched_files=["noraceonly/excluded_norace_test.go"],
                    tests=["TestExcludedNoRace"],
                    file_tests={"noraceonly/excluded_norace_test.go": ["TestExcludedNoRace"]},
                ),
            ]
            with mock.patch.object(subprocess, "run", side_effect=fake_run):
                rc = run_touched_go_tests.execute_plans(tmp, plans, timeout="5m")
            self.assertEqual(rc, 0)
            self.assertEqual(len(list_cmds), 2)
            self.assertIn("-race", list_cmds[0])
            # Only raceonly's active TestRaceOnly runs; excluded_norace_test.go is
            # filtered out and noraceonly is skipped despite other_active_test.go.
            self.assertEqual(len(test_cmds), 1)
            self.assertIn("^(TestRaceOnly)$", test_cmds[0])

    def test_rename_aware_diff_compile_only_same_pkg_and_runs_changed_or_moved(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/pure_old_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestPureMoved(t *testing.T) {\n\tt.Log("same")\n}\n',
            )
            _write(
                tmp,
                "pkg/mod_old_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestKeep(t *testing.T) {\n\tt.Log("a")\n\tt.Log("b")\n\tt.Log("c")\n\tt.Log("d")\n}\n\nfunc TestChangedAfterRename(t *testing.T) {\n\tv := 1\n\t_ = v\n}\n',
            )
            _write(
                tmp,
                "pkg/os_old_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestBecomesLinux(t *testing.T) {\n\tt.Log("os")\n}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/renames")
            _git(tmp, "mv", "pkg/pure_old_test.go", "pkg/pure_new_test.go")
            _git(tmp, "mv", "pkg/mod_old_test.go", "pkg/mod_new_test.go")
            _write(
                tmp,
                "pkg/mod_new_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestKeep(t *testing.T) {\n\tt.Log("a")\n\tt.Log("b")\n\tt.Log("c")\n\tt.Log("d")\n}\n\nfunc TestChangedAfterRename(t *testing.T) {\n\tv := 2\n\t_ = v\n}\n',
            )
            _git(tmp, "mv", "pkg/os_old_test.go", "pkg/os_linux_test.go")
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "renames")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            # pure_new_test.go is R100 same-pkg -> [] (compile-only coverage)
            # mod_new_test.go runs ONLY TestChangedAfterRename (not TestKeep)
            # os_linux_test.go changed GOOS suffix -> runs TestBecomesLinux
            self.assertEqual(plans[0].file_tests["pkg/pure_new_test.go"], [])
            self.assertEqual(plans[0].file_tests["pkg/mod_new_test.go"], ["TestChangedAfterRename"])
            self.assertEqual(plans[0].file_tests["pkg/os_linux_test.go"], ["TestBecomesLinux"])
            self.assertEqual(plans[0].tests, ["TestBecomesLinux", "TestChangedAfterRename"])

    def test_build_tag_only_edit_selects_all_tests_in_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/tagged_test.go",
                '//go:build !race\n\npackage pkg\n\nimport "testing"\n\nfunc TestNewlyEligible(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/buildtag")
            _write(
                tmp,
                "pkg/tagged_test.go",
                '//go:build race\n\npackage pkg\n\nimport "testing"\n\nfunc TestNewlyEligible(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "enable under race")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].file_tests["pkg/tagged_test.go"], ["TestNewlyEligible"])
            self.assertEqual(plans[0].tests, ["TestNewlyEligible"])

    def test_aliased_and_dot_testing_imports_recognized(self) -> None:
        aliased_src = '''package sample

import (
\tgotest "testing"
)

func TestWithAlias(t *gotest.T) {
\tt.Log("ok")
}

func TestWrongQualifierIgnored(t *testing.T) {}
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(aliased_src)],
            ["TestWithAlias"],
        )

        dot_src = '''package sample

import . "testing"

func TestDotImport(t *T) {}
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(dot_src)],
            ["TestDotImport"],
        )

    def test_unquoted_paths_literal_pathspec_and_head_mismatch_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/xa_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestAlpha(t *testing.T) {\n\ta := 1\n\t_ = a\n}\n',
            )
            _write(
                tmp,
                "pkg/x[ab]_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestGlobLiteral(t *testing.T) {\n\tb := 1\n\t_ = b\n}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            # Modify xa_test.go (lines 6) and add a non-ASCII quoted filename;
            # modify x[ab]_test.go only in a helper outside TestGlobLiteral so
            # glob expansion matching xa_test.go would falsely select TestGlobLiteral.
            _git(tmp, "checkout", "-b", "feat/paths")
            _write(
                tmp,
                "pkg/xa_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestAlpha(t *testing.T) {\n\ta := 2\n\t_ = a\n}\n',
            )
            _write(
                tmp,
                "pkg/x[ab]_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestGlobLiteral(t *testing.T) {\n\tb := 1\n\t_ = b\n}\n\nfunc helper() int { return 2 }\n',
            )
            _write(
                tmp,
                "pkg/café_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestUnicodeFile(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "update paths")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].tests, ["TestAlpha", "TestUnicodeFile"])

            # Non-dry-run CLI must fail closed when --head differs from checked-out HEAD.
            _git(tmp, "checkout", "main")
            with mock.patch("sys.stderr"):
                rc = run_touched_go_tests.main(
                    ["--repo-root", tmp, "--base", base_sha, "--head", pr_head]
                )
            self.assertEqual(rc, 2)

    def test_testmain_t_vs_m_signatures(self) -> None:
        src_t = '''package sample

import "testing"

func TestMain(t *testing.T) {
\tt.Log("ordinary test")
}
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(src_t)],
            ["TestMain"],
        )

        src_m = '''package sample

import "testing"

func TestMain(m *testing.M) {
\t_ = m.Run()
}
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(src_m)],
            [],
        )

    def test_rename_ignored_prefix_to_visible_runs_all_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/_feature_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestWasUnderscore(t *testing.T) {}\n',
            )
            _write(
                tmp,
                "pkg/.hidden_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestWasDot(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/unhide")
            _git(tmp, "mv", "pkg/_feature_test.go", "pkg/feature_test.go")
            _git(tmp, "mv", "pkg/.hidden_test.go", "pkg/hidden_test.go")
            _git(tmp, "commit", "-m", "rename ignored files to visible")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].file_tests["pkg/feature_test.go"], ["TestWasUnderscore"])
            self.assertEqual(plans[0].file_tests["pkg/hidden_test.go"], ["TestWasDot"])
            self.assertEqual(plans[0].tests, ["TestWasDot", "TestWasUnderscore"])

    def test_legacy_plus_build_blank_line_removal_triggers_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/legacy_test.go",
                '// +build !race\n\npackage pkg\n\nimport "testing"\n\nfunc TestLegacyTag(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/drop-blank-line")
            _write(
                tmp,
                "pkg/legacy_test.go",
                '// +build !race\npackage pkg\n\nimport "testing"\n\nfunc TestLegacyTag(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "remove blank line after legacy +build")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].file_tests["pkg/legacy_test.go"], ["TestLegacyTag"])
            self.assertEqual(plans[0].tests, ["TestLegacyTag"])

    def test_testing_t_type_aliases_same_and_cross_file_recognized(self) -> None:
        # Go's cmd/go/internal/load/test.go rejects `*MyT` (only `*T` or `*pkg.T` is valid).
        same_file_alias = '''package sample

import "testing"

type MyT = testing.T

func TestSameFileAlias(t *MyT) {
\tt.Log("ok")
}
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(same_file_alias)],
            [],
        )

        # Cross-file alias `type T = testing.T` (and dot-import `*T`) IS runnable.
        cross_file_alias = '''package sample

func TestCrossFileAlias(t *T) {
\tt.Log("ok")
}

func TestMain(m *M) {
\t_ = m.Run()
}
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(cross_file_alias)],
            ["TestCrossFileAlias"],
        )

    def test_rename_r100_with_reordered_statements_runs_changed_test(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/reorder_old_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestReordered(t *testing.T) {\n\ta := 1\n\tb := 2\n\t_, _ = a, b\n}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/r100-reorder")
            _git(tmp, "mv", "pkg/reorder_old_test.go", "pkg/reorder_new_test.go")
            # Reorder two identical lines so Git's similarity index can still score R100
            # while the blob OID differs.
            _write(
                tmp,
                "pkg/reorder_new_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestReordered(t *testing.T) {\n\tb := 2\n\ta := 1\n\t_, _ = a, b\n}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "rename and reorder statements")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].file_tests["pkg/reorder_new_test.go"], ["TestReordered"])
            self.assertEqual(plans[0].tests, ["TestReordered"])

    def test_nul_byte_added_and_modified_test_files_retained_in_plan(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/existing_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestExisting(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/nul")
            with open(os.path.join(tmp, "pkg/existing_test.go"), "wb") as fh:
                fh.write(
                    b'package pkg\n\nimport "testing"\n\nfunc TestExisting(t *testing.T) {\n\t// \x00\n}\n'
                )
            with open(os.path.join(tmp, "pkg/added_nul_test.go"), "wb") as fh:
                fh.write(
                    b'package pkg\n\nimport "testing"\n\n// \x00\nfunc TestAddedNul(t *testing.T) {}\n'
                )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "introduce nul bytes")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertIn("pkg/existing_test.go", plans[0].touched_files)
            self.assertIn("pkg/added_nul_test.go", plans[0].touched_files)
            self.assertEqual(plans[0].tests, ["TestAddedNul", "TestExisting"])

    def test_typechange_symlink_to_regular_test_file_runs_all_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(tmp, "pkg/target.txt", "placeholder\n")
            os.symlink("target.txt", os.path.join(tmp, "pkg/link_test.go"))
            _write(
                tmp,
                "pkg/reg_to_link_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestOld(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init with symlink")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/typechange")
            os.unlink(os.path.join(tmp, "pkg/link_test.go"))
            _write(
                tmp,
                "pkg/link_test.go",
                'package pkg\n\nimport "testing"\n\nfunc TestFromTypechange(t *testing.T) {}\n',
            )
            os.unlink(os.path.join(tmp, "pkg/reg_to_link_test.go"))
            os.symlink("target.txt", os.path.join(tmp, "pkg/reg_to_link_test.go"))
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "replace symlink with regular test file")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].touched_files, ["pkg/link_test.go"])
            self.assertEqual(plans[0].tests, ["TestFromTypechange"])

    def test_standalone_cr_preserves_git_lf_line_numbers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            os.makedirs(os.path.join(tmp, "pkg"), exist_ok=True)
            with open(os.path.join(tmp, "pkg/cr_test.go"), "wb") as fh:
                fh.write(
                    b'package pkg\n\nimport "testing"\n\n/* banner\rcontinued */\nfunc TestOneLine(t *testing.T) { t.Log("v1") }\n'
                )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init with standalone cr")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/cr-edit")
            with open(os.path.join(tmp, "pkg/cr_test.go"), "wb") as fh:
                fh.write(
                    b'package pkg\n\nimport "testing"\n\n/* banner\rcontinued */\nfunc TestOneLine(t *testing.T) { t.Log("v2") }\n'
                )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "edit one-line test after standalone CR")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].tests, ["TestOneLine"])

    def test_block_comment_above_legacy_plus_build_triggers_all_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/legacy_test.go",
                '// +build !race\n\npackage pkg\n\nimport "testing"\n\nfunc TestLegacy(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init legacy !race")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/block-comment-legacy")
            _write(
                tmp,
                "pkg/legacy_test.go",
                '/* license */\n// +build !race\n\npackage pkg\n\nimport "testing"\n\nfunc TestLegacy(t *testing.T) {}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "insert block comment above legacy +build")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].tests, ["TestLegacy"])

    def test_unicode_lowercase_empty_result_list_and_invalid_import_not_skipped(self) -> None:
        # Unicode category Ll (`unicode.IsLower`) after `Test` is NOT a runnable test
        # in Go (e.g. `Testé`), whereas non-Ll letters like `Testª` (U+00AA, Lo) ARE
        # runnable even though Python `str.islower()` returns True.
        # An empty result list `()` before `{` IS a runnable test in Go.
        src = '''package sample

import "testing"

func Testé(t *testing.T) {}
func Testª(t *testing.T) {}
func TestEmptyResults(t *testing.T) () { t.Fatal("must run and fail") }
'''
        self.assertEqual(
            [s.name for s in run_touched_go_tests.parse_go_test_functions(src)],
            ["Testª", "TestEmptyResults"],
        )
        # Verify empty-result-list test is actually executed (not compile-only) and
        # runs to its t.Fatal failure (keep Testé out of the executed Go package so
        # `go vet` does not fail the build before TestEmptyResults runs).
        exec_src = '''package sample

import "testing"

func TestEmptyResults(t *testing.T) () { t.Fatal("must run and fail") }
'''
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(tmp, "pkg/empty_res_test.go", exec_src)
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/empty-res")
            _write(
                tmp,
                "pkg/empty_res_test.go",
                exec_src.replace("must run and fail", "must run and fail v2"),
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "edit empty-result-list test")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].tests, ["TestEmptyResults"])
            if shutil.which("go") is not None:
                script_path = os.path.join(
                    os.path.dirname(os.path.abspath(run_touched_go_tests.__file__)),
                    "run_touched_go_tests.py",
                )
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        script_path,
                        "--repo-root",
                        tmp,
                        "--base",
                        base_sha,
                        "--head",
                        pr_head,
                        "--timeout",
                        "30s",
                    ],
                    text=True,
                    capture_output=True,
                    check=False,
                )
                combined = proc.stdout + "\n" + proc.stderr
                self.assertNotEqual(proc.returncode, 0, combined)
                self.assertIn("=== RUN   TestEmptyResults", combined)
                self.assertIn("must run and fail v2", combined)

        # Invalid import path containing "no go files" must NOT be treated as a
        # build-constraint exclusion.
        self.assertFalse(
            run_touched_go_tests._is_go_list_no_files_error('invalid import path: "no go files"')
        )
        self.assertTrue(
            run_touched_go_tests._is_go_list_no_files_error("no Go files in /tmp/pkg")
        )
        self.assertTrue(
            run_touched_go_tests._is_go_list_no_files_error(
                "build constraints exclude all Go files in /tmp/pkg"
            )
        )

    def test_changed_testmain_hook_executes_under_race_even_with_no_named_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(
                tmp,
                "pkg/main_test.go",
                'package pkg\n\nimport (\n\t"os"\n\t"testing"\n)\n\nfunc TestMain(m *testing.M) {\n\tos.Exit(m.Run())\n}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "init TestMain")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _git(tmp, "checkout", "-b", "feat/testmain-fail")
            _write(
                tmp,
                "pkg/main_test.go",
                'package pkg\n\nimport (\n\t"fmt"\n\t"os"\n\t"testing"\n)\n\nfunc TestMain(m *testing.M) {\n\t_ = m.Run()\n\tfmt.Fprintln(os.Stderr, "testmain runtime failure sentinel")\n\tos.Exit(1)\n}\n',
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "modify TestMain to fail at runtime")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            _, _, plans = run_touched_go_tests.build_execution_plan(tmp, base_sha, pr_head)
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].tests, [])
            self.assertEqual(plans[0].test_main_files, ["pkg/main_test.go"])
            self.assertEqual(plans[0].to_dict()["mode"], "run_testmain")
            self.assertEqual(plans[0].to_dict()["run_regex"], "^$")
            if shutil.which("go") is not None:
                script_path = os.path.join(
                    os.path.dirname(os.path.abspath(run_touched_go_tests.__file__)),
                    "run_touched_go_tests.py",
                )
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        script_path,
                        "--repo-root",
                        tmp,
                        "--base",
                        base_sha,
                        "--head",
                        pr_head,
                        "--timeout",
                        "30s",
                        "--short",
                    ],
                    text=True,
                    capture_output=True,
                    check=False,
                )
                combined = proc.stdout + "\n" + proc.stderr
                self.assertNotEqual(proc.returncode, 0, combined)
                self.assertIn("testmain runtime failure sentinel", combined)

    def test_go_build_after_block_comment_terminator_on_same_line_ignored(self) -> None:
        # Go ignores //go:build when preceded by /* ... */ on the same physical line
        # (both single-line and multiline block-comment terminators).
        single_line = '/* note */ //go:build !race\npackage pkg\n'
        multi_line = '/* note\n*/ //go:build !race\npackage pkg\n'
        standalone = '/* note */\n//go:build !race\npackage pkg\n'
        self.assertEqual(run_touched_go_tests._extract_build_constraint_lines(single_line), ())
        self.assertEqual(run_touched_go_tests._extract_build_constraint_lines(multi_line), ())
        self.assertEqual(
            run_touched_go_tests._extract_build_constraint_lines(standalone),
            ("go:build", "//go:build !race"),
        )

    def test_parse_skipped_tests_and_short_skip_reporting(self) -> None:
        sample = "\n".join([
            "=== RUN   TestPass",
            "--- PASS: TestPass (0.01s)",
            "=== RUN   TestStandaloneServerGoRunHelp",
            "    server_test.go:12: skipping under -short",
            "--- SKIP: TestStandaloneServerGoRunHelp (0.00s)",
            "=== RUN   TestParent/SubSkip",
            "--- SKIP: TestParent/SubSkip (0.00s)",
            "--- SKIP: TestStandaloneServerGoRunHelp (0.00s)",
            "PASS",
        ])
        self.assertEqual(
            run_touched_go_tests.parse_skipped_tests(sample),
            ["TestStandaloneServerGoRunHelp", "TestParent/SubSkip"],
        )

        with tempfile.TemporaryDirectory() as tmp:
            _init_repo(tmp)
            _write(tmp, "go.mod", "module example.com/root\n\ngo 1.26.0\n")
            _write(tmp, "pkg/skip_test.go", "package pkg\n\nimport \"testing\"\n\nfunc TestKeep(t *testing.T) {}\n")
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "base")
            base_sha = _git(tmp, "rev-parse", "HEAD")

            _write(
                tmp,
                "pkg/skip_test.go",
                (
                    "package pkg\n\nimport \"testing\"\n\n"
                    "func TestKeep(t *testing.T) {}\n\n"
                    "func TestSkippedUnderShort(t *testing.T) {\n"
                    "\tif testing.Short() {\n"
                    "\t\tt.Skip(\"slow test\")\n"
                    "\t}\n"
                    "}\n"
                ),
            )
            _git(tmp, "add", "-A")
            _git(tmp, "commit", "-m", "add short-skipped test")
            pr_head = _git(tmp, "rev-parse", "HEAD")

            if shutil.which("go") is not None:
                script_path = os.path.join(
                    os.path.dirname(os.path.abspath(run_touched_go_tests.__file__)),
                    "run_touched_go_tests.py",
                )
                summary_path = os.path.join(tmp, "summary.md")
                env = os.environ.copy()
                env["GITHUB_ACTIONS"] = "true"
                env["GITHUB_STEP_SUMMARY"] = summary_path
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        script_path,
                        "--repo-root",
                        tmp,
                        "--base",
                        base_sha,
                        "--head",
                        pr_head,
                        "--timeout",
                        "30s",
                        "--short",
                    ],
                    env=env,
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(proc.returncode, 0, proc.stdout + "\n" + proc.stderr)
                self.assertIn("[warn-short-skip]", proc.stdout)
                self.assertIn("TestSkippedUnderShort", proc.stdout)
                self.assertIn("::warning title=Touched Go test skipped under -short::", proc.stdout)
                with open(summary_path, "r", encoding="utf-8") as fh:
                    summary = fh.read()
                self.assertIn("TestSkippedUnderShort", summary)
                self.assertIn("go test -race -count=1 ./pkg -run '^(TestSkippedUnderShort)$'", summary)

    def test_nested_module_short_skip_rerun_command_changes_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            summary_path = os.path.join(tmp, "summary.md")
            old_summary = os.environ.get("GITHUB_STEP_SUMMARY")
            os.environ["GITHUB_STEP_SUMMARY"] = summary_path
            try:
                run_touched_go_tests._report_short_skips(
                    "sub/mod with space",
                    ".",
                    ["TestNestedSkip"],
                    "^(TestNestedSkip)$",
                )
            finally:
                if old_summary is None:
                    os.environ.pop("GITHUB_STEP_SUMMARY", None)
                else:
                    os.environ["GITHUB_STEP_SUMMARY"] = old_summary
            with open(summary_path, "r", encoding="utf-8") as fh:
                summary = fh.read()
            self.assertIn(
                "(cd 'sub/mod with space' && go test -race -count=1 . -run '^(TestNestedSkip)$')",
                summary,
            )


if __name__ == "__main__":
    unittest.main()
