from __future__ import annotations

import json
import os
import subprocess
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
                return subprocess.CompletedProcess(cmd, 0, stdout="1:0\n", stderr="")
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


if __name__ == "__main__":
    unittest.main()
