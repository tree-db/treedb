from __future__ import annotations

import math
import os
import tempfile
import unittest

import gocache_prune


def _write_file(path: str, content: bytes, mtime: float | None = None) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(content)
    if mtime is not None:
        os.utime(path, (mtime, mtime))


class GoCachePruneTest(unittest.TestCase):
    def test_missing_dir_is_noop(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = os.path.join(tmp, "does-not-exist")
            self.assertEqual(gocache_prune.mark_cache(missing), 0)
            self.assertEqual(gocache_prune.prune_cache(missing), (0, 0, 0, 0, 0, 0))

    def test_mark_sets_absolute_target_and_preserves_top_level_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            now = 1_800_000_000.0
            readme = os.path.join(tmp, "README")
            trim_txt = os.path.join(tmp, "trim.txt")
            _write_file(readme, b"readme", mtime=now - 10)
            _write_file(trim_txt, b"12345", mtime=now - 10)

            # Future-skewed, recent, and 10-day-old entries should all normalize to now - 240m.
            a_future = os.path.join(tmp, "0a", "0a" + "1" * 62 + "-a")
            d_ancient = os.path.join(tmp, "0b", "0b" + "2" * 62 + "-d")
            d_exec_dir = os.path.join(tmp, "0c", "0c" + "3" * 62 + "-d")
            _write_file(a_future, b"v1 a b 1 1\n", mtime=now + 3600)
            _write_file(d_ancient, b"data", mtime=now - 10 * 86400)
            _write_file(os.path.join(d_exec_dir, "tool"), b"bin", mtime=now)
            os.utime(d_exec_dir, (now, now))

            marked = gocache_prune.mark_cache(tmp, backdate_minutes=240.0, now=now)
            self.assertEqual(marked, 3)

            expected = now - 240.0 * 60.0
            for path in (a_future, d_ancient, d_exec_dir):
                self.assertAlmostEqual(os.stat(path).st_mtime, expected, delta=1.0)

            # Top-level metadata files must be untouched.
            self.assertAlmostEqual(os.stat(readme).st_mtime, now - 10, delta=1.0)
            self.assertAlmostEqual(os.stat(trim_txt).st_mtime, now - 10, delta=1.0)

    def test_prune_keeps_fresh_and_referenced_hash_dedup_outputs_and_exec_dirs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            now = 1_800_000_000.0
            stale = now - 240.0 * 60.0
            fresh = now - 5.0 * 60.0

            out_referenced_file = "ab" + "1" * 62
            out_referenced_exec = "cd" + "2" * 62
            out_stale_orphan_file = "ef" + "3" * 62
            out_stale_orphan_exec = "12" + "4" * 62
            out_fresh_unreferenced = "34" + "5" * 62

            act_fresh_1 = "aa" + "a" * 62
            act_fresh_2 = "bb" + "b" * 62
            act_stale = "cc" + "c" * 62

            # Fresh action pointing to a STALE-mtime output file (simulating DiskCache.copyFile hash dedup).
            p_act_fresh_1 = os.path.join(tmp, "aa", f"{act_fresh_1}-a")
            _write_file(
                p_act_fresh_1,
                f"v1 {act_fresh_1} {out_referenced_file}                   10                    1\n".encode(),
                mtime=fresh,
            )
            p_out_ref_file = os.path.join(tmp, "ab", f"{out_referenced_file}-d")
            _write_file(p_out_ref_file, b"0123456789", mtime=stale)

            # Fresh action pointing to a STALE-mtime executable -d directory.
            p_act_fresh_2 = os.path.join(tmp, "bb", f"{act_fresh_2}-a")
            _write_file(
                p_act_fresh_2,
                f"v1 {act_fresh_2} {out_referenced_exec}                    6                    1\n".encode(),
                mtime=fresh,
            )
            p_out_ref_exec = os.path.join(tmp, "cd", f"{out_referenced_exec}-d")
            _write_file(os.path.join(p_out_ref_exec, "mybin"), b"binary", mtime=stale)
            os.utime(p_out_ref_exec, (stale, stale))

            # Stale action + stale orphan file + stale orphan executable dir (all must be removed).
            p_act_stale = os.path.join(tmp, "cc", f"{act_stale}-a")
            _write_file(
                p_act_stale,
                f"v1 {act_stale} {out_stale_orphan_file}                    4                    1\n".encode(),
                mtime=stale,
            )
            p_out_orphan_file = os.path.join(tmp, "ef", f"{out_stale_orphan_file}-d")
            _write_file(p_out_orphan_file, b"dead", mtime=stale)
            p_out_orphan_exec = os.path.join(tmp, "12", f"{out_stale_orphan_exec}-d")
            _write_file(os.path.join(p_out_orphan_exec, "oldbin"), b"oldbin", mtime=stale)
            os.utime(p_out_orphan_exec, (stale, stale))

            # Fresh -d file without action entry (must be kept by mtime).
            p_out_fresh = os.path.join(tmp, "34", f"{out_fresh_unreferenced}-d")
            _write_file(p_out_fresh, b"fresh!", mtime=fresh)

            # Top-level metadata file (must remain untouched).
            readme = os.path.join(tmp, "README")
            _write_file(readme, b"cache readme", mtime=stale)

            kept_a, removed_a, kept_d, removed_d, kept_b, removed_b = gocache_prune.prune_cache(
                tmp, keep_minutes=120.0, now=now
            )
            self.assertEqual((kept_a, removed_a, kept_d, removed_d), (2, 1, 3, 2))
            self.assertGreater(kept_b, 0)
            self.assertGreater(removed_b, 0)

            for kept_path in (
                p_act_fresh_1,
                p_act_fresh_2,
                p_out_ref_file,
                p_out_ref_exec,
                os.path.join(p_out_ref_exec, "mybin"),
                p_out_fresh,
                readme,
            ):
                self.assertTrue(os.path.exists(kept_path), f"expected kept: {kept_path}")

            for removed_path in (p_act_stale, p_out_orphan_file, p_out_orphan_exec):
                self.assertFalse(os.path.exists(removed_path), f"expected removed: {removed_path}")

    def test_cli_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            act_id = "01" + "0" * 62
            out_id = "02" + "0" * 62
            p_a = os.path.join(tmp, "01", f"{act_id}-a")
            p_d = os.path.join(tmp, "02", f"{out_id}-d")
            _write_file(p_a, f"v1 {act_id} {out_id} 3 1\n".encode())
            _write_file(p_d, b"abc")

            self.assertEqual(gocache_prune.main(["mark", tmp]), 0)
            # Without a subsequent build refreshing mtimes, prune removes both entries.
            self.assertEqual(gocache_prune.main(["prune", tmp]), 0)
            self.assertFalse(os.path.exists(p_a))
            self.assertFalse(os.path.exists(p_d))

    def test_rejects_non_finite_and_non_positive_minutes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            for bad in (0.0, -5.0, math.nan, math.inf, -math.inf):
                with self.assertRaises(ValueError):
                    gocache_prune.mark_cache(tmp, backdate_minutes=bad)
                with self.assertRaises(ValueError):
                    gocache_prune.prune_cache(tmp, keep_minutes=bad)

    def test_skips_symlinks_and_handles_malformed_action_entry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            now = 1_800_000_000.0
            stale = now - 240.0 * 60.0
            fresh = now - 5.0 * 60.0

            target = os.path.join(tmp, "outside.txt")
            _write_file(target, b"keep-me", mtime=stale)

            link_a = os.path.join(tmp, "0a", "0a" + "a" * 62 + "-a")
            link_d = os.path.join(tmp, "0b", "0b" + "b" * 62 + "-d")
            os.makedirs(os.path.dirname(link_a), exist_ok=True)
            os.makedirs(os.path.dirname(link_d), exist_ok=True)
            os.symlink(target, link_a)
            os.symlink(target, link_d)

            bad_a = os.path.join(tmp, "0c", "0c" + "c" * 62 + "-a")
            _write_file(bad_a, b"\xff\xfe malformed\n", mtime=fresh)

            self.assertEqual(gocache_prune.mark_cache(tmp, backdate_minutes=240.0, now=now), 1)
            # Symlink target must keep its untouched mtime, and malformed fresh -a must not crash prune.
            os.utime(bad_a, (fresh, fresh))
            kept_a, removed_a, kept_d, removed_d, _, _ = gocache_prune.prune_cache(
                tmp, keep_minutes=120.0, now=now
            )
            self.assertEqual((kept_a, removed_a, kept_d, removed_d), (1, 0, 0, 0))
            self.assertTrue(os.path.islink(link_a))
            self.assertTrue(os.path.islink(link_d))
            self.assertTrue(os.path.exists(target))


if __name__ == "__main__":
    unittest.main()
