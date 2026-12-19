# Engine publisher

Follow the [operator runbook](../../../docs/release-runbook.md) on main.
Prepare captures workflow IDs. Verify checks all current attempts and
downloads the compatibility decision. Publish repeats verification before
using the writer. Resume and finish require the original immutable tag.
Neither operation selects a replacement commit or overwrites an asset.

From the root run `python3 -B -m unittest discover -s .github/release/n`
and `python3 -B .github/release/a/check_policy.py`. Exercise repository
controls only on disposable tags in a private test repository.
