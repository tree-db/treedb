"""Check pinned main history without substituting the tip for a release SHA."""
import contract as c


def check(read, sha, *, controls=False):
    live = read("commits/main")["sha"]
    c.require(c.matches(sha, c.SHA) and c.matches(live, c.SHA), "invalid main SHA")
    if live == sha:
        return
    comparison = read(f"compare/{sha}...{live}?per_page=1")
    c.require(comparison["status"] == "ahead" and comparison["merge_base_commit"]["sha"] == sha,
              "candidate left main history")
    if controls:
        def github_tree(commit):
            root = read("git/trees/" + commit)
            c.require(root["truncated"] is False, "incomplete root tree")
            trees = [e["sha"] for e in root["tree"] if e["path"] == ".github" and e["type"] == "tree"]
            c.require(len(trees) == 1 and c.matches(trees[0], c.SHA), "missing release controls")
            return trees[0]
        c.require(github_tree(sha) == github_tree(live), "release controls changed")
