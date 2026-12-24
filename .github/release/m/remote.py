"""Read pinned GitHub and Go proxy evidence and request downstream workflows."""
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import types
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
import zipfile

from reconcile import Blocked, Pending, check, stable

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "a"))
import contract

ENGINE = contract.REPOS["engine"]
MODULES = {k: "treedb.dev" if k == "engine" else "github.com/" + repo for k, repo in contract.REPOS.items()}
LEGACY_CLUSTER_REPOS = {"v0.1.0": "tree-db/treedb-cluster"}
LEGACY_CONTRACT_DIGESTS = {"afbddbab883ac5c7a258291c63108cb00e93b21ec8a6bfc8955acdb671491147"}
SYNC = ".github/workflows/sync-treedb.yml"
MANIFEST = "release-manifest.json"
PROOF = "release-proof.json"
PUBLICATION = "publication.json"
REPAIR = r"publication-([1-9][0-9]*)-([1-9][0-9]*)\.json"


class SameOriginRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        check(newurl.startswith("https://" + req.host + "/"), "metadata API attempted a cross-origin redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def request(url, *, token=None, accept="application/vnd.github+json", body=None, optional=False, method=None):
    headers = {"Accept": accept, "User-Agent": "TreeDB-release-reconciler"}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
        headers["X-GitHub-Api-Version"] = "2026-03-10"
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    try:
        with build_opener(SameOriginRedirect()).open(
            Request(url, data=data, headers=headers, method=method), timeout=40,
        ) as response:
            raw = response.read(contract.MAX_JSON_BYTES + 1)
            check(len(raw) <= contract.MAX_JSON_BYTES, "metadata response exceeds bound")
            return raw
    except HTTPError as error:
        if error.code == 404 and optional:
            return None
        if error.code in (408, 429) or error.code >= 500 or error.headers.get("Retry-After"):
            raise Pending(f"metadata service temporarily returned HTTP {error.code}") from error
        raise Blocked(f"metadata service returned HTTP {error.code}") from error
    except (TimeoutError, URLError) as error:
        raise Pending("metadata service connection interrupted") from error


def api(path, *, body=None, optional=False, state=False, raw=False, method=None):
    if state:
        token = os.environ["RELEASE_STATE_TOKEN"]
    elif body is None and method in (None, "GET"):
        token = os.environ["GH_TOKEN"]
    else:
        allowed = {f"/repos/{contract.REPOS[name]}/actions/workflows/sync-treedb.yml/dispatches"
                   for name in ("bench", "cluster", "mcp")}
        check(path in allowed and body is not None and method in (None, "POST"),
              "unexpected downstream write")
        token = os.environ["DISPATCH_TOKEN"]
    accept = "application/vnd.github.raw+json" if raw else "application/vnd.github+json"
    payload = request("https://api.github.com" + path, token=token, accept=accept,
                      body=body, optional=optional, method=method)
    return payload if raw or payload is None else contract.parse_json(payload) if payload else None


def pages(path, *, state=False):
    separator = "&" if "?" in path else "?"
    for page in range(1, 11):
        batch = api(f"{path}{separator}per_page=100&page={page}", state=state)
        check(isinstance(batch, list), "invalid paginated GitHub response")
        yield from batch
        if len(batch) < 100:
            return
    raise Blocked("GitHub metadata scan reached its 1,000-record bound")


def release_path(repo, tag):
    check(stable(tag), "invalid stable release tag")
    return f"/repos/{repo}/releases/tags/{tag}"


def released(item):
    return (item is not None and item.get("draft") is False and item.get("prerelease") is False
            and stable(item.get("tag_name")))


def assets(item):
    result = {}
    for asset in item["assets"]:
        name = asset["name"]
        check(contract.matches(name, contract.TOKEN) and name not in result, "invalid release asset name")
        check(asset.get("state") == "uploaded", "release asset is not uploaded")
        check(contract.positive(asset.get("id")) and contract.positive(asset.get("size"))
              and contract.matches(asset.get("digest"), "sha256:" + contract.DIGEST),
              "missing release asset ID, size or digest")
        result[name] = asset
    return result


def asset_json(repo, files, name):
    item = files[name]
    check(item["size"] <= contract.MAX_JSON_BYTES, "release asset exceeds JSON size bound")
    try:
        data = subprocess.run(
            ["gh", "api", "--hostname", "github.com", "-H", "Accept: application/octet-stream",
             f"/repos/{repo}/releases/assets/{item['id']}"],
            check=True, capture_output=True, timeout=90,
        ).stdout
    except (OSError, subprocess.SubprocessError) as error:
        raise Pending("could not read release asset " + name) from error
    check(len(data) == item["size"] and item["digest"] == "sha256:" + contract.digest(data),
          name + " size or digest mismatch")
    return contract.parse_json(data)


def tag_sha(repo, tag):
    release_path(repo, tag)
    ref = f"refs/tags/{tag}"
    row = api(f"/repos/{repo}/git/ref/tags/{tag}", optional=True)
    if row is None:
        raise Pending("public tag is not visible")
    check(row.get("ref") == ref, "GitHub returned a different tag ref")
    obj = row["object"]
    for _ in range(5):
        sha = obj["sha"]
        check(contract.matches(sha, contract.SHA), "invalid tag object SHA")
        if obj["type"] == "commit":
            comparison = api(f"/repos/{repo}/compare/{sha}...main")
            check(comparison["merge_base_commit"]["sha"] == sha, "tag is not on reviewed main history")
            return sha
        check(obj["type"] == "tag", "tag must resolve to a commit")
        parent = api(f"/repos/{repo}/git/tags/{sha}")
        check(parent["sha"] == sha, "annotated tag object differs")
        obj = parent["object"]
    raise Blocked("tag nesting exceeds bound")


def proxy(name, tag, sha):
    repo = LEGACY_CLUSTER_REPOS.get(tag, contract.REPOS[name]) if name == "cluster" else contract.REPOS[name]
    module = "treedb.dev" if name == "engine" else "github.com/" + repo
    data = request(f"https://proxy.golang.org/{module}/@v/{tag}.info", optional=True)
    if data is None:
        raise Pending(f"{name} {tag} is not visible on the Go module proxy")
    info = contract.parse_json(data)
    origin = info.get("Origin") or {}
    check(info["Version"] == tag and origin.get("Hash") == sha and origin.get("VCS") == "git"
          and origin.get("URL") == "https://github.com/" + repo
          and origin.get("Ref", "refs/tags/" + tag) == "refs/tags/" + tag,
          f"{name} Go proxy version or origin does not match the public tag")


class EvidenceGitHub(contract.GitHub):
    def __init__(self):
        super().__init__()
        self.outputs = {}

    def download(self, path, size):
        data = super().download(path, size)
        artifact_id = int(path.split("/")[-2])
        with zipfile.ZipFile(io.BytesIO(data)) as bundle:
            self.outputs[artifact_id] = {
                name: contract.digest(bundle.read(name))
                for name in (MANIFEST, "SHA256SUMS")
                if name in bundle.namelist() and bundle.getinfo(name).file_size <= contract.MAX_JSON_BYTES
            }
        return data


class LegacyRepoGitHub:
    def __init__(self, inner, canonical, historical):
        self.inner = inner
        self.canonical = canonical
        self.historical = historical
        self.outputs = inner.outputs

    def _rewrite_path(self, path):
        prefix = f"/repos/{self.historical}/"
        if path.startswith(prefix):
            return f"/repos/{self.canonical}/" + path[len(prefix):]
        return path

    def json(self, path):
        rewritten = self._rewrite_path(path)
        data = self.inner.json(rewritten)
        if rewritten != path and isinstance(data, dict):
            rep = data.get("repository")
            head_rep = data.get("head_repository")
            if isinstance(rep, dict) and isinstance(head_rep, dict):
                check(rep.get("full_name") == self.canonical and head_rep.get("full_name") == self.canonical,
                      "GitHub run repository or head repository differs from canonical repo")
                data = dict(data,
                            repository=dict(rep, full_name=self.historical),
                            head_repository=dict(head_rep, full_name=self.historical))
        return data

    def download(self, path, size):
        return self.inner.download(self._rewrite_path(path), size)


def verifier_github(github, verifier):
    if verifier is not contract and verifier.REPOS.get("cluster") != contract.REPOS["cluster"]:
        return LegacyRepoGitHub(github, contract.REPOS["cluster"], verifier.REPOS["cluster"])
    return github


def verified(result):
    if not result["passed"]:
        raise Blocked(f"{result['phase']} receipts failed: {result['errors']}")
    return result["evidence"]


def version(tag):
    return tuple(map(int, tag[1:].split(".")))


def load_contract(code):
    normalized = code.replace(b"\r\n", b"\n")
    current = Path(contract.__file__).read_bytes().replace(b"\r\n", b"\n")
    if normalized == current:
        return contract
    check(contract.digest(normalized) in LEGACY_CONTRACT_DIGESTS,
          "review the release contract from the tagged engine before processing it")
    module = types.ModuleType("legacy_contract")
    exec(compile(normalized, "contract.py", "exec"), module.__dict__)
    return module


def run_identity(run, name, path, run_id, expected_repos=None):
    allowed = expected_repos or {contract.REPOS[name]}
    check(contract.positive(run_id) and run["id"] == run_id and contract.positive(run["run_attempt"])
          and run["repository"]["full_name"] == run["head_repository"]["full_name"]
          and run["repository"]["full_name"] in allowed
          and run["head_branch"] == "main" and contract.matches(run["head_sha"], contract.SHA)
          and run["path"] in (path, f"{path}@refs/heads/main"), "wrong downstream run identity")


def publication_order(filename):
    if filename == PUBLICATION:
        return 0, 0
    return tuple(map(int, filename.removesuffix(".json").split("-")[1:]))


def stamp(item, tag):
    return {"tag": tag, "release_id": item["id"]}


class GitHubRemote:
    def __init__(self):
        self.github = EvidenceGitHub()
        self.engine_inputs = {}

    def engine(self, tag, previous):
        item = api(release_path(ENGINE, tag), optional=True)
        if not released(item):
            raise Pending("stable engine release is not visible")
        check(item["tag_name"] == tag, "GitHub returned the wrong engine release")
        files = assets(item)
        if PROOF not in files:
            raise Pending("engine release proof is not visible")
        sha = tag_sha(ENGINE, tag)
        proxy("engine", tag, sha)
        bundle = asset_json(ENGINE, files, PROOF)
        contract.fields(bundle, {"request", "runs"}, "engine proof")
        pinned = f"/repos/{ENGINE}/contents/.github"
        code = api(f"{pinned}/release/a/contract.py?ref={sha}", raw=True)
        verifier = load_contract(code)
        policy_bytes = api(f"{pinned}/release-policy.json?ref={sha}", raw=True).replace(b"\r\n", b"\n")
        policy = verifier.parse_json(policy_bytes)
        check(type(policy["schema_version"]) is int and policy["schema_version"] == verifier.VERSION,
              "unsupported tagged release policy")
        original, runs = bundle["request"], bundle["runs"]
        verifier.check_request(original, verifier.digest(policy_bytes))
        check(original["engine_sha"] == sha and original["module_versions"]["engine"] == tag,
              "engine release proof does not identify the public tag")
        check(set(runs) == set(policy["phases"]["pre-tag"] + policy["phases"]["post-tag"]),
              "engine release proof contains missing or extra run pins")
        self.engine_inputs[tag] = policy, original, runs["consumer-cold"], verifier
        identity = dict(stamp(item, tag), sha=sha, request=original, runs=runs,
                        proof_digest=files[PROOF]["digest"], link=f"https://github.com/{ENGINE}/releases/tag/{tag}")
        if previous:
            check(identity == {k: v for k, v in previous.items() if k != "evidence"},
                  "previously verified engine release identity changed")
            return previous
        evidence = {}
        gh_client = verifier_github(self.github, verifier)
        for phase in ("pre-tag", "post-tag"):
            evidence.update(verified(verifier.verify(policy, phase, original, runs, gh_client)))
        return dict(identity, evidence=evidence)

    def candidates(self, name, tag, previous):
        repo = contract.REPOS[name]
        if previous:
            item = api(release_path(repo, previous["tag"]), optional=True)
            return [(item, True)] if released(item) else []
        if name == "bench":
            item = api(release_path(repo, tag), optional=True)
            return [(item, True)] if released(item) else []
        result = []
        for item in pages(f"/repos/{repo}/releases"):
            if not released(item):
                continue
            body = f"Qualified against TreeDB {tag}."
            hint = body in (item["body"] or "").splitlines()
            if hint or any(asset["name"] == MANIFEST for asset in item["assets"]):
                result.append((item, hint))
        return result

    def publication(self, name, engine, previous, cluster):
        try:
            return self.read_publication(name, engine, previous, cluster)
        except (KeyError, TypeError, AttributeError, ValueError) as error:
            if isinstance(error, (Pending, Blocked)):
                raise
            raise Blocked(f"invalid {name} publication metadata: {error}") from error

    def read_publication(self, name, engine, previous, cluster):
        tag = engine["tag"]
        repo = contract.REPOS[name]
        engine_input = self.engine_inputs[tag]
        if len(engine_input) == 4:
            policy, original, cold, verifier = engine_input
        else:
            policy, original, cold = engine_input
            verifier = contract
        matching = []
        for item, hint in self.candidates(name, tag, previous):
            files = assets(item)
            if MANIFEST not in files:
                # A writer that stopped after tag creation may leave a release
                # shell. Keep waiting and allow the same publisher to resume.
                continue
            manifest = asset_json(repo, files, MANIFEST)
            if manifest.get("request", {}).get("module_versions", {}).get("engine") != tag:
                check(not hint, f"{name} publication declares a different engine version")
                continue
            matching.append((item, files, manifest))
        check(len(matching) <= 1, f"ambiguous {name} releases for the same engine")
        if not matching:
            return None
        item, files, manifest = matching[0]
        records = [key for key in files if key == PUBLICATION or contract.matches(key, REPAIR)]
        if not records:
            return None
        if previous:
            publication_file = previous["publication_file"]
            check(publication_file in records, "previously verified publication proof disappeared")
        else:
            publication_file = max(records, key=publication_order)
        receipt = asset_json(repo, files, publication_file)
        contract.fields(receipt, {"schema_version", "manifest_sha256", "assets", "runs", "publisher", "attempt"},
                        "publication record")
        check(type(receipt["schema_version"]) is int and receipt["schema_version"] == contract.VERSION,
              "unsupported publication schema")
        conversion = {key: value["digest"].removeprefix("sha256:") for key, value in files.items()
                      if key not in records}
        check(conversion == receipt["assets"] and conversion[MANIFEST] == receipt["manifest_sha256"],
              "publication assets differ from the public release")
        downstream_tag = item["tag_name"]
        sha = tag_sha(repo, downstream_tag)
        check(name != "bench" or downstream_tag == tag, "bench tag differs from the engine")
        request_data = manifest["request"]
        contract.check_request(request_data, original["policy_sha256"])
        manifest_repos = {repo, verifier.REPOS[name]}
        if name == "cluster" and downstream_tag in LEGACY_CLUSTER_REPOS:
            manifest_repos.add(LEGACY_CLUSTER_REPOS[downstream_tag])
        check(manifest.get("repository") in manifest_repos
              and manifest == {"schema_version": contract.VERSION, "request": request_data,
                               "repository": manifest["repository"], "commit": sha, "tag": downstream_tag}
              and type(manifest["schema_version"]) is int
              and request_data["consumer_shas"][name] == sha
              and request_data["module_versions"][name] == downstream_tag
              and all(request_data[field] == original[field]
                      for field in ("engine_sha", "release_id", "policy_sha256")),
              "published manifest and tag identity disagree")
        proxy(name, downstream_tag, sha)

        publisher = {"run_id": receipt["publisher"], "run_attempt": receipt["attempt"]}
        check(all(contract.positive(value) for value in publisher.values()), "invalid publisher run or attempt")
        slot = name + "-release"
        pins = dict(receipt["runs"])
        if name != "mcp":
            check(pins.setdefault(slot, publisher) == publisher, "publication run pin disagrees with publisher")
        if publication_file != PUBLICATION:
            check(publication_order(publication_file) == (publisher["run_id"], publisher["run_attempt"]),
                  "repair asset filename differs from publisher run pin")
        check(set(pins) == set(policy["phases"]["publish-" + name]) and pins["consumer-cold"] == cold,
              "publication run pins disagree with release policy or engine proof")
        identity = dict(stamp(item, downstream_tag), sha=sha, request=request_data, runs=pins,
                        publisher=publisher, publication_file=publication_file,
                        artifacts={key: files[key]["digest"] for key in (*conversion, publication_file)},
                        link=f"https://github.com/{repo}/releases/tag/{downstream_tag}")
        if previous:
            allowed_links = {f"https://github.com/{r}/releases/tag/{downstream_tag}" for r in manifest_repos}
            check({k: v for k, v in identity.items() if k != "link"}
                  == {k: v for k, v in previous.items() if k not in ("evidence", "cluster", "link")}
                  and previous.get("link") in allowed_links,
                  "previously verified downstream release identity changed")
            if name == "bench":
                pin = previous["cluster"]
                check(tag_sha(contract.REPOS["cluster"], pin["tag"]) == pin["sha"],
                      "previously verified bench cluster tag changed")
                proxy("cluster", pin["tag"], pin["sha"])
            return dict(previous, link=identity["link"])

        publisher_run = api(f"/repos/{repo}/actions/runs/{publisher['run_id']}")
        publisher_path = SYNC
        if name == "mcp" and pins[slot] == publisher:
            publisher_path = ".github/workflows/release.yml"
        run_identity(publisher_run, name, publisher_path, publisher["run_id"], expected_repos=manifest_repos)
        check(publisher_run["run_attempt"] == publisher["run_attempt"] and publisher_run["head_sha"] == sha
              and publisher_run["event"] in ("workflow_dispatch", "repository_dispatch", "schedule"),
              "public publisher run does not match its attempt, event or source")
        own_pin = pins[slot]
        check(contract.positive(own_pin.get("run_id")) and contract.positive(own_pin.get("run_attempt")),
              "invalid release slot run")
        release_run = api(f"/repos/{repo}/actions/runs/{own_pin['run_id']}")
        # A publisher may create the GitHub release before its own receipt is
        # uploaded and its workflow finishes. Leave durable state incomplete.
        if publisher_run["status"] != "completed" or release_run["status"] != "completed":
            raise Pending("GitHub release exists and publisher receipt is still in progress")
        check(publisher_run["conclusion"] == "success", "public publisher has not completed successfully")
        pub_verifier = contract if (name == "cluster" and manifest["repository"] == repo) else verifier
        gh_client = verifier_github(self.github, pub_verifier)
        evidence = verified(pub_verifier.verify(policy, "publish-" + name, request_data, pins,
                                                gh_client, engine_request=original))
        public_outputs = self.github.outputs[evidence[slot]["artifact_id"]]
        archive_assets = evidence[slot].get("assets", {})
        attested = dict(public_outputs, **archive_assets)
        required = set(policy["slots"][slot]["outputs"])
        check(required <= attested.keys() and conversion == attested,
              "public assets differ from attested release outputs")
        identity["evidence"] = evidence
        if name == "bench":
            identity["cluster"] = self.bench_cluster(request_data, cluster, tag)
        return identity

    def bench_cluster(self, bench_request, cluster, engine_tag):
        version_pin = bench_request["module_versions"]["cluster"]
        commit_pin = bench_request["cluster_sha"]
        if cluster and (cluster["tag"], cluster["sha"]) == (version_pin, commit_pin):
            return {"tag": version_pin, "sha": commit_pin, "link": cluster["link"]}
        # An older pair may only be recognized after a new bench publication
        # actually passed the current policy with that exact older cluster.
        repo = contract.REPOS["cluster"]
        item = api(release_path(repo, version_pin), optional=True)
        check(released(item), "bench pins no verified cluster module")
        files = assets(item)
        check(MANIFEST in files, "fallback cluster has no release manifest")
        manifest = asset_json(repo, files, MANIFEST)
        old_tag = manifest["request"]["module_versions"]["engine"]
        check(stable(old_tag) and version(old_tag) < version(engine_tag), "fallback cluster is not an older pair")
        old_engine = self.engine(old_tag, None)
        older = self.read_publication("cluster", old_engine, None, None)
        check(older and (older["tag"], older["sha"]) == (version_pin, commit_pin),
              "fallback cluster exact version and SHA were not qualified")
        return {"tag": version_pin, "sha": commit_pin, "link": older["link"], "fallback": True}

    def hold(self, name):
        repo = contract.REPOS[name]
        value = api(f"/repos/{repo}/actions/variables/TREEDB_RELEASE_ENABLED", optional=True)
        return value is None or value.get("value") != "true"

    def run(self, name, tag, run_id, since):
        repo = contract.REPOS[name]
        prefix = f"/repos/{repo}/actions"
        if run_id is not None:
            check(contract.positive(run_id), "invalid prior dispatch run ID")
            row = api(f"{prefix}/runs/{run_id}", optional=True)
            if row is None:
                raise Pending("dispatch run has not reached GitHub Actions")
        else:
            date = datetime.fromtimestamp(since, timezone.utc).isoformat(timespec="seconds")
            params = urlencode({"branch": "main", "event": "workflow_dispatch", "created": ">=" + date,
                                "per_page": 100})
            response = api(f"{prefix}/workflows/sync-treedb.yml/runs?{params}", optional=True)
            if response is None:
                raise Blocked(f"{name} sync-treedb.yml is unavailable")
            rows = response["workflow_runs"]
            check(response["total_count"] == len(rows), "incomplete downstream run history")
            found = [item for item in rows if item["display_title"] == "Sync TreeDB " + tag]
            if not found:
                return None
            row = max(found, key=lambda item: item["id"])
        run_identity(row, name, SYNC, row["id"] if run_id is None else run_id)
        check(row["event"] == "workflow_dispatch" and row["display_title"] == "Sync TreeDB " + tag,
              "downstream run is not for this engine tag")
        return dict(row, created_at=int(datetime.fromisoformat(row["created_at"].replace("Z", "+00:00")).timestamp()),
                    link=f"https://github.com/{repo}/actions/runs/{row['id']}")

    def dispatch(self, name, tag):
        check(stable(tag), "invalid dispatch tag")
        repo = contract.REPOS[name]
        payload = api(f"/repos/{repo}/actions/workflows/sync-treedb.yml/dispatches",
                      body={"ref": "main", "inputs": {"engine_tag": tag}})
        if payload is None:
            return None
        run_id = payload.get("workflow_run_id")
        check(contract.positive(run_id), "dispatch response has no valid workflow run ID")
        return run_id
