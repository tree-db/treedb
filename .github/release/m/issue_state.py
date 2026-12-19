"""One versioned reconciliation comment per bot-created engine tracking issue."""
import base64
import binascii
import json
import re

from reconcile import NAMES, RETRY_DELAYS, check, new_state, stable
from remote import ENGINE, api, contract, pages

BOT = "github-actions[bot]"
BOT_ID = 41898282
TITLE = "TreeDB release reconciliation "
MARKER = "treedb-release-state-v1"


def owner(row):
    user = row.get("user") or {}
    return user.get("id") == BOT_ID and user.get("type") == "Bot" and user.get("login") == BOT


def complete(state):
    return state["engine"]["status"] == "published" and all(
        record["status"] == "published" for record in state["targets"].values()
    )


def summary_link(record):
    publication = record.get("publication", {})
    if "link" in publication:
        return f"[{publication['tag']}]({publication['link']})"
    attempts = record.get("attempts", [])
    if attempts and attempts[-1].get("link"):
        return f"[Run {attempts[-1]['run_id']}]({attempts[-1]['link']})"
    return ""


def render(state):
    result = [
        f"## Release {state['tag']}",
        "",
        "| Repository | Status | Evidence | Reason |",
        "| --- | --- | --- | --- |",
    ]
    records = {"engine": state["engine"], **state["targets"]}
    for name, record in records.items():
        reason = " ".join(record.get("reason", "").split()).replace("|", "&#124;")
        # Upstream-facing diagnostic text should not produce mentions, HTML or Markdown links.
        reason = reason.translate(str.maketrans({"@": "＠", "<": "&lt;", ">": "&gt;", "[": "［", "]": "］"}))
        result.append(f"| {name} | {record['status']} | {summary_link(record)} | {reason} |")
    encoded = base64.b64encode(json.dumps(state, sort_keys=True, separators=(",", ":")).encode()).decode()
    result.extend(("", f"<!-- {MARKER} {encoded} -->", ""))
    body = "\n".join(result)
    check(len(body) < 60000, "tracking record exceeds GitHub comment size bound")
    return body


def load(body, tag):
    markers = re.findall(rf"^<!-- {MARKER} ([A-Za-z0-9+/=]+) -->$", body, re.MULTILINE)
    check(len(markers) == 1, "invalid tracking record marker")
    try:
        result = contract.parse_json(base64.b64decode(markers[0], validate=True))
    except (binascii.Error, ValueError) as error:
        raise ValueError("invalid encoded tracking record") from error
    expected = new_state(tag)
    check(result.keys() == expected.keys() and type(result["schema_version"]) is int
          and result["schema_version"] == expected["schema_version"] and result["tag"] == tag
          and result["targets"].keys() == set(NAMES), "invalid tracking record schema or tag")
    for item in (result["engine"], *result["targets"].values()):
        check(isinstance(item["status"], str)
              and ("publication" not in item or isinstance(item["publication"], dict)), "invalid tracking status")
    for item in result["targets"].values():
        attempts, retry_from = item["attempts"], item["retry_from"]
        check(isinstance(attempts, list) and type(retry_from) is int
              and 0 <= retry_from <= len(attempts) <= retry_from + len(RETRY_DELAYS), "invalid tracking retry budget")
        for attempt in attempts:
            check(type(attempt.get("requested_at")) is int
                  and (attempt.get("run_id") is None or contract.positive(attempt["run_id"])),
                  "invalid tracked dispatch attempt")
    return result


def trusted_comment(comment):
    check(owner(comment), "unauthorized release tracking comment author")
    result = api("/graphql", state=True, body={
        "query": """query($id: ID!) {
          node(id: $id) {
            ... on IssueComment {
              body
              lastEditedAt
              editor { ... on Bot { databaseId } }
            }
          }
        }""",
        "variables": {"id": comment["node_id"]},
    })
    row = (result.get("data") or {}).get("node")
    check(row is not None and not result.get("errors"), "could not verify tracking comment revision")
    editor = row["editor"] or {}
    check(row["lastEditedAt"] is None or editor.get("databaseId") == BOT_ID,
          "release tracking comment was edited outside the trusted GitHub Actions writer")
    return row["body"]


class IssueStore:
    def __init__(self):
        query = "creator=github-actions%5Bbot%5D&state=all"
        self.root = f"/repos/{ENGINE}/issues"
        self.issues = {}
        for item in pages(f"{self.root}?{query}", state=True):
            tag = item["title"].removeprefix(TITLE)
            if stable(tag) and item["title"].startswith(TITLE) and owner(item) and "pull_request" not in item:
                check(tag not in self.issues, "duplicate release tracking issues for " + tag)
                self.issues[tag] = item

    def open_tags(self):
        return [tag for tag, issue in self.issues.items() if issue["state"] == "open"]

    def tracking(self, tag):
        issue = self.issues.get(tag)
        if issue is None:
            issue = api(self.root, state=True, body={
                "title": TITLE + tag,
                "body": "The reconciliation workflow keeps the verified release status in the tracking comment.",
            })
            check(owner(issue) and issue["title"] == TITLE + tag, "unexpected tracking issue writer")
            self.issues[tag] = issue
        number = issue["number"]
        check(contract.positive(number), "invalid release tracking issue number")
        path = f"{self.root}/{number}"
        rows = [row for row in pages(f"{path}/comments", state=True) if owner(row)]
        check(len(rows) <= 1, "duplicate bot records in the release tracking issue")
        state = load(trusted_comment(rows[0]), tag) if rows else new_state(tag)
        saved = render(state) if rows else None
        comment_id = rows[0]["id"] if rows else None

        def save():
            nonlocal saved, comment_id
            body = render(state)
            desired = "closed" if complete(state) else "open"
            if saved != body:
                if comment_id is None:
                    comment = api(f"{path}/comments", body={"body": body}, state=True)
                    check(owner(comment) and contract.positive(comment["id"]), "unexpected tracking comment identity")
                    comment_id = comment["id"]
                else:
                    api(f"{self.root}/comments/{comment_id}", body={"body": body}, state=True, method="PATCH")
                saved = body
            if issue["state"] != desired:
                api(path, body={"state": desired}, state=True, method="PATCH")
                issue["state"] = desired

        return state, save, f"https://github.com/{ENGINE}/issues/{number}"
