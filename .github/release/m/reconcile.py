"""State transitions for engine release fan-out."""
import re

NAMES = ("cluster", "mcp", "bench")
TAG = r"v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
RETRY_DELAYS = (600, 3600, 14400)
STALL = 6 * 3600
RECOVERY_LOOKBACK = 30 * 24 * 3600


class Blocked(ValueError):
    """Conflicting evidence or an operation that requires repair."""


class Pending(ValueError):
    """An upstream operation or service is not ready."""


def check(condition, message):
    if not condition:
        raise Blocked(message)


def stable(tag):
    return isinstance(tag, str) and re.fullmatch(TAG, tag) is not None


def new_state(tag):
    check(stable(tag), "expected a stable engine tag")
    return {
        "schema_version": 1,
        "tag": tag,
        "engine": {"status": "waiting"},
        "targets": {name: {"status": "waiting", "attempts": [], "retry_from": 0}
                    for name in NAMES},
    }


def status(record, state, reason):
    record.update(status=state, reason=str(reason)[:400])


def wait_for_dispatch(remote, name, tag, record, now, save):
    attempts = record["attempts"]
    latest = attempts[-1] if attempts else {}
    since = latest.get("requested_at", now - RECOVERY_LOOKBACK)
    run = remote.run(name, tag, latest.get("run_id"), since)
    if run:
        if not latest:
            latest = {"requested_at": run["created_at"]}
            since = run["created_at"]
            attempts.append(latest)
        previous_attempt = latest.get("run_attempt")
        if previous_attempt and previous_attempt != run["run_attempt"]:
            latest.setdefault("superseded", []).append({
                "run_id": latest["run_id"], "run_attempt": previous_attempt, "conclusion": latest["conclusion"],
            })
        latest.update(run_id=run["id"], run_attempt=run["run_attempt"],
                      conclusion=run["conclusion"], link=run["link"])
        if run["status"] != "completed":
            state = "stalled" if now - since >= STALL else "in progress"
            status(record, state, "waiting for downstream workflow completion")
            return
        if (len(attempts) > record["retry_from"]
                and run["conclusion"] not in ("success", "cancelled", "timed_out", "stale")):
            status(record, "blocked", "downstream workflow ended with " + str(run["conclusion"]))
            return

    used = len(attempts) - record["retry_from"]
    if used:
        delay = RETRY_DELAYS[used - 1]
        if now < since + delay:
            status(record, "backoff", "next check may dispatch at " + str(since + delay))
            return
        if used == len(RETRY_DELAYS):
            status(record, "blocked", "dispatch budget exhausted before publication was verified")
            return
    # Save the intent first. If the API response or runner is lost, recover the
    # run by its exact public name before deciding whether another send is due.
    intent = {"requested_at": now}
    attempts.append(intent)
    status(record, "dispatching", "recorded dispatch intent")
    save()
    intent["run_id"] = remote.dispatch(name, tag)
    status(record, "in progress", "waiting for downstream workflow and release")


def advance(remote, name, tag, engine, record, cluster, now, save, retry_failed):
    previous = record.get("publication")
    if retry_failed and record["status"] in ("blocked", "stalled"):
        record["retry_from"] = len(record["attempts"])
        status(record, "waiting", "manual resume")
    publication = remote.publication(name, engine, previous, cluster)
    if publication is not None:
        record["publication"] = publication
        status(record, "published", "verified tag, module and publication receipts")
        return
    check(previous is None, "previously verified publication is no longer visible")
    if name == "bench" and cluster is None:
        status(record, "waiting", "waiting for a qualified cluster module")
        return
    if record["status"] == "blocked":
        return
    if remote.hold(name):
        status(record, "held", "downstream TREEDB_RELEASE_ENABLED is held")
        return
    wait_for_dispatch(remote, name, tag, record, now, save)


def reconcile(remote, state, now, save, retry_failed=False):
    tag = state["tag"]
    engine_record = state["engine"]
    try:
        engine = remote.engine(tag, engine_record.get("publication"))
        engine_record["publication"] = engine
        status(engine_record, "published", "verified engine tag, module and release proof")
    except Pending as error:
        status(engine_record, "waiting", error)
        save()
        return
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        status(engine_record, "blocked", error)
        save()
        return

    cluster = None
    for name in NAMES:
        record = state["targets"][name]
        try:
            advance(remote, name, tag, engine, record, cluster, now, save, retry_failed)
            if name == "cluster" and record["status"] == "published":
                cluster = record["publication"]
        except Pending as error:
            if record["status"] != "blocked":
                status(record, "waiting", error)
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            status(record, "blocked", error)
        save()
