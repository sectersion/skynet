#!/usr/bin/env python3
"""skynet git connector.

Watches git remotes without the forge API: polls refs, fetches only movement into a
partial mirror, pins every observed commit so a force-push cannot make the evidence
disappear locally, and reports ref changes, commits, and dependency changes as
records. It never touches the database; it posts to the ingest API with a run token
that names one source and one run.

env:
  SKYNET_SOURCE       source id
  SKYNET_RUN_ID       run id
  SKYNET_TOKEN        per-run ingest token
  SKYNET_INGEST_URL   base ingest URL
  SKYNET_CONFIG       {"repos": [...], "interval_s": 300, "max_initial_commits": 20}
  SKYNET_CURSOR       {"repos": {url: {"refs": {...}}}}
  SKYNET_STATE_DIR    writable scratch for mirrors
"""

import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request

MANIFESTS = ("package.json", "go.mod")


def log(msg):
    sys.stderr.write(str(msg) + "\n")
    sys.stderr.flush()


def git(args, cwd=None, check=True):
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0", GIT_ASKPASS="/bin/true")
    proc = subprocess.run(
        ["git", *args], cwd=cwd, env=env, capture_output=True, text=True
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            "git %s failed (%d): %s" % (" ".join(args), proc.returncode, proc.stderr.strip())
        )
    return proc


def repo_slug(url):
    slug = url.strip().rstrip("/")
    slug = re.sub(r"^[a-z+]+://", "", slug)
    slug = re.sub(r"^[^@/]+@", "", slug)
    slug = slug.replace(":", "/")
    if slug.endswith(".git"):
        slug = slug[:-4]
    return slug


def mirror_path(state_dir, url):
    digest = hashlib.sha1(url.encode()).hexdigest()[:16]
    return os.path.join(state_dir, "mirrors", digest + ".git")


def ensure_mirror(state_dir, url):
    path = mirror_path(state_dir, url)
    if not os.path.isdir(os.path.join(path, "objects")):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        git(["init", "--bare", "--quiet", path])
        git(["remote", "add", "origin", url], cwd=path)
    return path


def ls_remote(url):
    proc = git(["ls-remote", "--heads", "--tags", url])
    refs = {}
    for line in proc.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) != 2:
            continue
        sha, ref = parts
        if ref.endswith("^{}"):
            continue
        refs[ref] = sha
    return refs


def fetch_refs(mirror, url):
    git(
        [
            "fetch",
            "--quiet",
            "--filter=blob:none",
            "--no-tags",
            "origin",
            "+refs/heads/*:refs/remotes/origin/*",
            "+refs/tags/*:refs/tags/*",
        ],
        cwd=mirror,
    )


def is_ancestor(mirror, older, newer):
    proc = git(["merge-base", "--is-ancestor", older, newer], cwd=mirror, check=False)
    return proc.returncode == 0


def pin(mirror, sha):
    git(["update-ref", "refs/skynet/seen/" + sha, sha], cwd=mirror, check=False)


def commit_info(mirror, sha):
    fmt = "%H%x00%P%x00%an%x00%ae%x00%aI%x00%s"
    proc = git(["show", "-s", "--format=" + fmt, sha], cwd=mirror)
    fields = proc.stdout.rstrip("\n").split("\x00")
    while len(fields) < 6:
        fields.append("")
    sha, parents, name, email, authored_at, subject = fields[:6]
    parent = parents.split()[0] if parents.strip() else ""  # first parent, "" for a root commit

    diff = git(
        ["diff-tree", "--no-commit-id", "--name-status", "-r", "--root", sha],
        cwd=mirror,
    )
    files = []
    for line in diff.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) == 2:
            files.append({"status": parts[0], "path": parts[1]})
        elif len(parts) == 3:
            files.append({"status": parts[0], "path": parts[2]})
    return {
        "sha": sha,
        "parent": parent,
        "author_name": name,
        "author_email": email,
        "authored_at": authored_at,
        "message": subject,
        "files": files,
    }


def commits_between(mirror, before, after, cap):
    if not before:
        proc = git(["rev-list", "--max-count=%d" % cap, after], cwd=mirror)
        return [s for s in proc.stdout.split() if s]
    proc = git(["rev-list", "%s..%s" % (before, after)], cwd=mirror)
    return [s for s in proc.stdout.split() if s]


def show_file(mirror, rev, path):
    proc = git(["show", "%s:%s" % (rev, path)], cwd=mirror, check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout


def package_json_deps(text):
    try:
        data = json.loads(text)
    except Exception:
        return set()
    deps = set()
    for key in ("dependencies", "devDependencies", "peerDependencies", "optionalDependencies"):
        section = data.get(key) or {}
        if isinstance(section, dict):
            deps.update(section.keys())
    return deps


def go_mod_deps(text):
    deps = set()
    in_require = False
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("require ("):
            in_require = True
            continue
        if in_require and line == ")":
            in_require = False
            continue
        if in_require and line and not line.startswith("//"):
            deps.add(line.split()[0])
        elif line.startswith("require ") and "(" not in line:
            deps.add(line.split()[1])
    return deps


def deps_for(path, text):
    if text is None:
        return set()
    if path.endswith("package.json"):
        return package_json_deps(text)
    if path.endswith("go.mod"):
        return go_mod_deps(text)
    return set()


def dep_changes(mirror, before, after, files):
    changes = []
    for f in files:
        path = f["path"]
        if not path.endswith(MANIFESTS):
            continue
        new_text = show_file(mirror, after, path)
        old_text = show_file(mirror, before, path) if before else None
        added = sorted(deps_for(path, new_text) - deps_for(path, old_text))
        removed = sorted(deps_for(path, old_text) - deps_for(path, new_text))
        if added or removed:
            changes.append({"manifest": path, "added": added, "removed": removed})
    return changes


def poll_repo(state_dir, url, prior_refs, cfg):
    before_refs = prior_refs or {}
    after_refs = ls_remote(url)
    changes = []
    for ref, sha in after_refs.items():
        old = before_refs.get(ref)
        if old == sha:
            continue
        changes.append({"ref": ref, "before": old or "", "after": sha,
                        "action": "moved" if old else "created"})
    for ref, sha in before_refs.items():
        if ref not in after_refs:
            changes.append({"ref": ref, "before": sha, "after": "", "action": "deleted"})

    records = []
    if not changes:
        return records, after_refs

    mirror = ensure_mirror(state_dir, url)
    fetch_refs(mirror, url)

    refchange_changes = []
    commit_records = []
    cap = int(cfg.get("max_initial_commits", 20))

    for ch in changes:
        action = ch["action"]
        if action == "moved" and ch["before"] and ch["after"]:
            if not is_ancestor(mirror, ch["before"], ch["after"]):
                action = "rewritten"
        ch["action"] = action
        refchange_changes.append(ch)
        if not ch["after"]:
            continue
        pin(mirror, ch["after"])

        shas = commits_between(mirror, ch["before"] if action != "rewritten" else "",
                               ch["after"], cap)
        for sha in shas:
            info = commit_info(mirror, sha)
            pin(mirror, sha)
            commit_records.append((sha, info))

    repo = repo_slug(url)
    if refchange_changes:
        records.append({
            "external_id": "refchange:%s:%s" % (
                repo, hashlib.sha1(json.dumps(refchange_changes, sort_keys=True).encode()).hexdigest()[:16]),
            "kind": "git.refchange",
            "body": {"repo": repo, "fetched_at": now_iso(), "changes": refchange_changes},
        })

    for sha, info in commit_records:
        parent = info.get("parent") or ""
        body_info = {k: v for k, v in info.items() if k != "parent"}
        records.append({
            "external_id": "commit:%s:%s" % (repo, sha),
            "kind": "git.commits",
            "body": {"repo": repo, "commits": [body_info]},
        })
        deps = dep_changes(mirror, parent, sha, info["files"])
        if deps:
            records.append({
                "external_id": "deps:%s:%s" % (repo, sha),
                "kind": "git.depchange",
                "body": {"repo": repo, "changes": deps},
            })

    return records, after_refs


def now_iso():
    import datetime

    return datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def post(url, token, source, run_id, cursor, records):
    payload = {
        "source": source,
        "run_id": run_id,
        "cursor": cursor,
        "records": [
            {
                "external_id": r["external_id"],
                "kind": r["kind"],
                "fetched_at": now_iso(),
                "media_type": "application/json",
                "body": base64.b64encode(
                    json.dumps(r["body"], sort_keys=True).encode()
                ).decode(),
            }
            for r in records
        ],
    }
    req = urllib.request.Request(
        url.rstrip("/") + "/v1/ingest",
        data=json.dumps(payload).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + token,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise RuntimeError("ingest rejected batch (%d): %s" % (exc.code, detail)) from None


def main():
    source = os.environ["SKYNET_SOURCE"]
    run_id = os.environ.get("SKYNET_RUN_ID", "")
    token = os.environ["SKYNET_TOKEN"]
    ingest_url = os.environ["SKYNET_INGEST_URL"]
    config = json.loads(os.environ.get("SKYNET_CONFIG") or "{}")
    cursor = json.loads(os.environ.get("SKYNET_CURSOR") or "{}")
    state_dir = os.environ["SKYNET_STATE_DIR"]
    os.makedirs(state_dir, exist_ok=True)

    repos = config.get("repos") or []
    if not repos:
        log("no repos configured")
        print(json.dumps({"repos": 0, "records": 0}))
        return

    prior = cursor.get("repos") or {}
    new_cursor = {"repos": dict(prior)}
    all_records = []
    failures = []

    for url in repos:
        try:
            records, refs = poll_repo(state_dir, url, prior.get(url, {}).get("refs"), config)
            new_cursor["repos"][url] = {"refs": refs, "checked_at": now_iso()}
            all_records.extend(records)
        except Exception as exc:  # one bad repo must not lose the others
            failures.append({"url": url, "error": str(exc)})
            log("repo %s: %s" % (url, exc))

    result = {"repos": len(repos), "records": len(all_records), "failures": len(failures)}
    if all_records:
        resp = post(ingest_url, token, source, run_id, new_cursor, all_records)
        result.update(resp)
    elif new_cursor != cursor:
        post(ingest_url, token, source, run_id, new_cursor, [])

    print(json.dumps(result))
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
