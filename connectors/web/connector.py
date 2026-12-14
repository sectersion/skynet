#!/usr/bin/env python3
"""skynet web connector.

Fetches declared pages, normalizes each into stable blocks (anchor + content hash),
and posts a `web.page` record only when the page's structure hash changed. The body
is archived by the core; the diff is computed by the core's differ from two
snapshots, so the connector stays a fetcher and never decides what "changed" means.

env:
  SKYNET_SOURCE       source id
  SKYNET_RUN_ID       run id
  SKYNET_TOKEN        per-run ingest token
  SKYNET_INGEST_URL   base ingest URL
  SKYNET_CONFIG       {"targets":["https://..."], "interval_s":900, "user_agent":"..."}
  SKYNET_CURSOR       {"targets": {url: {"structure_hash": "..."}}}
  SKYNET_STATE_DIR    scratch directory
"""

import base64
import gzip
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
from html.parser import HTMLParser

DEFAULT_UA = "skynet/0.1 (personal watch; +https://vaultless.dev)"
HOST_DELAY_S = 1.0
MAX_BLOCKS = 4000
NOISE_CLASS = re.compile(
    r"(^|[-_ ])(ad|ads|advert|banner|analytics|tracking|cookie|sponsored|promo|popup|modal|newsletter)([-_ ]|$)",
    re.I,
)
VOLATILE_TEXT = re.compile(
    r"\b\d+\s+(second|minute|hour|day|week|month|year)s?\s+ago\b|\b\d{1,2}:\d{2}(:\d{2})?\b|"
    r"\b\d{4}-\d{2}-\d{2}T[\d:.\-+]+Z?\b|\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.I,
)
CACHE_BUSTER_PARAMS = {"v", "ver", "version", "t", "ts", "cb", "cache", "cachebuster", "_", "rev"}
SKIP_TAGS = {"script", "style", "head", "meta", "link", "br", "hr", "path", "svg", "defs",
            "time", "noscript", "template"}
HEADING_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6"}
NAV_TAGS = {"nav", "header", "footer", "aside"}
TEXT_TAGS = {"p", "li", "td", "th", "dd", "dt", "blockquote", "figcaption", "label", "button", "summary"}
MEDIA_TAGS = {"img", "video", "audio", "iframe", "source"}


def log(msg):
    sys.stderr.write(str(msg) + "\n")
    sys.stderr.flush()


def normalize_text(text):
    text = re.sub(r"\s+", " ", text or "").strip()
    text = VOLATILE_TEXT.sub("\u2026", text)
    return text


def normalize_url(url, base=None):
    if not url:
        return ""
    try:
        absolute = urllib.parse.urljoin(base or "", url)
    except ValueError:
        return url
    parts = urllib.parse.urlsplit(absolute)
    query = []
    for key, value in urllib.parse.parse_qsl(parts.query, keep_blank_values=True):
        if key.lower() in CACHE_BUSTER_PARAMS or re.fullmatch(r"[0-9a-f]{7,}", value or ""):
            continue
        query.append((key, value))
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urllib.parse.urlencode(query), "")
    )


def digest(*parts):
    h = hashlib.sha1()
    for part in parts:
        h.update(str(part).encode())
        h.update(b"\x00")
    return h.hexdigest()[:16]


def is_noise(tag, attrs):
    attr = dict((k, v or "") for k, v in attrs)
    if attr.get("aria-hidden") == "true" or attr.get("hidden") is not None:
        return True
    blob = " ".join(v for k, v in attr.items() if k in ("class", "id", "role"))
    return bool(NOISE_CLASS.search(blob))


def role_for(tag, attrs):
    if tag in HEADING_TAGS:
        return "heading"
    if tag in NAV_TAGS:
        return "nav"
    if tag in MEDIA_TAGS:
        return "media"
    if tag == "a":
        return "link"
    if tag in TEXT_TAGS:
        return "text"
    return "text"


class Extractor(HTMLParser):
    def __init__(self, base_url=""):
        super().__init__(convert_charrefs=True)
        self.base_url = base_url
        self.stack = []          # frames: tag, attrs, noise, role, parts, counts
        self.counters = [dict()]  # per-depth sibling counts
        self.blocks = []
        self.assets = []
        self.title = ""
        self._in_title = False
        self._skip_depth = 0

    # -- helpers ---------------------------------------------------------
    def _anchor(self):
        return "/".join(frame["anchor"] for frame in self.stack) or "root"

    def handle_starttag(self, tag, attrs):
        tag = tag.lower()
        attr = dict((k, v or "") for k, v in attrs)

        if tag == "title":
            self._in_title = True
        if tag in ("script", "style"):
            src = attr.get("src")
            if src:
                self.assets.append({"kind": tag, "url": normalize_url(src, self.base_url)})
        if tag == "link" and attr.get("rel", "").lower() in ("stylesheet", "preload", "modulepreload"):
            self.assets.append({"kind": "link", "url": normalize_url(attr.get("href"), self.base_url)})

        if tag in SKIP_TAGS:
            self._skip_depth += 1
            return
        if tag in MEDIA_TAGS:
            src = attr.get("src") or attr.get("href") or attr.get("data-src") or ""
            if src:
                path = self._anchor() + "/" + tag + "[%d]" % (self.counters[-1].get(tag, 0) + 1)
                self.blocks.append({
                    "anchor": path,
                    "tag": tag,
                    "role": "media",
                    "hash": digest(tag, normalize_url(src, self.base_url), attr.get("alt", "")),
                    "text": normalize_text(attr.get("alt", "")),
                })
            return

        self.counters[-1][tag] = self.counters[-1].get(tag, 0) + 1
        index = self.counters[-1][tag]
        anchor = "%s[%d]" % (tag, index)
        parent_noise = bool(self.stack) and self.stack[-1]["noise"] is True
        noise = bool(is_noise(tag, attrs) or parent_noise)
        self.stack.append({
            "tag": tag,
            "anchor": anchor,
            "noise": noise,
            "role": role_for(tag, attrs),
            "parts": [],
            "href": normalize_url(attr.get("href"), self.base_url),
        })
        self.counters.append(dict())

    def handle_endtag(self, tag):
        tag = tag.lower()
        if tag == "title":
            self._in_title = False
        if tag in SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if not self.stack:
            return
        frame = self.stack.pop()
        if len(self.counters) > 1:
            self.counters.pop()

        text = normalize_text(" ".join(frame["parts"]))
        if frame["tag"] == "a" and frame["href"]:
            hash_input = (frame["href"], text)
            role = "link"
        else:
            if len(text) < 2 and frame["role"] != "heading":
                return
            hash_input = (text,)
            role = frame["role"]
        if frame["tag"] in HEADING_TAGS:
            role = "heading"

        self.blocks.append({
            "anchor": self._anchor() + ("" if not self.stack else "/") + frame["anchor"],
            "tag": frame["tag"],
            "role": "noise" if frame["noise"] is True else role,
            "hash": digest(*hash_input),
            "text": text[:400],
        })

    def handle_data(self, data):
        if self._in_title:
            self.title += data
            return
        if self._skip_depth or not self.stack:
            return
        if data.strip():
            self.stack[-1]["parts"].append(data)


def fetch(url, user_agent, timeout=30):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": user_agent,
            "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.5",
            "Accept-Encoding": "gzip",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        if resp.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        return resp.status, resp.headers.get("Content-Type", ""), raw


def robots_allows(url, user_agent, cache):
    parts = urllib.parse.urlsplit(url)
    root = "%s://%s" % (parts.scheme, parts.netloc)
    if root not in cache:
        parser = urllib.robotparser.RobotFileParser()
        parser.set_url(root + "/robots.txt")
        try:
            parser.read()
        except Exception as exc:  # an unreachable robots.txt is not a refusal
            log("robots %s: %s" % (root, exc))
            parser = None
        cache[root] = parser
    parser = cache[root]
    if parser is None:
        return True
    return parser.can_fetch(user_agent, url)


def build_snapshot(url, status, content_type, raw, user_agent):
    body = raw.decode("utf-8", errors="replace")
    extractor = Extractor(url)
    extractor.feed(body)
    extractor.close()

    blocks = extractor.blocks
    if len(blocks) > MAX_BLOCKS:
        blocks = blocks[:MAX_BLOCKS]
    structure = digest(*[b["anchor"] + b["hash"] for b in blocks])

    return {
        "url": url,
        "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "status": status,
        "content_type": content_type,
        "body_hash": hashlib.sha256(raw).hexdigest(),
        "title": normalize_text(extractor.title)[:200],
        "structure_hash": structure,
        "blocks": blocks,
        "assets": extractor.assets[:200],
    }


def post(url, token, source, run_id, cursor, records):
    payload = {
        "source": source,
        "run_id": run_id,
        "cursor": cursor,
        "records": [
            {
                "external_id": r["external_id"],
                "kind": r["kind"],
                "fetched_at": r["body"]["fetched_at"],
                "media_type": "application/json",
                "body": base64.b64encode(json.dumps(r["body"], sort_keys=True).encode()).decode(),
            }
            for r in records
        ],
    }
    req = urllib.request.Request(
        url.rstrip("/") + "/v1/ingest",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + token},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        raise RuntimeError("ingest rejected batch (%d): %s" % (exc.code, exc.read().decode(errors="replace")))


def main():
    source = os.environ["SKYNET_SOURCE"]
    run_id = os.environ.get("SKYNET_RUN_ID", "")
    token = os.environ["SKYNET_TOKEN"]
    ingest_url = os.environ["SKYNET_INGEST_URL"]
    config = json.loads(os.environ.get("SKYNET_CONFIG") or "{}")
    cursor = json.loads(os.environ.get("SKYNET_CURSOR") or "{}")
    os.makedirs(os.environ["SKYNET_STATE_DIR"], exist_ok=True)

    user_agent = config.get("user_agent") or DEFAULT_UA
    targets = config.get("targets") or []
    prior = (cursor.get("targets") or {})
    new_cursor = {"targets": dict(prior)}
    robots_cache = {}

    records = []
    stats = {"targets": len(targets), "changed": 0, "unchanged": 0, "blocked": 0, "failed": 0}
    last_fetch_by_host = {}

    for target in targets:
        url = target if isinstance(target, str) else target.get("url")
        if not url:
            continue
        host = urllib.parse.urlsplit(url).netloc
        wait = HOST_DELAY_S - (time.time() - last_fetch_by_host.get(host, 0))
        if wait > 0:
            time.sleep(wait)
        last_fetch_by_host[host] = time.time()

        if not robots_allows(url, user_agent, robots_cache):
            stats["blocked"] += 1
            log("robots.txt disallows %s" % url)
            continue
        try:
            status, content_type, raw = fetch(url, user_agent)
        except Exception as exc:
            stats["failed"] += 1
            log("fetch %s: %s" % (url, exc))
            continue
        if "html" not in content_type.lower():
            stats["unchanged"] += 1
            log("skip %s: content-type %s" % (url, content_type))
            new_cursor["targets"][url] = {
                "structure_hash": "",
                "checked_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            }
            continue

        snapshot = build_snapshot(url, status, content_type, raw, user_agent)
        previous = (prior.get(url) or {}).get("structure_hash", "")
        new_cursor["targets"][url] = {
            "structure_hash": snapshot["structure_hash"],
            "checked_at": snapshot["fetched_at"],
            "last_status": status,
        }
        if snapshot["structure_hash"] == previous:
            stats["unchanged"] += 1
            continue

        stats["changed"] += 1
        records.append({
            "external_id": "page:%s@%s" % (url, snapshot["structure_hash"]),
            "kind": "web.page",
            "body": snapshot,
        })

    result = dict(stats)
    result["records"] = len(records)
    if records:
        result.update(post(ingest_url, token, source, run_id, new_cursor, records))
    elif new_cursor != cursor:
        post(ingest_url, token, source, run_id, new_cursor, [])

    print(json.dumps(result))
    if stats["failed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
