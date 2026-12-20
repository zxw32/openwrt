#!/usr/bin/env python3
"""Sync Kwrt 25.12 mipsel_24kc feeds + kwrt_core from dl.openwrt.ai.

Paths in the repo match upstream exactly:
  releases/25.12/packages/mipsel_24kc/<feed>/...
  releases/25.12/targets/ramips/mt7621/6.12.116/...

Change detection:
  - Feed-root .ipk files: exact Size + SHA256sum from upstream Packages.
  - Everything else (old/, subdirs, index files): fancyindex listing size
    (human-rounded, so compared with tolerance); these are near-static.

After syncing, each feed's Packages / Packages.gz is regenerated from the
files actually present, so the index can never point at a missing .ipk
(the failure mode seen on 2026-12-19 when upstream rebuilt mid-mirror).

Upstream is behind Cloudflare and rate-limits datacenter IPs hard
(429/520 seen from sandboxes), so concurrency stays low with jitter and
Retry-After handling. Do not raise WORKERS casually.
"""
import gzip
import hashlib
import io
import os
import random
import re
import sys
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import unquote, urljoin

import requests

BASE = "https://dl.openwrt.ai/"
FEED_DIRS = [
    "releases/25.12/targets/ramips/mt7621/6.12.116",
    "releases/25.12/packages/mipsel_24kc/base",
    "releases/25.12/packages/mipsel_24kc/packages",
    "releases/25.12/packages/mipsel_24kc/luci",
    "releases/25.12/packages/mipsel_24kc/routing",
    "releases/25.12/packages/mipsel_24kc/video",
    "releases/25.12/packages/mipsel_24kc/kiddin9",
    "releases/25.12/packages/mipsel_24kc/small_flash",
]
WORKERS = 4
# Cap new downloads per feed per run so progress is committed in chunks
# instead of being lost when a huge feed hits the job timeout. Existing
# files are skipped, so the next run resumes where this one stopped.
MAX_NEW_PER_FEED = int(os.environ.get("SYNC_MAX_NEW_PER_FEED", "2000"))
# Circuit breaker: after this many consecutive 429/520/5xx responses the
# upstream is throttling this IP; stop hammering it and let the workflow
# commit what already downloaded. Next scheduled run retries.
BREAKER_LIMIT = int(os.environ.get("SYNC_BREAKER_LIMIT", "24"))


class UpstreamUnavailable(Exception):
    """Listing/index could not be fetched completely; abort the feed
    WITHOUT deleting or re-indexing anything (2026-12-19 lesson: a failed
    listing must never look like 'upstream deleted everything')."""
ROW = re.compile(r'<a href="([^"]+)"[^>]*>[^<]*</a></td><td class="size">([^<]+)</td>')

_local = threading.local()
_breaker_lock = threading.Lock()
_breaker = {"consecutive": 0, "tripped": False}


def _breaker_hit():
    with _breaker_lock:
        _breaker["consecutive"] += 1
        if _breaker["consecutive"] >= BREAKER_LIMIT:
            _breaker["tripped"] = True
        return _breaker["tripped"]


def _breaker_ok():
    with _breaker_lock:
        _breaker["consecutive"] = 0


def breaker_tripped():
    with _breaker_lock:
        return _breaker["tripped"]


def sess():
    if not hasattr(_local, "s"):
        s = requests.Session()
        s.headers["User-Agent"] = "Mozilla/5.0 (openwrt-mirror-sync)"
        _local.s = s
    return _local.s


def parse_size(s):
    s = s.strip()
    if s == "-":
        return None
    m = re.match(r"([\d.]+)\s*(B|KiB|MiB|GiB|TiB)", s)
    if not m:
        return None
    mult = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "TiB": 1024**4}[m.group(2)]
    return float(m.group(1)) * mult


def get(url, stream=False):
    """GET with short backoff on 429/520/5xx.

    Returns the response, or None ONLY on a real 404. Raises
    UpstreamUnavailable when retries are exhausted or the circuit
    breaker has tripped, so callers can tell "gone" from "unknown".
    """
    for attempt in range(3):
        if breaker_tripped():
            raise UpstreamUnavailable(f"circuit breaker tripped: {url}")
        try:
            r = sess().get(url, timeout=(15, 300), stream=stream)
        except requests.RequestException as e:
            print(f"  retry {url}: {e}", flush=True)
            if _breaker_hit():
                raise UpstreamUnavailable(str(e))
            time.sleep(min(30, 5 * (attempt + 1)) + random.uniform(0, 3))
            continue
        if r.status_code == 404:
            r.close()
            _breaker_ok()
            return None
        if r.status_code in (429, 520, 502, 503):
            wait = r.headers.get("Retry-After")
            code = r.status_code
            r.close()
            if _breaker_hit():
                raise UpstreamUnavailable(f"{code} {url} (breaker)")
            delay = min(int(wait), 60) if wait and wait.isdigit() else min(60, 10 * (attempt + 1))
            print(f"  {code} {url}, wait {delay}s", flush=True)
            time.sleep(delay + random.uniform(0, 5))
            continue
        r.raise_for_status()
        _breaker_ok()
        return r
    raise UpstreamUnavailable(f"giving up on {url}")


def crawl(feed_dir):
    """Return {repo-relative path: approx size or None} for one feed dir."""
    files = {}
    stack = [feed_dir + "/"]
    while stack:
        path = stack.pop()
        r = get(BASE + path)  # raises UpstreamUnavailable if unknown
        if r is None:
            raise UpstreamUnavailable(f"listing 404: {path}")
        html = r.text
        r.close()
        for href, size in ROW.findall(html):
            if href in ("../",) or href.startswith(("?", "http")):
                continue
            full = urljoin(BASE + path, href)
            rel = unquote(full[len(BASE):])
            if href.endswith("/"):
                stack.append(rel)
            else:
                files[rel] = parse_size(size)
    if not files:
        raise UpstreamUnavailable(f"empty listing for {feed_dir}")
    return files


def parse_packages(text):
    """Parse an opkg Packages index into {Filename: {field: value}}."""
    entries = {}
    for block in re.split(r"\n\n+", text.strip()):
        fields = {}
        key = None
        for line in block.splitlines():
            if line[:1] in (" ", "\t") and key:
                fields[key] += "\n" + line
            elif ": " in line:
                key, val = line.split(": ", 1)
                fields[key] = val
        fn = fields.get("Filename")
        if fn:
            entries[fn] = fields
    return entries


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(262144), b""):
            h.update(chunk)
    return h.hexdigest()


def download(path):
    dest = path
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".part"
    try:
        r = get(BASE + path, stream=True)
        if r is None:
            return path, "404"
        with open(tmp, "wb") as f:
            for chunk in r.iter_content(262144):
                f.write(chunk)
        r.close()
    except UpstreamUnavailable:
        _remove_quietly(tmp)
        return path, "throttled"
    except Exception as e:  # stream reset etc: skip file, keep the feed
        print(f"  WARN download failed {path}: {e}", flush=True)
        _remove_quietly(tmp)
        return path, "failed"
    os.replace(tmp, dest)
    time.sleep(random.uniform(0.05, 0.3))
    return path, "ok"


def _remove_quietly(path):
    try:
        os.remove(path)
    except OSError:
        pass


def ipk_control(path):
    """Extract control fields from an .ipk (tar.gz with ./control.tar.gz)."""
    try:
        with tarfile.open(path, "r:gz") as outer:
            member = next(m for m in outer.getmembers()
                          if m.name.rstrip("/").endswith("control.tar.gz"))
            data = outer.extractfile(member).read()
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as inner:
            member = next(m for m in inner.getmembers()
                          if m.name.rstrip("/").endswith("control"))
            text = inner.extractfile(member).read().decode("utf-8", "replace")
    except Exception as e:
        print(f"  WARN no control in {path}: {e}", flush=True)
        return None
    fields = {}
    key = None
    for line in text.splitlines():
        if line[:1] in (" ", "\t") and key:
            fields[key] += "\n" + line
        elif ": " in line:
            key, val = line.split(": ", 1)
            fields[key] = val
    return fields


def regen_index(feed_dir, upstream_entries):
    """Rewrite Packages/Packages.gz from .ipk files actually in feed_dir root."""
    ipks = sorted(f for f in os.listdir(feed_dir) if f.endswith(".ipk")) \
        if os.path.isdir(feed_dir) else []
    blocks = []
    for fn in ipks:
        path = os.path.join(feed_dir, fn)
        fields = dict(upstream_entries.get(fn) or ipk_control(path) or {})
        if not fields:
            continue
        fields["Filename"] = fn
        fields["Size"] = str(os.path.getsize(path))
        fields["SHA256sum"] = sha256_of(path)
        order = ["Package", "Version", "Depends", "Source", "SourceName",
                 "License", "LicenseFiles", "Section", "SourceDateEpoch",
                 "Architecture", "Installed-Size", "Filename", "Size",
                 "SHA256sum", "Description"]
        keys = [k for k in order if k in fields] + \
               [k for k in fields if k not in order]
        blocks.append("\n".join(f"{k}: {fields[k]}" for k in keys))
    text = "\n\n".join(blocks) + ("\n" if blocks else "")
    with open(os.path.join(feed_dir, "Packages"), "w") as f:
        f.write(text)
    with open(os.path.join(feed_dir, "Packages.gz"), "wb") as f:
        f.write(gzip.compress(text.encode(), mtime=0))
    print(f"  index {feed_dir}: {len(blocks)} entries", flush=True)


def sync_feed(feed_dir):
    print(f"== {feed_dir}", flush=True)
    listing = crawl(feed_dir)
    print(f"  upstream files: {len(listing)}", flush=True)

    # Exact hashes for feed-root ipks from upstream Packages, if it exists.
    upstream_entries = {}
    r = get(BASE + feed_dir + "/Packages")
    if r is not None:
        upstream_entries = parse_packages(r.text)
        r.close()
    print(f"  upstream index entries: {len(upstream_entries)}", flush=True)

    to_fetch = []
    for path, approx in sorted(listing.items()):
        if os.path.basename(path) in ("Packages", "Packages.gz"):
            continue  # regenerated locally, never mirrored as-is
        fn = os.path.basename(path)
        entry = upstream_entries.get(fn) if os.path.dirname(path) == feed_dir else None
        if os.path.exists(path):
            if entry and entry.get("Size", "").isdigit():
                if os.path.getsize(path) == int(entry["Size"]) and \
                        (not entry.get("SHA256sum") or
                         sha256_of(path) == entry["SHA256sum"]):
                    continue
            elif approx is not None:
                actual = os.path.getsize(path)
                if abs(actual - approx) <= max(1024, approx * 0.02):
                    continue
            elif os.path.getsize(path) > 0:
                continue
        to_fetch.append(path)

    partial = len(to_fetch) > MAX_NEW_PER_FEED
    if partial:
        print(f"  to download: {len(to_fetch)}, capping this run at "
              f"{MAX_NEW_PER_FEED} (rest next run)", flush=True)
        to_fetch = to_fetch[:MAX_NEW_PER_FEED]
    else:
        print(f"  to download: {len(to_fetch)}", flush=True)
    failed = []
    throttled = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(download, p): p for p in to_fetch}
        done = 0
        for fut in as_completed(futs):
            done += 1
            path, status = fut.result()
            if status == "throttled":
                throttled += 1
            elif status != "ok":
                failed.append(path)
            if done % 500 == 0:
                print(f"  downloaded {done}/{len(to_fetch)}", flush=True)
    if failed:
        print(f"  WARN {len(failed)} files failed/404, skipped: {failed[:5]}",
              flush=True)
    if throttled:
        print(f"  WARN {throttled} files throttled by upstream, "
              "deferred to next run", flush=True)

    if partial or throttled:
        # Incomplete sync: keep every local file, only refresh the index
        # from what is actually present, and let the workflow commit.
        regen_index(feed_dir, upstream_entries)
        return "partial"

    # Delete local files upstream no longer lists (keep generated index).
    # Only reached with a complete listing and a complete download pass.
    removed = 0
    for root, _dirs, names in os.walk(feed_dir):
        for name in names:
            path = os.path.join(root, name)
            if name in ("Packages", "Packages.gz") and root == feed_dir:
                continue
            if name.endswith(".part"):
                os.remove(path)
                continue
            if path not in listing:
                os.remove(path)
                removed += 1
    if removed:
        print(f"  removed stale local files: {removed}", flush=True)

    regen_index(feed_dir, upstream_entries)
    return "ok"


def main():
    feeds = sys.argv[1:] or FEED_DIRS
    status = 0
    for feed_dir in feeds:
        try:
            if sync_feed(feed_dir) == "partial":
                status = max(status, 3)
        except UpstreamUnavailable as e:
            # Nothing in this feed was deleted or re-indexed.
            print(f"  SKIP {feed_dir}: {e}", flush=True)
            status = max(status, 3)
    print("SYNC DONE" if status == 0 else "SYNC PARTIAL (progress kept)",
          flush=True)
    return status


if __name__ == "__main__":
    sys.exit(main())
