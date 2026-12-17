"""Backup-feed sync: upload the PC collector's gzipped GBFS files to GCS.

Decision D10 (docs/decisions.md): the PC collector keeps running as a backup
feed alongside the Railway poller. Local files
  data/raw/YYYY-MM-DD/<feed>_<YYYYMMDDTHHMMSSZ>.json.gz
land at
  gs://<bucket>/raw/gbfs/<feed>/dt=YYYY-MM-DD/source=pc/<feed>_<YYYYMMDDTHHMMSSZ>.json.gz
The source=pc folder is what marks a file as the PC's (decision D34).
Bytes are uploaded as-is. Idempotent: existing names are skipped (one list call
per feed per day) and uploads use if_generation_match=0, so a collision with
the Railway poller is harmless (412 == already there).
Credentials come from ADC (GOOGLE_APPLICATION_CREDENTIALS).
"""
import argparse
import re
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage

PROJECT = "citibike-pipeline-517921"
NAME_RE = re.compile(r"^(?P<feed>[a-z_]+)_(?P<d>\d{4})(?P<m>\d{2})(?P<day>\d{2})T\d{6}Z\.json\.gz$")


def object_name(filename):
    """Local file name -> GCS object name, or None if not a collector file."""
    m = NAME_RE.match(filename)
    if not m:
        return None
    return f"raw/gbfs/{m['feed']}/dt={m['d']}-{m['m']}-{m['day']}/source=pc/{filename}"


def is_stable(mtime, now, min_age=10):
    """True if the file was last modified at least min_age seconds ago."""
    return now - mtime >= min_age


def day_dirs(raw_dir, since=None, days=None):
    dirs = sorted(p for p in Path(raw_dir).iterdir() if p.is_dir() and (since is None or p.name >= since))
    return dirs[-days:] if days else dirs


def upload(bucket, path, name):
    blob = bucket.blob(name)
    try:
        blob.upload_from_filename(str(path), content_type="application/gzip", if_generation_match=0)
        return "uploaded"
    except PreconditionFailed:
        return "present"
    except Exception as e:
        print(f"ERROR {name}: {e}", file=sys.stderr)
        return "error"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--raw-dir", default="data/raw")
    ap.add_argument("--bucket", default="citibike-raw-landing-dump")
    ap.add_argument("--since", help="only day folders >= YYYY-MM-DD")
    ap.add_argument("--days", type=int, help="only the last N day folders (default all)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--workers", type=int, default=16)
    a = ap.parse_args()

    client = storage.Client(project=PROJECT)
    bucket = client.bucket(a.bucket)  # no reload(): the SA cannot read bucket metadata
    now = time.time()
    counts = defaultdict(Counter)
    todo = []
    for d in day_dirs(a.raw_dir, a.since, a.days):
        by_feed = defaultdict(list)
        for p in sorted(d.glob("*.json.gz")):
            name = object_name(p.name)
            if name and is_stable(p.stat().st_mtime, now):
                by_feed[name.split("/")[2]].append((p, name))
        for feed, items in by_feed.items():
            # List the whole day, not just source=pc/: a file already there under either path
            # (such as the manual tests of D32) must not be uploaded again.
            prefix = items[0][1].split("source=pc/")[0]
            existing = {b.name.rsplit("/", 1)[-1] for b in client.list_blobs(a.bucket, prefix=prefix)}
            for p, name in items:
                if p.name in existing:
                    counts[feed]["present"] += 1
                else:
                    todo.append((feed, p, name))

    if a.dry_run:
        for feed, _, _ in todo:
            counts[feed]["uploaded"] += 1
    else:
        with ThreadPoolExecutor(a.workers) as ex:
            for (feed, _, _), res in zip(todo, ex.map(lambda t: upload(bucket, t[1], t[2]), todo)):
                counts[feed][res] += 1

    verb = "would upload" if a.dry_run else "uploaded"
    for feed in sorted(counts):
        c = counts[feed]
        print(f"{feed}: {verb} {c['uploaded']}, already present {c['present']}, errors {c['error']}")
    return 1 if any(c["error"] for c in counts.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
