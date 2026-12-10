"""Source BLS `pr` files + DataUSA population and land them in a Databricks Volume.

Runs outside Databricks (e.g. GitHub Actions) because BLS blocks Databricks egress.
Idempotent: a manifest stored in the Volume tracks what has been landed; unchanged
files are skipped, changed files are overwritten, removed files are flagged (not deleted).

Env vars:
  DATABRICKS_HOST + DATABRICKS_TOKEN  (or DATABRICKS_CLIENT_ID/SECRET for OAuth M2M)
  VOLUME_PATH    e.g. /Volumes/main/default/rearc_raw
  BLS_CONTACT    contact email for the User-Agent (BLS access policy)
"""
import hashlib
import io
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone

import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

BLS_URL = "https://download.bls.gov/pub/time.series/pr/"
POP_URL = ("https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
           "?cube=acs_yg_total_population_1&drilldowns=Year%2CNation&locale=en&measures=Population")
LISTING_LINE = re.compile(
    r'(\d{1,2}/\d{1,2}/\d{4})\s+(\d{1,2}:\d{2}\s+[AP]M)\s+(\d+)\s+<A HREF="([^"]+)">', re.I)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest")

VOLUME = os.environ["VOLUME_PATH"].rstrip("/")
CONTACT = os.environ["BLS_CONTACT"].strip()
BLS_DIR, POP_DIR = f"{VOLUME}/bls/pr", f"{VOLUME}/population"
MANIFEST = f"{VOLUME}/_meta/manifest.json"

http = requests.Session()
http.headers["User-Agent"] = f"rearc-data-quest ({CONTACT})"
w = WorkspaceClient()


def get(url: str, retries: int = 5) -> requests.Response:
    for i in range(retries):
        r = http.get(url, timeout=60)
        if r.status_code in (429, 500, 502, 503, 504):
            wait = int(r.headers.get("Retry-After", 2 ** i))
            log.warning("%s -> %s, retrying in %ss", url, r.status_code, wait)
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r
    r.raise_for_status()
    return r


def put(path: str, body: bytes) -> None:
    w.files.upload(path, io.BytesIO(body), overwrite=True)


def load_manifest() -> dict:
    try:
        return json.loads(w.files.download(MANIFEST).contents.read())
    except NotFound:
        return {}


def main() -> int:
    manifest = load_manifest()
    now = lambda: datetime.now(timezone.utc).isoformat()  # noqa: E731
    landed, skipped = [], 0
    try:
        # ---- BLS: discover files from the listing, never hardcode names ----
        remote = {href.rsplit("/", 1)[-1]: {"modified": f"{d} {t}", "size": int(s)}
                  for d, t, s, href in LISTING_LINE.findall(get(BLS_URL).text)}
        if not remote:
            raise RuntimeError("No files parsed from BLS listing; page format may have changed")

        for name, meta in sorted(remote.items()):
            prev = manifest.get(name)
            if prev and prev["modified"] == meta["modified"] and prev["size"] == meta["size"]:
                skipped += 1
                continue
            body = get(BLS_URL + name).content
            sha = hashlib.sha256(body).hexdigest()
            if prev and prev.get("sha256") == sha:  # listing changed, content did not
                manifest[name] = {**meta, "sha256": sha, "ingested_at": prev["ingested_at"]}
                skipped += 1
                continue
            put(f"{BLS_DIR}/{name}", body)
            manifest[name] = {**meta, "sha256": sha, "ingested_at": now()}
            landed.append(name)
            log.info("landed %s (%d bytes)", name, len(body))
            time.sleep(1)  # be polite

        for name in set(manifest) - set(remote) - {"_population"}:
            if not manifest[name].get("removed_upstream"):
                log.warning("%s removed upstream; keeping landed copy", name)
            manifest[name]["removed_upstream"] = True

        # ---- Population API ----
        body = get(POP_URL).content
        json.loads(body)  # fail fast on invalid JSON
        sha = hashlib.sha256(body).hexdigest()
        if manifest.get("_population", {}).get("sha256") != sha:
            put(f"{POP_DIR}/population.json", body)
            manifest["_population"] = {"sha256": sha, "ingested_at": now()}
            landed.append("population.json")
            log.info("landed population.json")
        else:
            skipped += 1
    finally:
        # persist progress even on partial failure so a retry doesn't redo finished files
        put(MANIFEST, json.dumps(manifest, indent=2, sort_keys=True).encode())

    log.info("done: landed=%d skipped=%d", len(landed), skipped)
    return 0


if __name__ == "__main__":
    sys.exit(main())
