#!/usr/bin/env python3
"""Resilient 24/7 COMELEC 2022 scraper -> mapper -> validator -> Supabase upserter with Discord alerts."""

import csv
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone

import requests

BASE_URL = "https://2022electionresults.comelec.gov.ph/data"
RANK = {"country": 0, "region": 1, "province": 2, "citymun": 3, "barangay": 4}

FRONTEND_DIR = os.environ.get("MAPA_FRONTEND_DIR", "/home/ubuntu/mapa/frontend")
MAX_RANK = os.environ.get("COMELEC_MAX_RANK", "barangay").strip().lower()
DELAY_SEC = float(os.environ.get("COMELEC_DELAY", "0.15"))
LOG_EVERY = int(os.environ.get("COMELEC_LOG_EVERY", "250"))
HEARTBEAT_SEC = int(os.environ.get("COMELEC_HEARTBEAT_SEC", "1800"))
MIN_BARANGAYS = int(os.environ.get("COMELEC_MIN_BARANGAYS", "30863"))
DISCORD_WEBHOOK = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
DONE_STAMP = os.path.expanduser("~/.comelec_done")

DATA_DIR = os.path.join(FRONTEND_DIR, "scripts", "py", "data")
CSV_PATH = os.path.join(FRONTEND_DIR, "data-sets", "data", "clean", "elections_2022_president_all.csv")
UNMATCHED_PATH = os.path.join(FRONTEND_DIR, "data-sets", "data", "clean", "elections_2022_president_unmatched.json")


class UnavailableResult(Exception):
    """Raised when S3 reports a non-transmitted COC/precinct ER."""


class FatalScrapeError(Exception):
    """Raised on unrecoverable scrape, validation, or seed errors (exit 2)."""


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{ts}] {msg}", flush=True)


def fmt_duration(seconds: float) -> str:
    s = max(0, int(seconds))
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    if h:
        return f"{h}h {m}m {sec}s"
    if m:
        return f"{m}m {sec}s"
    return f"{sec}s"


def notify_discord(msg: str) -> None:
    if not DISCORD_WEBHOOK:
        log("WARN: DISCORD_WEBHOOK_URL is not set; skipping Discord notification.")
        return
    try:
        payload = json.dumps({"content": msg[:1950]}).encode("utf-8")
        req = urllib.request.Request(
            DISCORD_WEBHOOK,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": "biem-comelec/1.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15):
            pass
    except Exception as exc:
        log(f"WARN: Discord webhook notification failed: {exc}")


def rank_of(can: str) -> int:
    c = (can or "").strip().lower()
    return RANK.get(c, RANK["citymun"])


class ComelecScraper:
    def __init__(self, base_dir: str, delay: float, max_rank: int) -> None:
        self.base_dir = base_dir
        self.delay = delay
        self.max_rank = max_rank
        self.sess = requests.Session()
        self.sess.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                ),
                "Referer": "https://2022electionresults.comelec.gov.ph/",
            }
        )
        self.start_ts = time.monotonic()
        self.downloaded = 0
        self.skipped = 0
        self.missing = 0
        self.retried = 0
        self.consecutive_waf = 0
        self.current_region = "root"
        self.current_province = ""
        self.last_log_dl = 0
        self.last_log_ts = self.start_ts
        self.last_discord_ts = self.start_ts
        self.known_contests: set[int] = set()

    def maybe_log_progress(self, force: bool = False) -> None:
        now = time.monotonic()
        dl_delta = self.downloaded - self.last_log_dl
        if force or dl_delta >= LOG_EVERY or (now - self.last_log_ts) >= 60:
            elapsed = max(0.001, now - self.start_ts)
            rate = self.downloaded / elapsed
            loc = self.current_region
            if self.current_province:
                loc = f"{loc} | {self.current_province}"
            log(
                f"[{loc}] downloaded={self.downloaded:,} skipped={self.skipped:,} "
                f"missing={self.missing:,} retried={self.retried} "
                f"rate={rate:.2f}/s elapsed={fmt_duration(elapsed)}"
            )
            self.last_log_dl = self.downloaded
            self.last_log_ts = now

        if (now - self.last_discord_ts) >= HEARTBEAT_SEC:
            elapsed = now - self.start_ts
            loc = self.current_region + (f" ({self.current_province})" if self.current_province else "")
            notify_discord(
                f"⏳ **COMELEC Progress Heartbeat** (`biem`)\n"
                f"• Location: `{loc}`\n"
                f"• Downloaded: `{self.downloaded:,}` | Skipped: `{self.skipped:,}` | Missing ERs: `{self.missing:,}` | Retried: `{self.retried}`\n"
                f"• Elapsed: `{fmt_duration(elapsed)}`"
            )
            self.last_discord_ts = now

    def fetch_or_load(self, file_path: str, url: str, kind: str) -> dict:
        if os.path.exists(file_path):
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                self.skipped += 1
                self.maybe_log_progress()
                return data
            except (json.JSONDecodeError, OSError):
                # Corrupt or truncated cached file; remove and re-fetch.
                try:
                    os.remove(file_path)
                except OSError:
                    pass

        max_retries = 6
        for attempt in range(1, max_retries + 1):
            try:
                resp = self.sess.get(url, timeout=30)
            except requests.RequestException as exc:
                self.retried += 1
                wait = min(60, 2**attempt)
                log(f"WARN: Network error ({exc}) on {url} (attempt {attempt}/{max_retries}). Sleeping {wait}s...")
                time.sleep(wait)
                continue

            if resp.status_code == 200:
                try:
                    data = resp.json()
                except json.JSONDecodeError:
                    self.retried += 1
                    wait = min(30, 2**attempt)
                    log(f"WARN: Non-JSON 200 body on {url} (attempt {attempt}/{max_retries}). Sleeping {wait}s...")
                    time.sleep(wait)
                    continue

                self.consecutive_waf = 0
                os.makedirs(os.path.dirname(file_path), exist_ok=True)
                tmp_path = f"{file_path}.tmp"
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump(data, f)
                os.replace(tmp_path, file_path)

                self.downloaded += 1
                self.maybe_log_progress()
                time.sleep(self.delay)
                return data

            if resp.status_code in (403, 404):
                server = resp.headers.get("Server", "")
                body = resp.text[:400]
                is_s3_missing = (
                    resp.status_code == 404
                    or ("AmazonS3" in server and ("AccessDenied" in body or "NoSuchKey" in body))
                )
                if is_s3_missing:
                    self.consecutive_waf = 0
                    if kind in ("coc", "precinct"):
                        self.missing += 1
                        time.sleep(self.delay)
                        raise UnavailableResult()
                    if attempt < 3:
                        self.retried += 1
                        time.sleep(2)
                        continue
                    raise FatalScrapeError(f"Required {kind} missing ({resp.status_code}): {url}")

                # Likely CloudFront WAF block / throttle
                self.consecutive_waf += 1
                self.retried += 1
                log(
                    f"WARN: HTTP {resp.status_code} (Server={server or 'unknown'}, "
                    f"consecutive_waf={self.consecutive_waf}) on {url}"
                )
                if self.consecutive_waf >= 10:
                    raise FatalScrapeError(
                        f"CloudFront/WAF blocked 10 consecutive requests (HTTP {resp.status_code}). Last URL: {url}"
                    )
                time.sleep(min(60, 10 * attempt))
                continue

            if resp.status_code == 429 or resp.status_code >= 500:
                self.retried += 1
                wait = 30 if resp.status_code == 429 else min(60, 2**attempt)
                log(f"WARN: HTTP {resp.status_code} on {url} (attempt {attempt}/{max_retries}). Sleeping {wait}s...")
                time.sleep(wait)
                continue

            raise FatalScrapeError(f"Unexpected HTTP {resp.status_code} on {url}")

        raise FatalScrapeError(f"Exhausted {max_retries} retries on {url}")

    def download_contests(self, result_json: dict) -> None:
        contests = {r["cc"] for r in result_json.get("rs", []) if "cc" in r}
        for cc in contests:
            if cc in self.known_contests:
                continue
            contest_path = os.path.join(self.base_dir, "contests", f"{cc}.json")
            contest_url = f"{BASE_URL}/contests/{cc}.json"
            self.fetch_or_load(contest_path, contest_url, "contest")
            self.known_contests.add(cc)

    def download_node(self, node_dir: str, node_url: str) -> None:
        info_path = os.path.join(self.base_dir, "results", node_dir, "info.json")
        info_url = f"{BASE_URL}/regions/{node_url}"
        node_info = self.fetch_or_load(info_path, info_url, "info")

        can = node_info.get("can", "")
        rank = rank_of(can)
        node_name = node_info.get("rn", os.path.basename(node_dir) if node_dir else "")
        if rank == RANK["province"]:
            self.current_province = node_name

        if can == "Barangay":
            if rank <= self.max_rank:
                for precinct in node_info.get("pps", []):
                    precinct_path = os.path.join(self.base_dir, "results", node_dir, f"{precinct['ppcc']}.json")
                    precinct_url = f"{BASE_URL}/results/{precinct['vbs'][0]['url']}.json"
                    try:
                        res = self.fetch_or_load(precinct_path, precinct_url, "precinct")
                    except UnavailableResult:
                        continue
                    self.download_contests(res)
            return

        for coc in node_info.get("pps", []):
            coc_path = os.path.join(self.base_dir, "results", node_dir, "coc.json")
            coc_url = f"{BASE_URL}/results/{coc['vbs'][0]['url']}.json"
            try:
                res = self.fetch_or_load(coc_path, coc_url, "coc")
                self.download_contests(res)
            except UnavailableResult:
                pass

        if rank >= self.max_rank:
            return

        for child in node_info.get("srs", {}).values():
            child_dir = os.path.join(node_dir, child["rn"].replace("/", "_"))
            self.download_node(child_dir, f"{child['url']}.json")

    def crawl_all(self) -> None:
        root_path = os.path.join(self.base_dir, "results", "info.json")
        root = self.fetch_or_load(root_path, f"{BASE_URL}/regions/root.json", "info")
        regions = list(root.get("srs", {}).values())
        if not regions:
            raise FatalScrapeError("Root JSON returned zero regions.")

        log(f"[Phase 1/4] Root loaded: {len(regions)} regions to crawl (max_rank={MAX_RANK}, delay={self.delay}s)")
        for idx, child in enumerate(regions, 1):
            self.current_region = f"Region {idx}/{len(regions)}: {child['rn']}"
            self.current_province = ""
            dl_before = self.downloaded
            miss_before = self.missing
            t_reg = time.monotonic()
            log(f"Starting {self.current_region}...")

            child_dir = child["rn"].replace("/", "_")
            self.download_node(child_dir, f"{child['url']}.json")

            reg_sec = max(0.001, time.monotonic() - t_reg)
            total_sec = max(0.001, time.monotonic() - self.start_ts)
            dl_delta = self.downloaded - dl_before
            miss_delta = self.missing - miss_before
            rate = self.downloaded / total_sec
            msg = (
                f"Finished {self.current_region} in {fmt_duration(reg_sec)} | "
                f"+{dl_delta:,} files (+{miss_delta:,} missing ERs) | "
                f"total downloaded={self.downloaded:,} skipped={self.skipped:,} missing={self.missing:,} "
                f"rate={rate:.2f}/s elapsed={fmt_duration(total_sec)}"
            )
            log(msg)
            notify_discord(
                f"📊 **COMELEC Region {idx}/{len(regions)} Done** (`{child['rn']}`)\n"
                f"• Region time: `{fmt_duration(reg_sec)}` (`+{dl_delta:,}` files)\n"
                f"• Cumulative: `{self.downloaded:,}` downloaded, `{self.skipped:,}` cached, `{self.missing:,}` missing ERs\n"
                f"• Total elapsed: `{fmt_duration(total_sec)}` (`{rate:.2f}` req/s)"
            )
            self.last_discord_ts = time.monotonic()


def run_node_script(label: str, args: list[str]) -> None:
    tsx_bin = os.path.join(FRONTEND_DIR, "node_modules", ".bin", "tsx")
    cmd = [tsx_bin, *args]
    log(f"Running {label}: {' '.join(cmd)}")
    proc = subprocess.Popen(
        cmd,
        cwd=FRONTEND_DIR,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert proc.stdout is not None
    for line in proc.stdout:
        log(f"[{label}] {line.rstrip()}")
    rc = proc.wait()
    if rc != 0:
        raise FatalScrapeError(f"{label} failed with exit code {rc}")


def validate_csv() -> dict[str, int]:
    if not os.path.exists(CSV_PATH):
        raise FatalScrapeError(f"Expected CSV missing after map:comelec: {CSV_PATH}")

    counts = {"country": 0, "region": 0, "province": 0, "citymun": 0, "barangay": 0, "total": 0}
    has_country_row = False
    with open(CSV_PATH, "r", encoding="utf-8") as f:
        lines = [line for line in f if line.strip() and not line.lstrip().startswith("#")]

    if len(lines) < 2:
        raise FatalScrapeError("Generated CSV has no data rows.")

    reader = csv.DictReader(lines)
    fieldnames = reader.fieldnames or []
    cand_cols = [c for c in fieldnames if c not in ("psgc", "label")]
    if len(cand_cols) < 10:
        raise FatalScrapeError(f"Unexpected candidate columns ({len(cand_cols)}): {cand_cols}")

    cand_totals = {c: 0 for c in cand_cols}
    for row in reader:
        psgc = (row.get("psgc") or "").strip()
        if not psgc:
            continue
        counts["total"] += 1
        if psgc == "0000000000":
            counts["country"] += 1
            has_country_row = True
        elif psgc.endswith("00000000"):
            counts["region"] += 1
        elif psgc.endswith("00000"):
            counts["province"] += 1
        elif psgc.endswith("000"):
            counts["citymun"] += 1
        else:
            counts["barangay"] += 1

        for c in cand_cols:
            cand_totals[c] += int(float(row.get(c) or 0))

    if not has_country_row or counts["country"] != 1:
        raise FatalScrapeError(f"Safety check failed: country row invalid ({counts})")
    if counts["region"] < 18 or counts["province"] < 82 or counts["citymun"] < 1590:
        raise FatalScrapeError(f"Safety check failed: incomplete admin tiers ({counts})")
    if counts["barangay"] < MIN_BARANGAYS:
        raise FatalScrapeError(
            f"Safety check failed: barangay count {counts['barangay']:,} < threshold {MIN_BARANGAYS:,}. "
            f"Aborting BEFORE touching live Supabase!"
        )
    if any(v <= 0 for v in cand_totals.values()):
        raise FatalScrapeError(f"Safety check failed: zero-vote candidate detected: {cand_totals}")

    return counts


def query_supabase_count() -> str:
    env_path = os.path.join(FRONTEND_DIR, ".env")
    env: dict[str, str] = {}
    with open(env_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    url = env["VITE_SUPABASE_URL"].rstrip("/")
    key = env["SUPABASE_SERVICE_ROLE_KEY"]
    req = urllib.request.Request(
        f"{url}/rest/v1/custom_dataset_values?dataset_id=eq.elections-2022-president&select=psgc&limit=1",
        headers={"apikey": key, "Authorization": f"Bearer {key}", "Prefer": "count=exact"},
    )
    with urllib.request.urlopen(req, timeout=20) as r:
        return r.headers.get("Content-Range", "unknown")


def dir_size_human(path: str) -> str:
    res = subprocess.run(["du", "-sh", path], capture_output=True, text=True, check=False)
    if res.returncode == 0 and res.stdout.strip():
        return res.stdout.strip().split()[0]
    return "unknown"


def main() -> int:
    fresh = "--fresh" in sys.argv
    if fresh:
        if os.path.exists(DONE_STAMP):
            os.remove(DONE_STAMP)
        if os.path.exists(DATA_DIR):
            log(f"--fresh requested: removing {DATA_DIR}...")
            shutil.rmtree(DATA_DIR)
    elif os.path.exists(DONE_STAMP):
        log(f"Completion stamp {DONE_STAMP} already exists; nothing to do.")
        return 0

    if MAX_RANK not in RANK:
        raise FatalScrapeError(f"Invalid COMELEC_MAX_RANK: {MAX_RANK}")

    phase = "init"
    t0 = time.monotonic()
    try:
        log(f"=== COMELEC 2022 Full Sync Started (max_rank={MAX_RANK}, delay={DELAY_SEC}s) ===")
        notify_discord(
            f"🚀 **COMELEC 2022 Full Scrape Started** (`biem`)\n"
            f"• Target: `--max-rank {MAX_RANK}` | Delay: `{DELAY_SEC}s`\n"
            f"• Live site safety: Supabase upsert runs **only** after full scrape + row-count validation pass."
        )

        phase = "Phase 1/4 (Scrape)"
        scraper = ComelecScraper(DATA_DIR, DELAY_SEC, RANK[MAX_RANK])
        scraper.crawl_all()
        data_size = dir_size_human(DATA_DIR)
        log(
            f"[Phase 1/4] Scrape complete in {fmt_duration(time.monotonic() - t0)} "
            f"(downloaded={scraper.downloaded:,}, skipped={scraper.skipped:,}, "
            f"missing_ers={scraper.missing:,}, disk={data_size})"
        )

        phase = "Phase 2/4 (Map CSV)"
        log("[Phase 2/4] Mapping scraped JSONs to PSGC CSV...")
        notify_discord(
            f"🗺️ **COMELEC Scrape Finished — Mapping CSV** (`biem`)\n"
            f"• Downloaded: `{scraper.downloaded:,}` | Missing ERs: `{scraper.missing:,}` | Disk: `{data_size}`\n"
            f"• Running `map:comelec` + safety checks before touching Supabase..."
        )
        run_node_script("map:comelec", ["scripts/map-comelec-president.ts"])

        phase = "Phase 3/4 (Validate CSV)"
        log("[Phase 3/4] Validating generated CSV against live safety thresholds...")
        counts = validate_csv()
        unmatched_info = ""
        if os.path.exists(UNMATCHED_PATH):
            try:
                with open(UNMATCHED_PATH, "r", encoding="utf-8") as f:
                    u = json.load(f)
                unmatched_info = f" (unmatched={len(u):,})"
            except Exception:
                pass
        log(f"[Phase 3/4] Validation PASSED: {counts}{unmatched_info}")

        phase = "Phase 4/4 (Seed Supabase)"
        log("[Phase 4/4] Upserting validated rows into live Supabase...")
        run_node_script("seed:custom-elections", ["--env-file=.env", "scripts/seed-custom-elections.ts"])

        live_range = query_supabase_count()
        total_elapsed = fmt_duration(time.monotonic() - t0)
        log(f"SUCCESS! Live Supabase custom_dataset_values={live_range} | elapsed={total_elapsed}")

        with open(DONE_STAMP, "w", encoding="utf-8") as f:
            f.write(f"completed_at={datetime.now(timezone.utc).isoformat()}\ncounts={json.dumps(counts)}\n")

        notify_discord(
            f"✅ **COMELEC 2022 Full Sync Complete!** (`biem`)\n"
            f"• Total time: `{total_elapsed}` | Raw JSON disk: `{data_size}`\n"
            f"• Mapped CSV: `{counts['total']:,}` rows (`{counts['barangay']:,}` barangays, "
            f"`{counts['citymun']:,}` city/muns, `{counts['province']:,}` provinces, `{counts['region']:,}` regions)\n"
            f"• Live Supabase `custom_dataset_values`: `{live_range}`{unmatched_info}"
        )
        return 0
    except FatalScrapeError as exc:
        log(f"ERROR in {phase}: {exc}")
        notify_discord(
            f"❌ **COMELEC Sync Stopped ({phase})** (`biem`)\n"
            f"• Error: `{exc}`\n"
            f"• Live Supabase was **not** modified if this happened before Phase 4.\n"
            f"• Check logs: `ssh biem \"tail -n 40 ~/comelec_scrape.log\"`"
        )
        return 2
    except Exception as exc:
        log(f"FATAL UNEXPECTED ERROR in {phase}: {exc}")
        notify_discord(
            f"💥 **COMELEC Sync Crashed ({phase})** (`biem`)\n"
            f"• Error: `{exc}`\n"
            f"• Check logs: `ssh biem \"tail -n 40 ~/comelec_scrape.log\"`"
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
