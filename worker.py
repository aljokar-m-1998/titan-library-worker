"""Project Gutenberg -> M-hv1/Titan-Library, entirely on GitHub's runners.

Clean chapter text, structured metadata and the original cover image. No audio is
synthesized, uploaded or indexed: the EAD client narrates on device.

Vendored, not reinvented:
  commit accounting / rate window / backoff / rollback <- titan-learn-worker worker.py
  Gutenberg boilerplate split + chapteriser            <- Titan-Gateway api/library.py
  unicode repair                                       <- Titan-Gateway api/books.py
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import http.client
import inspect
import io
import json
import os
import re
import signal
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath

import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import CommitOperationAdd, HfApi, hf_hub_download
from huggingface_hub.errors import EntryNotFoundError, HfHubHTTPError

REPO = os.environ.get("HF_LIBRARY_DATASET_REPO", "M-hv1/Titan-Library")
REVISION = os.environ.get("HF_LIBRARY_DATASET_REVISION", "main")
CATALOG_URL = "https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv.gz"
CATALOG_CACHE_PATH = "_worker/pg_catalog.csv.gz"
CATALOG_CACHE_META_PATH = "_worker/pg_catalog_meta.json"
CATALOG_CACHE_MAX_AGE_SECONDS = 7 * 86400
GUTENDEX_CATALOG_URL = "https://gutendex.com/books?languages=en&mime_type=text%2Fplain"
UA = {"User-Agent": "TitanLibrary-CloudIngest/1.0 "
                    "(+https://github.com/aljokar-m-1998/titan-library-worker)"}
GUTENBERG_HOSTS = {"gutenberg.org", "www.gutenberg.org", "aleph.gutenberg.org"}
GUTENBERG_LICENSE_URL = "https://www.gutenberg.org/policy/license.html"
GUTENBERG_REDISTRIBUTION = (
    "Free to copy and redistribute at no cost, provided this notice and the full "
    "Project Gutenberg License stay attached to the copy (§1.E.1, §1.E.4). "
    "Project Gutenberg is a registered trademark: it may not be used when charging "
    "for an eBook except under the trademark license (§1.C, §1.E.8)."
)
RAW = "https://huggingface.co/datasets/{repo}/resolve/main/{path}"
LEGACY_ROOT = "books/gutendex"
ROOT_FILES = {"ledger.json", "catalog.parquet"}
LFS_SUFFIXES = (".jpg", ".jpeg", ".png", ".parquet", ".gz")
LFS_SIZE_THRESHOLD = 10 * 1024 * 1024  # HF Hub auto-stores >=10 MiB files in LFS/Xet

MAX_TEXT_BYTES = 8 * 1024 * 1024
MAX_COVER_BYTES = 2 * 1024 * 1024
MAX_CATALOG_BYTES = 64 * 1024 * 1024
MAX_TEXT_CHARS = 6_000_000
CHAPTER_TARGET = 24_000
MIN_CHAPTER_CHARS = 1_200
TOC_GAP_CHARS = 200
TOC_RUN = 4
CHAPTER_SANITY_CAP = 1200
MAX_ATTEMPTS = 4
MAX_RETRY_DELAY = 60.0
DIR_ENTRY_LIMIT = 10_000
RECOVER_LIMIT = 500  # orphan books one recovery commit may rebuild from the shelf

STATE_HOOK: dict = {}

# One clock for the whole run: a fetch that cannot finish before the deadline is
# abandoned instead of retrying past it, so a throttled source cannot eat the budget.
FETCH_DEADLINE = 0.0


def out_of_time() -> bool:
    return bool(FETCH_DEADLINE) and time.time() >= FETCH_DEADLINE


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def stamp() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())


def token() -> str:
    value = os.environ.get("HF_TOKEN", "").strip()
    if not value:
        raise SystemExit("HF_TOKEN is not set")
    return value


def hf_api() -> HfApi:
    return HfApi(token=token())


def read_file(api, path: str, required: bool = False) -> bytes | None:
    try:
        local = hf_hub_download(repo_id=REPO, repo_type="dataset", filename=path,
                                revision=REVISION, token=api.token)
        return Path(local).read_bytes()
    except EntryNotFoundError:
        if required:
            raise SystemExit(f"required file missing from the dataset: {path}")
        return None
    except HfHubHTTPError as error:
        status = getattr(getattr(error, "response", None), "status_code", 0)
        if status in (401, 403):
            raise SystemExit(f"HF_TOKEN cannot read {REPO}: HTTP {status}")
        if required:
            raise
        return None


def cdn_bytes(path: str) -> bytes | None:
    url = RAW.format(repo=REPO, path=path)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
            return r.read()
    except (urllib.error.URLError, OSError, TimeoutError):
        return None


def cdn_fetch(path: str, attempts: int = 4) -> tuple[bytes | None, str]:
    """A CDN read that says why it failed. cdn_bytes() swallows the status, which made
    994 refused reads look exactly like 994 absent files."""
    url = RAW.format(repo=REPO, path=path)
    last = "no attempt"
    for attempt in range(1, attempts + 1):
        if out_of_time():
            return None, "deadline"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA),
                                        timeout=120) as response:
                return response.read(), ""
        except urllib.error.HTTPError as error:
            last = f"HTTP {error.code}"
            if error.code == 404:
                return None, last
            if error.code not in (429, 500, 502, 503, 504):
                return None, last
            retry = (error.headers or {}).get("Retry-After") or ""
            delay = min(float(retry), 120) if retry.isdigit() else min(2 ** attempt, 30)
        except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError) as error:
            last = type(error).__name__
            delay = min(2 ** attempt, 30)
        if attempt < attempts:
            if FETCH_DEADLINE:
                delay = min(delay, max(0.0, FETCH_DEADLINE - time.time()))
            time.sleep(delay)
    return None, last


# ==============================================================
#   Commit accounting - vendored from titan-learn-worker
# ==============================================================
def api_headers(url: str | None = None) -> dict:
    """The hub's own accounting, read off a cheap response instead of guessed at."""
    wanted = ("ratelimit", "ratelimit-policy", "retry-after")
    try:
        request = urllib.request.Request(
            url or f"https://huggingface.co/api/datasets/{REPO}",
            headers={"Authorization": "Bearer " + token()})
        with urllib.request.urlopen(request, timeout=60) as response:
            return {k: v for k, v in response.headers.items()
                    if any(p in k.lower() for p in wanted)}
    except urllib.error.HTTPError as error:
        return {k: v for k, v in (error.headers or {}).items()
                if any(p in k.lower() for p in wanted)} or {"http_status": str(error.code)}
    except Exception as error:
        return {"probe_error": f"{type(error).__name__}: {str(error)[:80]}"}


def rate_state(headers: dict) -> dict:
    """Parse RateLimit `"api";r=988;t=277` plus the q/w window out of RateLimit-Policy."""
    state = {"remaining": None, "reset_in": None, "quota": None, "window": None}
    for part in (headers.get("RateLimit") or headers.get("ratelimit") or "").split(";"):
        part = part.strip().strip('"')
        if part.startswith("r="):
            state["remaining"] = int(part[2:])
        elif part.startswith("t="):
            state["reset_in"] = int(part[2:])
    policy = headers.get("RateLimit-Policy") or headers.get("ratelimit-policy") or ""
    quota = re.search(r"q=(\d+)", policy)
    window = re.search(r"w=(\d+)", policy)
    if quota:
        state["quota"] = int(quota.group(1))
    if window:
        state["window"] = int(window.group(1))
    retry = headers.get("Retry-After") or headers.get("retry-after")
    if retry:
        state["retry_after"] = int(retry)
    return state


class Budget:
    """Commit accounting measured from the dataset, never from an assumed HF number.

    The observed window is `q=1000; w=300` requests per 5 minutes; these caps are the
    operator's precaution: they stop before a limit is reached rather than discovering it.
    """

    def __init__(self, api, max_per_run: int, min_interval: float, min_remaining: int) -> None:
        self.api = api
        self.max_per_run = max_per_run
        self.min_interval = min_interval
        self.min_remaining = min_remaining
        self.used = 0
        self.headers: dict = {}
        self.state: dict = {}
        self.last_commit = 0.0
        self.files = 0
        self.bytes = 0
        self.last_checkpoint: dict = {}
        self.stop_reason = ""
        self.deadline = 0.0
        self.parked = False
        self.last_24h = 0

    def commits_last_24h(self) -> int:
        # Once parked, the report reuses the count taken before the marker commit:
        # the park promises the hub no further requests at all, reads included.
        if self.parked:
            return self.last_24h
        day_ago = time.time() - 86400
        count = 0
        for commit in self.api.list_repo_commits(REPO, repo_type="dataset", revision=REVISION):
            stamp_value = getattr(commit, "created_at", None)
            if stamp_value is None:
                continue
            created = (stamp_value.timestamp() if hasattr(stamp_value, "timestamp")
                       else float(stamp_value))
            if created >= day_ago:
                count += 1
            else:
                break
        self.last_24h = count
        return count

    def allow(self) -> str:
        if self.used >= self.max_per_run:
            return f"max_commits_per_run reached ({self.max_per_run})"
        if self.last_commit:
            wait = self.min_interval - (time.time() - self.last_commit)
            if wait > 0:
                time.sleep(wait)
        self.headers = api_headers()
        self.state = rate_state(self.headers)
        remaining = self.state.get("remaining")
        # A low window is not a refusal: wait it out inside this run and keep pumping
        # toward the commit cap. Only a refused commit parks the pipeline until tomorrow.
        while remaining is not None and remaining < self.min_remaining:
            reset = self.state.get("reset_in")
            pause = (reset if reset is not None else (self.state.get("window") or 300)) + 5
            if self.deadline and time.time() + pause > self.deadline:
                return (f"rate window low and no time left to wait: remaining={remaining} "
                        f"pause={pause}s deadline_in={int(self.deadline - time.time())}s")
            log(f"rate window low (remaining={remaining}); waiting {pause}s inside this run")
            time.sleep(pause)
            self.headers = api_headers()
            self.state = rate_state(self.headers)
            remaining = self.state.get("remaining")
        return ""

    def allow_ignoring_pacing(self) -> str:
        self.headers = api_headers()
        self.state = rate_state(self.headers)
        remaining = self.state.get("remaining")
        if remaining is not None and remaining < self.min_remaining:
            return (f"rate window low: remaining={remaining} "
                    f"reset_in={self.state.get('reset_in')}s of q={self.state.get('quota')}")
        return ""

    def record(self, files: int, uploaded_bytes: int, checkpoint: dict) -> None:
        self.used += 1
        self.files += files
        self.bytes += uploaded_bytes
        self.last_commit = time.time()
        self.last_checkpoint = checkpoint

    def report(self) -> dict:
        return {
            "generated_at": stamp(),
            "repo": REPO,
            "revision": REVISION,
            "commits_this_run": self.used,
            "commits_last_24h": self.commits_last_24h(),
            "cap_commits_per_run": self.max_per_run,
            "min_commit_interval_seconds": self.min_interval,
            "files_uploaded_this_run": self.files,
            "bytes_uploaded_this_run": self.bytes,
            "bytes_uploaded_this_run_mb": round(self.bytes / 1048576, 1),
            "last_rate_limit_headers": self.headers,
            "rate_window": self.state,
            "last_verified_checkpoint": self.last_checkpoint,
            "stopped_because": self.stop_reason,
            "hub_window_observed": "RateLimit-Policy q=1000 w=300 (requests per 5 min); "
                                   "these caps are precautionary, not a claimed HF limit",
        }


def looks_like_quota(message: str) -> bool:
    """Only the hub's own refusal words may turn a stop into a wait."""
    lowered = message.lower()
    return any(marker in lowered for marker in
               ("429", "rate limit", "rate-limit", "retry-after", "too many requests", "quota"))


def backoff_until(api) -> int:
    raw = read_file(api, "_worker/backoff.json")
    if not raw:
        return 0
    try:
        return int(json.loads(raw).get("not_before_epoch") or 0)
    except (json.JSONDecodeError, ValueError):
        return 0


def prime_last_commit(api, budget: Budget) -> dict:
    """Carry the previous run's verified expectations forward. A marker or a state flush
    written before this run's first commit must not erase what --verify-last reads."""
    raw = read_file(api, "_worker/library_checkpoint.json")
    if not raw:
        return {}
    try:
        last = json.loads(raw).get("last_commit") or {}
        expected = {p: tuple(v) for p, v in (last.get("expected") or {}).items()}
    except (json.JSONDecodeError, AttributeError, TypeError, ValueError):
        return {}
    if expected:
        budget.last_checkpoint = {"commit": last.get("commit", "")}
    return expected


def heal_stale_rows(api, index: dict) -> tuple[int, int]:
    """The last batch of every run is written into the index as uploaded_unverified:
    the correction only ever ships in the *next* commit, and the next run never re-checks
    books it did not build. Look those rows up on the shelf once and settle the ledger."""
    stale = [int(k) for k, row in index["books"].items()
             if row.get("status") == "uploaded_unverified"]
    if not stale:
        return 0, 0
    on_shelf = existing_books(api, stale)
    for gid in on_shelf:
        index["books"][str(gid)]["status"] = "verified_remote"
        index["books"][str(gid)]["verified_at"] = stamp()
    return len(on_shelf), len(stale) - len(on_shelf)


def save_backoff(api, budget: Budget) -> int:
    """A refused commit parks the pipeline until the next UTC midnight. Writing this
    marker is the one last request; nothing else is sent until the new day starts."""
    reset = budget.state.get("reset_in") or budget.state.get("retry_after") or 300
    now = int(time.time())
    next_utc_midnight = ((now // 86400) + 1) * 86400
    not_before = max(next_utc_midnight, now + reset + 60)
    payload = {
        "_worker/backoff.json": json.dumps({
            "since": stamp(),
            "not_before_epoch": not_before,
            "not_before_utc": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(not_before)),
            "wait_seconds": not_before - now,
            "reason": budget.stop_reason,
            "last_rate_limit_headers": budget.headers,
            "rate_window": budget.state,
        }, ensure_ascii=False, indent=1).encode("utf-8"),
        **state_files(STATE_HOOK["index"], STATE_HOOK["ledger"], budget, 0,
                      STATE_HOOK.get("expected") or {},
                      budget.last_checkpoint.get("commit", "")),
    }
    api.create_commit(REPO, [CommitOperationAdd(path_in_repo=k, path_or_fileobj=v)
                             for k, v in sorted(payload.items())],
                      commit_message="library: backoff marker (commit refused, parked until UTC midnight)",
                      repo_type="dataset", revision=REVISION)
    budget.parked = True
    return not_before


class Stopped(Exception):
    """The runner is about to end this job; the checkpoint is written before it does."""


def _on_signal(signum, frame):
    print(f"signal {signum}: flushing checkpoint before exit", file=sys.stderr, flush=True)
    if STATE_HOOK:
        try:
            publish_state(STATE_HOOK["api"], STATE_HOOK["index"], STATE_HOOK["ledger"],
                          STATE_HOOK["budget"])
        except Exception as error:
            print(f"checkpoint flush failed: {error}", file=sys.stderr, flush=True)
    raise SystemExit(128 + signum)


# ==============================================================
#   Text cleaning - vendored from Titan-Gateway api/library.py
# ==============================================================
_GUTENBERG_START = re.compile(
    r"^\*{3}\s*START OF (?:THE|THIS) PROJECT GUTENBERG EBOOK.*?\*{3}\s*$", re.I | re.M)
_GUTENBERG_END = re.compile(
    r"^\*{3}\s*END OF (?:THE|THIS) PROJECT GUTENBERG EBOOK.*?\*{3}\s*$", re.I | re.M)
_HEADING_NUMERAL = (r"(?:[0-9٠-٩]+|[ivxlcdm]+(?=[ \t.:—–)\-]|$)|"
                    r"(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|"
                    r"thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|"
                    r"thirty|forty|fifty|sixty|seventy|eighty|ninety|hundred|first|second|"
                    r"third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|last)(?![a-z]))")
_HEADING_TAIL = r"(?=[ \t]*(?:$|" + _HEADING_NUMERAL + r"|[.:—–)]))"
_HEADING_NUMBERED = re.compile(r"[A-Za-zÀ-ÿ]+[ \t]+" + _HEADING_NUMERAL, re.I)
_CHAPTER_HEADING = re.compile(
    r"^\s*((?:(?:chapter|book|part|volume|letter|cap[ií]tulo|kapitel)" + _HEADING_TAIL +
    r"|розділ|частина|الفصل|الباب)\b[^\n]{0,100})\s*$", re.I | re.M)

def _spans(*pairs: tuple[int, int]) -> str:
    """Character-class body from codepoints, so no invisible byte sits in the source."""
    return "".join(chr(a) if a == b else chr(a) + "-" + chr(b) for a, b in pairs)


def _cls(*pairs: tuple[int, int]) -> str:
    return "[" + _spans(*pairs) + "]"


_AR_MARKS = _cls((0x064B, 0x065F), (0x0670, 0x0670), (0x06D6, 0x06ED))
_INVISIBLE_RE = re.compile(_cls((0x200B, 0x200F), (0x202A, 0x202E),
                                (0x2060, 0x2069), (0xFEFF, 0xFEFF)))
_TATWEEL_RE = re.compile(chr(0x0640))
_PRESENT_FORMS_RE = re.compile(_cls((0xFB50, 0xFDFF), (0xFE70, 0xFEFF)))
_TORN_MARK_RE = re.compile(r"\s+(" + _AR_MARKS + ")")
_ORPHAN_MARK_RE = re.compile(
    r"(^|[^" + _spans((0x0621, 0x064A), (0x0671, 0x06D3), (0x064B, 0x065F),
                      (0x0670, 0x0670), (0x06D6, 0x06ED)) + "])" + _AR_MARKS + "+")
_SPACE_RUN_RE = re.compile("[ \t]{2,}")


def repair_text(text: str) -> str:
    text = _INVISIBLE_RE.sub("", text)
    text = _TATWEEL_RE.sub("", text)
    text = _PRESENT_FORMS_RE.sub(lambda m: unicodedata.normalize("NFKC", m.group(0)), text)
    text = _TORN_MARK_RE.sub(r"\1", text)
    text = _ORPHAN_MARK_RE.sub(r"\1", text)
    text = unicodedata.normalize("NFC", text)
    return _SPACE_RUN_RE.sub(" ", text)


def split_gutenberg(text: str) -> tuple[str, str]:
    """(the Project Gutenberg notice, the book itself). The notice is the license that
    §1.E.4 asks to travel with the copy, so it is stored as LICENSE.txt, not dropped."""
    text = text.replace("\r\n", "\n").replace("\r", "\n").lstrip(chr(0xFEFF))
    start = _GUTENBERG_START.search(text)
    head = text[:start.start()].strip() if start else ""
    body = text[start.end():] if start else text
    end = _GUTENBERG_END.search(body)
    tail = body[end.end():].strip() if end else ""
    if end:
        body = body[:end.start()]
    notice = "\n\n".join(part for part in (head, tail) if part)
    return notice, body.strip()


def split_long_text(text: str, target: int = CHAPTER_TARGET) -> list[str]:
    if len(text) <= target:
        return [text]
    parts: list[str] = []
    current = ""
    for paragraph in re.split(r"(\n\s*\n)", text):
        if current and len(current) + len(paragraph) > target:
            parts.append(current.strip())
            current = paragraph
        else:
            current += paragraph
        while len(current) > target * 2:
            cut = current.rfind("\n", 0, target)
            if cut < target // 2:
                cut = current.rfind(" ", 0, target)
            if cut < target // 2:
                cut = target
            parts.append(current[:cut].strip())
            current = current[cut:].lstrip()
    if current.strip():
        parts.append(current.strip())
    parts = [p for p in parts if p]
    if len(parts) > 1 and len(parts[-1]) < MIN_CHAPTER_CHARS:
        tail = parts.pop()
        parts[-1] = f"{parts[-1]}\n\n{tail}"
    return parts


def heading_matches(text: str) -> list:
    """Heading candidates minus the ones a wrapped prose sentence produced."""
    kept = []
    for match in _CHAPTER_HEADING.finditer(text):
        title = match.group(1)
        if title[:1].islower() and not _HEADING_NUMBERED.match(title):
            continue
        kept.append(match)
    return kept


def heading_sections(text: str) -> list[tuple[str, int, int]]:
    """Contiguous spans over the ORIGINAL text, so nothing is rewritten or dropped.
    A contents listing (a run of >= TOC_RUN headings with almost no text between them)
    is not structure: this is what produced 430 empty chapters in Les Miserables."""
    matches = heading_matches(text)
    if not matches:
        return [("", 0, len(text))]
    gaps = []
    for i, match in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        gaps.append(len(text[match.end():end].strip()))
    toc = [(i > 0 and gaps[i - 1] < TOC_GAP_CHARS) or gaps[i] < TOC_GAP_CHARS
           for i in range(len(matches))]
    kept = []
    i = 0
    while i < len(matches):
        if not toc[i]:
            kept.append(matches[i])
            i += 1
            continue
        j = i
        while j < len(matches) and toc[j]:
            j += 1
        if j - i < TOC_RUN:
            kept.extend(matches[i:j])
        i = j
    if not kept:
        return [("", 0, len(text))]
    spans: list[tuple[str, int, int]] = []
    if text[:kept[0].start()].strip():
        spans.append(("", 0, kept[0].start()))
    for i, match in enumerate(kept):
        end = kept[i + 1].start() if i + 1 < len(kept) else len(text)
        spans.append((" ".join(match.group(1).split())[:120], match.start(), end))
    return spans


def merge_short_spans(text: str, spans: list[tuple[str, int, int]]) -> list[tuple[str, int, int]]:
    merged: list[list] = []
    for title, start, end in spans:
        if merged and len(text[start:end].strip()) < MIN_CHAPTER_CHARS:
            merged[-1][2] = end
            continue
        merged.append([title, start, end])
    if len(merged) > 1 and len(text[merged[0][1]:merged[0][2]].strip()) < MIN_CHAPTER_CHARS:
        merged[1][1] = merged[0][1]
        merged[1][0] = merged[1][0] or merged[0][0]
        merged.pop(0)
    return [(title, start, end) for title, start, end in merged]


def chapterize(text: str) -> list[dict]:
    chapters: list[dict] = []
    for title, start, end in merge_short_spans(text, heading_sections(text)):
        parts = [p for p in split_long_text(text[start:end].strip()) if p.strip()]
        for part_index, chunk in enumerate(parts, start=1):
            number = len(chapters) + 1
            chapters.append({
                "chapter_number": number,
                "title": (title if len(parts) == 1 else
                          (f"{title} — {part_index}" if title else f"Part {part_index}"))
                         or f"Part {number}",
                "word_count": len(chunk.split()),
                "_text": chunk,
            })
    return chapters


# ==============================================================
#   Polite fetching - every byte of it on the runner
# ==============================================================
def is_gutenberg_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlparse(url)
        return parsed.scheme == "https" and parsed.hostname in GUTENBERG_HOSTS
    except ValueError:
        return False


_LAST_FETCH = 0.0


def polite_get(url: str, *, limit: int, interval: float, kind: str) -> dict:
    global _LAST_FETCH
    if not is_gutenberg_url(url):
        return {"status": "rejected", "error": "host outside Project Gutenberg"}
    last = "no attempt"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if out_of_time():
            return {"status": "deadline", "error": "run deadline reached"}
        delay = min(15.0 * (2 ** (attempt - 1)), MAX_RETRY_DELAY)
        wait = interval - (time.monotonic() - _LAST_FETCH)
        if wait > 0:
            time.sleep(wait)
        _LAST_FETCH = time.monotonic()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA),
                                        timeout=60) as response:
                final_url = response.geturl()
                try:
                    declared = int(response.headers.get("Content-Length") or 0)
                except ValueError:
                    declared = 0
                data = response.read(limit + 1)
            if not is_gutenberg_url(final_url):
                return {"status": "rejected", "error": "redirect outside Project Gutenberg"}
            if len(data) > limit:
                return {"status": "too_large", "error": f"over {limit} bytes"}
            if not data:
                last = "empty body"
            elif declared and declared != len(data):
                last = f"truncated {len(data)} of {declared}"
            else:
                return {"status": "ok", "data": data, "url": final_url, "bytes": len(data),
                        "sha256": hashlib.sha256(data).hexdigest()}
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return {"status": "missing", "error": "404"}
            last = f"HTTP {error.code}"
            if error.code not in (429, 500, 502, 503, 504):
                return {"status": "failed", "error": last}
            retry = (error.headers or {}).get("Retry-After") or ""
            if retry.isdigit():
                delay = min(max(float(retry), delay), MAX_RETRY_DELAY)
        except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError) as error:
            last = f"{type(error).__name__}: {error}"
        if attempt >= MAX_ATTEMPTS:
            log(f"{kind} {url} attempt {attempt}/{MAX_ATTEMPTS}: {last} - giving up")
            break
        if FETCH_DEADLINE:
            delay = min(delay, max(0.0, FETCH_DEADLINE - time.time()))
        log(f"{kind} {url} attempt {attempt}/{MAX_ATTEMPTS}: {last} - sleep {delay:.0f}s")
        if delay > 0:
            time.sleep(delay)
    return {"status": "failed", "error": last}


def catalog_row_ok(row: dict) -> bool:
    return ((row.get("Type") or "").strip().lower() == "text"
            and (row.get("Language") or "").strip().lower() == "en")


def split_list(value: str | None) -> list[str]:
    return [" ".join(part.split()) for part in (value or "").split(";") if part.strip()]


def parse_pg_catalog_gz(gz_bytes: bytes) -> tuple[list[dict], dict]:
    raw = gzip.decompress(gz_bytes)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    columns = reader.fieldnames or []
    missing = {"Text#", "Type", "Language", "Title", "Authors"} - set(columns)
    if missing:
        raise ValueError(f"catalog columns changed; missing {sorted(missing)} in {columns}")
    rows: list[dict] = []
    stats: Counter = Counter()
    for row in reader:
        stats["rows"] += 1
        if not catalog_row_ok(row):
            stats["filtered_out"] += 1
            continue
        try:
            gid = int((row.get("Text#") or "").strip())
        except ValueError:
            stats["bad_id"] += 1
            continue
        if gid <= 0:
            stats["bad_id"] += 1
            continue
        stats["english_text"] += 1
        rows.append({"id": gid, "title": " ".join((row.get("Title") or "").split()),
                     "author": " ".join((row.get("Authors") or "").split()),
                     "subjects": split_list(row.get("Subjects")),
                     "bookshelves": split_list(row.get("Bookshelves")),
                     "issued": (row.get("Issued") or "").strip()})
    rows.sort(key=lambda r: r["id"])
    stats["unique_ids"] = len({r["id"] for r in rows})
    return rows, {"columns": columns, **stats}


def _maybe_refresh_hf_catalog_cache(api, gz_bytes: bytes) -> bool:
    """Refresh _worker/pg_catalog.csv.gz on HF when absent or older than 7 days."""
    if api is None:
        return False
    meta_raw = read_file(api, CATALOG_CACHE_META_PATH)
    if meta_raw:
        try:
            meta = json.loads(meta_raw)
            age = time.time() - float(meta.get("fetched_at_epoch") or 0)
            if age < CATALOG_CACHE_MAX_AGE_SECONDS:
                return False
        except (json.JSONDecodeError, TypeError, ValueError):
            pass
    now_epoch = int(time.time())
    meta_bytes = json.dumps(
        {
            "fetched_at_epoch": now_epoch,
            "fetched_at": stamp(),
            "bytes": len(gz_bytes),
            "sha256": hashlib.sha256(gz_bytes).hexdigest(),
        },
        indent=1,
    ).encode("utf-8")
    try:
        api.create_commit(
            REPO,
            [
                CommitOperationAdd(path_in_repo=CATALOG_CACHE_PATH, path_or_fileobj=gz_bytes),
                CommitOperationAdd(path_in_repo=CATALOG_CACHE_META_PATH, path_or_fileobj=meta_bytes),
            ],
            commit_message="library: refresh cached pg_catalog.csv.gz",
            repo_type="dataset",
            revision=REVISION,
        )
        log(f"refreshed HF catalog cache ({len(gz_bytes)} bytes)")
        return True
    except Exception as error:
        log(f"WARN: failed to refresh HF catalog cache: {str(error)[:160]}")
        return False


def _load_gutendex_catalog_fallback(interval: float, *, max_pages: int = 15) -> list[dict]:
    """Paginate gutendex.com/books as a last-resort fallback when pg_catalog is unreachable."""
    rows: list[dict] = []
    seen: set[int] = set()
    next_url: str | None = GUTENDEX_CATALOG_URL
    pages = 0
    while next_url and pages < max_pages:
        if out_of_time():
            break
        data = None
        for attempt in range(1, 4):
            if out_of_time():
                break
            try:
                req = urllib.request.Request(next_url, headers=UA)
                with urllib.request.urlopen(req, timeout=30) as response:
                    data = json.loads(response.read().decode("utf-8"))
                break
            except Exception as error:
                if attempt >= 3:
                    log(f"gutendex fallback {next_url} failed: {error}")
                    break
                delay = min(15.0 * (2 ** (attempt - 1)), MAX_RETRY_DELAY)
                if FETCH_DEADLINE:
                    delay = min(delay, max(0.0, FETCH_DEADLINE - time.time()))
                if delay > 0:
                    time.sleep(delay)
        if not isinstance(data, dict):
            break
        pages += 1
        for book in data.get("results") or []:
            try:
                gid = int(book.get("id") or 0)
            except (TypeError, ValueError):
                continue
            if gid <= 0 or gid in seen:
                continue
            if (book.get("media_type") or "Text").lower() != "text":
                continue
            langs = [str(l).lower() for l in (book.get("languages") or [])]
            if langs and "en" not in langs:
                continue
            seen.add(gid)
            authors = [
                " ".join((a.get("name") or "").split())
                for a in (book.get("authors") or [])
                if isinstance(a, dict) and a.get("name")
            ]
            rows.append(
                {
                    "id": gid,
                    "title": " ".join((book.get("title") or "").split()),
                    "author": "; ".join(authors),
                    "subjects": [s for s in (book.get("subjects") or []) if isinstance(s, str)],
                    "bookshelves": [b for b in (book.get("bookshelves") or []) if isinstance(b, str)],
                    "issued": "",
                }
            )
        next_url = data.get("next")
        if next_url and interval > 0:
            time.sleep(min(interval, 1.0))
    rows.sort(key=lambda r: r["id"])
    return rows


def load_catalog(
    interval: float,
    *,
    api=None,
    allow_cache_refresh: bool = False,
) -> tuple[list[dict], dict]:
    result = polite_get(CATALOG_URL, limit=MAX_CATALOG_BYTES, interval=interval, kind="catalog")
    if result["status"] == "ok":
        try:
            rows, stats = parse_pg_catalog_gz(result["data"])
            if allow_cache_refresh and api is not None:
                _maybe_refresh_hf_catalog_cache(api, result["data"])
            return rows, {"source": "gutenberg_feed", **stats}
        except Exception as error:
            log(f"WARN: live pg_catalog parse failed ({type(error).__name__}: {error})")

    log(f"WARN: live pg_catalog unavailable ({result}); checking HF cache {CATALOG_CACHE_PATH}")
    cached = read_file(api, CATALOG_CACHE_PATH) if api is not None else cdn_bytes(CATALOG_CACHE_PATH)
    if cached:
        try:
            rows, stats = parse_pg_catalog_gz(cached)
            log(f"using HF cached pg_catalog.csv.gz ({len(rows)} English text rows)")
            return rows, {"source": "hf_cache", **stats}
        except Exception as error:
            log(f"WARN: HF cached pg_catalog invalid ({error})")

    log("WARN: HF catalog cache unavailable; falling back to gutendex.com/books")
    fallback_rows = _load_gutendex_catalog_fallback(interval)
    if fallback_rows:
        log(f"using gutendex.com/books fallback ({len(fallback_rows)} English text rows)")
        return fallback_rows, {
            "source": "gutendex_fallback",
            "english_text": len(fallback_rows),
            "unique_ids": len(fallback_rows),
        }

    log("WARN: all catalog sources unreachable after fast retries; exiting cleanly")
    return [], {
        "source": "unavailable",
        "error": result.get("error", "unreachable"),
        "english_text": 0,
        "unique_ids": 0,
    }


# ==============================================================
#   Paths, state and the structural guard
# ==============================================================
def book_folder(gid: int) -> str:
    return f"{LEGACY_ROOT}/{gid // 1000}/{gid}/en"


def misplaced(name: str) -> bool:
    """The hub caps a directory at 10000 entries. Books are bucketed by id//1000,
    state lives one level down, and only two index files may sit at the root."""
    parts = PurePosixPath(name).parts
    if parts[0] == "books":
        return (len(parts) not in (5, 6) or parts[1] != "gutendex"
                or parts[-2] != "en" or not parts[-1])
    if name in ROOT_FILES:
        return len(parts) != 1
    return parts[0] not in ("_worker", "reports") or len(parts) != 2


def dir_capacity(api, folders: list[str]) -> None:
    """Measure the two levels that can actually accumulate, before committing into them."""
    parents = {LEGACY_ROOT} | {str(PurePosixPath(f).parent.parent) for f in folders}
    for parent in sorted(parents):
        try:
            existing = {PurePosixPath(e.path).name for e in
                        api.list_repo_tree(REPO, path_in_repo=parent, repo_type="dataset",
                                           revision=REVISION)}
        except (EntryNotFoundError, HfHubHTTPError):
            existing = set()
        children = {PurePosixPath(f).parent.name for f in folders
                    if str(PurePosixPath(f).parent.parent) == parent}
        new = len(children - existing)
        if len(existing) + new > DIR_ENTRY_LIMIT:
            raise SystemExit(f"{parent} holds {len(existing)} entries and this commit adds "
                             f"{new}; the hub refuses a directory past {DIR_ENTRY_LIMIT}")


def load_state(api) -> dict:
    raw = read_file(api, "_worker/library_index.json")
    return json.loads(raw) if raw else {"books": {}}


def load_ledger(api) -> dict:
    raw = read_file(api, "ledger.json")
    return json.loads(raw) if raw else {"version": 1, "queue": []}


def ledger_ids(ledger: dict) -> set[int]:
    ids = set()
    for entry in ledger.get("queue", []):
        if entry.get("source") == "gutendex" and entry.get("language") == "en":
            try:
                ids.add(int(entry["external_id"]))
            except (KeyError, TypeError, ValueError):
                continue
    return ids


def existing_books(api, ids: list[int]) -> set[int]:
    """Probe BOTH shapes for every candidate, so a legacy book is never re-ingested
    into a bucket and a bucketed book is never mistaken for a legacy one."""
    paths: list[str] = []
    for gid in ids:
        paths.append(f"{LEGACY_ROOT}/{gid}/en/book.json")
        paths.append(f"{book_folder(gid)}/book.json")
    found: set[int] = set()
    for start in range(0, len(paths), 500):
        if start:
            time.sleep(0.5)
        for entry in api.get_paths_info(REPO, paths[start:start + 500], repo_type="dataset",
                                        revision=REVISION):
            parts = PurePosixPath(entry.path).parts
            if len(parts) >= 3 and parts[-3].isdigit():
                found.add(int(parts[-3]))
    return found


def shelf_book_folders(api) -> dict[int, str]:
    """Every book folder really on the shelf, in both shapes, from the hub's own tree.
    A bucket name can collide with a legacy book id (11 is both), so a folder holding
    'en' is a legacy book AND its digit children are still bucket books."""
    folders: dict[int, str] = {}
    for entry in api.list_repo_tree(REPO, path_in_repo=LEGACY_ROOT, repo_type="dataset",
                                    revision=REVISION):
        name = PurePosixPath(entry.path).name
        if not name.isdigit():
            continue
        child = f"{LEGACY_ROOT}/{name}"
        try:
            sub = list(api.list_repo_tree(REPO, path_in_repo=child, repo_type="dataset",
                                          revision=REVISION))
        except (EntryNotFoundError, HfHubHTTPError):
            continue
        if any(PurePosixPath(e.path).name == "en" for e in sub):
            folders[int(name)] = f"{child}/en"
        for e in sub:
            bid = PurePosixPath(e.path).name
            if bid.isdigit():
                folders[int(bid)] = f"{child}/{bid}/en"
    return folders


def backfill_legacy(api, index: dict, ledger: dict) -> int:
    """Index the books the gateway already stored, reading them from the dataset and
    never from Gutenberg, so catalog.parquet is complete and nothing is re-fetched."""
    added = 0
    for entry in ledger.get("queue", []):
        if entry.get("source") != "gutendex" or entry.get("language") != "en":
            continue
        gid = entry.get("external_id")
        if not isinstance(gid, int) or str(gid) in index["books"]:
            continue
        folder = f"{LEGACY_ROOT}/{gid}/en"
        data = cdn_bytes(f"{folder}/book.json")
        if data is None:
            continue
        try:
            book = json.loads(data)
        except json.JSONDecodeError:
            continue
        chapters = book.get("chapters") or []
        index["books"][str(gid)] = {
            "status": "verified_remote", "origin": "legacy_gateway", "folder": folder,
            "title": book.get("title") or entry.get("title") or "",
            "author": book.get("author") or "",
            "subjects": book.get("subjects") or [],
            "bookshelves": book.get("bookshelves") or [],
            "chapters": len(chapters),
            "words": sum(int(c.get("word_count") or 0) for c in chapters),
            "chars": int(book.get("char_count") or 0),
            "cover": bool(book.get("cover")), "cover_url": book.get("cover") or "",
            "audio_available": bool(book.get("audio_available")),
            "attempts": 1, "verified_at": stamp(),
        }
        added += 1
    if added:
        log(f"indexed {added} legacy gateway books from the dataset")
    return added


def book_row(item: dict, status: str) -> dict:
    return {"status": status, "origin": "catalog", "folder": item["folder"],
            "title": item["title"], "author": item["author"],
            "subjects": item["subjects"], "bookshelves": item["bookshelves"],
            "chapters": item["chapters"], "words": item["words"], "chars": item["chars"],
            "cover": item["cover"], "cover_url": item["cover_url"],
            "audio_available": False,
            "text_sha256": item["text_sha256"], "text_url": item["text_url"],
            "text_bytes": item["text_bytes"], "asset_bytes": item["asset_bytes"],
            "attempts": 1, "attempted_at": stamp()}


def build_book(row: dict, *, interval: float) -> dict:
    gid = row["id"]
    folder = book_folder(gid)
    key = f"gutendex-{gid}-en"
    text = None
    for name in (f"pg{gid}.txt.utf8", f"pg{gid}.txt"):
        got = polite_get(f"https://www.gutenberg.org/cache/epub/{gid}/{name}",
                         limit=MAX_TEXT_BYTES, interval=interval, kind="text")
        if got["status"] == "ok":
            text = got
            break
        if got["status"] == "deadline":
            return {"id": gid, "status": "deadline", "error": got["error"]}
        if got["status"] != "missing":
            return {"id": gid, "status": "failed", "error": got["error"]}
    if text is None:
        return {"id": gid, "status": "missing", "error": "no plain-text edition"}
    raw = None
    for encoding in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            raw = text["data"].decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    if raw is None:
        return {"id": gid, "status": "failed", "error": "undecodable text payload"}
    notice, body = split_gutenberg(raw)
    body = repair_text(body)
    if not body.strip():
        return {"id": gid, "status": "failed", "error": "empty after boilerplate strip"}
    if len(body) > MAX_TEXT_CHARS:
        return {"id": gid, "status": "too_large", "error": f"{len(body)} chars"}
    chapters = chapterize(body)
    if not chapters:
        return {"id": gid, "status": "failed", "error": "chapter split produced nothing"}
    if len(chapters) > CHAPTER_SANITY_CAP:
        return {"id": gid, "status": "failed", "error": f"{len(chapters)} chapters past cap"}

    cover = polite_get(f"https://www.gutenberg.org/cache/epub/{gid}/pg{gid}.cover.medium.jpg",
                       limit=MAX_COVER_BYTES, interval=interval, kind="cover")
    if cover["status"] == "deadline":
        return {"id": gid, "status": "deadline", "error": cover["error"]}
    cover_data = (cover["data"] if cover["status"] == "ok"
                  and cover["data"][:3] == b"\xff\xd8\xff" else None)

    files: dict[str, bytes] = {}
    stored: list[dict] = []
    chars = words = text_bytes = 0
    for chapter in chapters:
        number = chapter["chapter_number"]
        payload = chapter["_text"]
        data = payload.encode("utf-8")
        name = f"ch{number:03d}_en.txt"
        files[f"{folder}/{name}"] = data
        chars += len(payload)
        words += chapter["word_count"]
        text_bytes += len(data)
        stored.append({
            "chapter_number": number, "title": chapter["title"],
            "text_url": RAW.format(repo=REPO, path=f"{folder}/{name}"),
            "char_count": len(payload), "word_count": chapter["word_count"],
            "text_bytes": len(data),
            "audio_urls": {}, "karaoke_urls": {}, "audio_ready": False,
            "narrator_voice": "", "narrator_label": "",
            "dialogue_voice": "", "dialogue_label": "",
            "text_direction": "ltr", "audio_seconds": 0.0,
        })
    if cover_data:
        files[f"{folder}/cover.jpg"] = cover_data
    if notice:
        files[f"{folder}/LICENSE.txt"] = notice.encode("utf-8")
    cover_url = RAW.format(repo=REPO, path=f"{folder}/cover.jpg") if cover_data else ""
    licence_url = (RAW.format(repo=REPO, path=f"{folder}/LICENSE.txt") if notice
                   else GUTENBERG_LICENSE_URL)
    now = stamp()
    title = row.get("title") or ""
    author = row.get("author") or ""
    subjects = row.get("subjects") or []
    bookshelves = row.get("bookshelves") or []
    book = {
        "id": key, "key": key,
        "title": title, "title_ar": title, "title_en": title,
        "author": author,
        "language": "en", "text_direction": "ltr",
        "voice": "", "cast": [], "rate": "+0%",
        "owner_uid": "library",
        "created_at": now, "updated_at": now,
        "status": "complete",
        "source": "gutendex", "external_id": gid,
        "source_url": f"https://www.gutenberg.org/ebooks/{gid}",
        "provider": "Project Gutenberg",
        "cover": cover_url,
        "subjects": subjects, "bookshelves": bookshelves,
        "download_count": 0,
        "char_count": chars, "word_count": words,
        "audio_available": False, "published": True,
        "rights": {
            "basis": "public_domain", "jurisdiction": "US", "provider": "Project Gutenberg",
            "verified": True, "claim": "public_domain", "publishable": True,
            "statement_version": "1",
            "note": "Listed in Project Gutenberg's own catalog of US public-domain editions; "
                    "the verbatim notice and license travel beside the text as LICENSE.txt.",
            "license": "Project Gutenberg License", "license_url": licence_url,
            "redistribution": GUTENBERG_REDISTRIBUTION,
        },
        "chapters": stored,
    }
    files[f"{folder}/book.json"] = json.dumps(book, ensure_ascii=False).encode("utf-8")
    return {"id": gid, "status": "built", "files": files, "folder": folder,
            "chapters": len(stored), "chars": chars, "words": words,
            "cover": bool(cover_data), "cover_url": cover_url,
            "title": title, "author": author,
            "subjects": subjects, "bookshelves": bookshelves,
            "text_bytes": text_bytes,
            "asset_bytes": sum(len(d) for d in files.values()),
            "text_sha256": text["sha256"], "text_url": text["url"],
            "chapter_titles": [c["title"] for c in stored]}


def merge_ledger(ledger: dict, group: list[dict]) -> None:
    queue = ledger.setdefault("queue", [])
    positions = {entry.get("key"): i for i, entry in enumerate(queue)}
    rank = max((int(entry.get("rank") or 0) for entry in queue), default=0)
    for item in group:
        gid = item["id"]
        key = f"gutendex-{gid}-en"
        rank += 1
        entry = {
            "key": key, "source": "gutendex", "external_id": gid, "language": "en",
            "title": item["title"], "author": item["author"], "cover": item["cover_url"],
            "source_url": f"https://www.gutenberg.org/ebooks/{gid}",
            "download_count": 0, "stage": "ready", "status": "complete",
            "origin": "catalog", "rank": rank, "added_at": stamp(),
            "last_work_at": time.time(),
            "chapters": item["chapters"],
            # Narration is retired: for a catalog book this counts chapters a reader can open.
            "chapters_ready": item["chapters"], "chapters_failed": 0,
            "chars": item["chars"], "word_count": item["words"],
            "audio_seconds": 0.0, "estimated_audio_seconds": 0.0,
            "failures": {}, "turn": 0,
            "text_bytes": item["text_bytes"], "asset_bytes": item["asset_bytes"],
        }
        if key in positions:
            queue[positions[key]] = {**queue[positions[key]], **entry}
        else:
            queue.append(entry)
            positions[key] = len(queue) - 1
    ledger["updated_at"] = stamp()


CATALOG_SCHEMA = pa.schema([
    ("gutenberg_id", pa.int32()), ("key", pa.string()), ("title", pa.string()),
    ("author", pa.string()), ("language", pa.string()),
    ("subjects", pa.list_(pa.string())), ("bookshelves", pa.list_(pa.string())),
    ("chapter_count", pa.int32()), ("word_count", pa.int32()), ("char_count", pa.int32()),
    ("cover_path", pa.string()), ("book_path", pa.string()),
    ("audio_available", pa.bool_()), ("status", pa.string()), ("added_at", pa.string()),
])


def catalog_parquet(index: dict, ledger: dict) -> bytes:
    rows = []
    for entry in ledger.get("queue", []):
        if entry.get("source") != "gutendex":
            continue
        gid = entry.get("external_id")
        meta = index["books"].get(str(gid), {})
        rows.append({
            "gutenberg_id": int(gid or 0), "key": entry.get("key") or "",
            "title": entry.get("title") or "", "author": entry.get("author") or "",
            "language": entry.get("language") or "en",
            "subjects": meta.get("subjects") or [],
            "bookshelves": meta.get("bookshelves") or [],
            "chapter_count": int(entry.get("chapters") or 0),
            "word_count": int(meta.get("words") or entry.get("word_count") or 0),
            "char_count": int(entry.get("chars") or 0),
            "cover_path": meta.get("cover_url") or entry.get("cover") or "",
            "book_path": meta.get("folder") or "",
            "audio_available": bool(meta.get("audio_available", False)),
            "status": entry.get("status") or "", "added_at": entry.get("added_at") or "",
        })
    rows.sort(key=lambda r: r["gutenberg_id"])
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=CATALOG_SCHEMA), buffer, compression="zstd")
    return buffer.getvalue()


def state_files(index: dict, ledger: dict, budget: Budget, new_books: int,
                expected: dict, commit_url: str) -> dict[str, bytes]:
    checkpoint = {
        "saved_at": stamp(),
        "books_indexed": len(index["books"]),
        "by_status": dict(Counter(r.get("status", "?") for r in index["books"].values())),
        "new_books_in_this_commit": new_books,
        "last_commit": {"commit": commit_url, "expected": expected},
    }
    return {
        "_worker/library_index.json": json.dumps(index, ensure_ascii=False).encode("utf-8"),
        "_worker/library_checkpoint.json": json.dumps(checkpoint, ensure_ascii=False,
                                                      indent=1).encode("utf-8"),
        "reports/commit_budget.json": json.dumps(budget.report(), ensure_ascii=False,
                                                 indent=1).encode("utf-8"),
        "ledger.json": json.dumps(ledger, ensure_ascii=False).encode("utf-8"),
        "catalog.parquet": catalog_parquet(index, ledger),
    }


def publish_state(api, index: dict, ledger: dict, budget: Budget) -> None:
    payload = state_files(index, ledger, budget, 0, STATE_HOOK.get("expected") or {},
                          budget.last_checkpoint.get("commit", ""))
    api.create_commit(REPO, [CommitOperationAdd(path_in_repo=k, path_or_fileobj=v)
                             for k, v in sorted(payload.items())],
                      commit_message="library: resume state flush",
                      repo_type="dataset", revision=REVISION)


# ==============================================================
#   Remote verification - the repository is the only truth
# ==============================================================
def git_blob_sha1(data: bytes) -> str:
    return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()


def expectations(files: dict[str, bytes]) -> dict[str, tuple[str, str, int]]:
    """.txt/.json are plain git blobs under 10 MiB; >=10 MiB or .jpg/.parquet/.gz are LFS."""
    out = {}
    for path, data in files.items():
        if path.lower().endswith(LFS_SUFFIXES) or len(data) >= LFS_SIZE_THRESHOLD:
            out[path] = ("lfs", hashlib.sha256(data).hexdigest(), len(data))
        else:
            out[path] = ("blob", git_blob_sha1(data), len(data))
    return out


def remote_check(api, expected: dict[str, tuple[str, str, int]]) -> tuple[int, list[str]]:
    bad: list[str] = []
    refetch: list[str] = []
    paths = sorted(expected)
    for start in range(0, len(paths), 500):
        if start:
            time.sleep(0.5)
        chunk = paths[start:start + 500]
        seen = {entry.path: entry for entry in
                api.get_paths_info(REPO, chunk, expand=True, repo_type="dataset",
                                   revision=REVISION)}
        for path in chunk:
            mode, digest, size = expected[path]
            entry = seen.get(path)
            if entry is None:
                bad.append(f"{path}: missing")
                continue
            lfs = getattr(entry, "lfs", None)
            if mode == "lfs" or lfs is not None:
                actual = (getattr(lfs, "sha256", "") or "").lower()
                actual_size = int(getattr(lfs, "size", 0) or getattr(entry, "size", 0) or 0)
                if mode != "lfs":
                    # Remote stored a file expected as a plain git blob in LFS/Xet
                    # (e.g. legacy checkpoint entry or dynamic HF LFS rule): verify CDN bytes.
                    refetch.append(path)
                    continue
                if not actual:
                    refetch.append(path)   # Xet-backed: no LFS oid, compare the bytes
                    continue
            else:
                actual = (getattr(entry, "blob_id", "") or "").lower()
                actual_size = int(getattr(entry, "size", 0) or 0)
            if actual != digest or (actual_size and actual_size != size):
                bad.append(f"{path}: remote {actual or 'none'}/{actual_size} != {digest}/{size}")
    if refetch:
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda p: (p, cdn_bytes(p)), refetch))
        for path, data in results:
            mode, digest, size = expected[path]
            if data is None:
                bad.append(f"{path}: CDN bytes differ or are unreadable")
                continue
            computed = hashlib.sha256(data).hexdigest() if mode == "lfs" else git_blob_sha1(data)
            if computed != digest or len(data) != size:
                bad.append(f"{path}: CDN bytes differ or are unreadable")
    return len(paths) - len(bad), bad


def shelf_check(api, paths: list[str]) -> tuple[int, list[str], dict[str, int]]:
    """Prove the CDN serves the bytes the hub recorded, for files this run did not write.
    Comparing the hub's blob_id against itself would be vacuous: the digest is recomputed
    from the fetched bytes."""
    bad: list[str] = []
    sizes: dict[str, int] = {}
    info: dict[str, object] = {}
    for start in range(0, len(paths), 500):
        if start:
            time.sleep(0.5)
        for entry in api.get_paths_info(REPO, paths[start:start + 500], expand=True,
                                        repo_type="dataset", revision=REVISION):
            info[entry.path] = entry
    for path in paths:
        entry = info.get(path)
        if entry is None:
            bad.append(f"{path}: missing")
        else:
            sizes[path] = int(getattr(entry, "size", 0) or 0)
    with ThreadPoolExecutor(max_workers=8) as pool:
        fetched = list(pool.map(lambda p: (p, *cdn_fetch(p)), paths))
    for path, data, detail in fetched:
        entry = info.get(path)
        if entry is None:
            continue
        if data is None:
            bad.append(f"{path}: unreadable over the CDN ({detail})")
            continue
        lfs = getattr(entry, "lfs", None)
        if lfs is not None or path.lower().endswith(LFS_SUFFIXES):
            digest = (getattr(lfs, "sha256", "") or "").lower()
            if digest:
                if hashlib.sha256(data).hexdigest() != digest:
                    bad.append(f"{path}: CDN bytes differ from the recorded LFS oid")
            elif data[:3] != b"\xff\xd8\xff":
                bad.append(f"{path}: not a JPEG and no LFS oid to compare")
        elif git_blob_sha1(data) != (getattr(entry, "blob_id", "") or "").lower():
            bad.append(f"{path}: CDN bytes differ from the recorded blob id")
    return len(paths) - len(bad), bad, sizes


def verify_last(api) -> dict:
    raw = read_file(api, "_worker/library_checkpoint.json", required=True)
    checkpoint = json.loads(raw)
    last = checkpoint.get("last_commit") or {}
    expected = {p: tuple(v) for p, v in (last.get("expected") or {}).items()}
    if not expected:
        return {"refused": "checkpoint carries no last_commit expectations", "mismatches": 0}
    verified, bad = remote_check(api, expected)
    return {"checked": len(expected), "verified_remote": verified, "mismatches": len(bad),
            "mismatch_sample": bad[:20], "commit": last.get("commit", ""),
            "books_indexed": checkpoint.get("books_indexed"),
            "by_status": checkpoint.get("by_status")}


def recover_orphans(api, index: dict, ledger: dict, budget: Budget) -> dict:
    """A commit the hub accepted while answering 500 leaves books on the shelf that our
    rollback erased from the index, so the client never sees them. Rebuild their rows from
    their own book.json -- never from Gutenberg -- and publish them in one commit before
    any fetching starts, so a later stall cannot lose them again."""
    folders = shelf_book_folders(api)
    in_ledger = ledger_ids(ledger)
    in_index = {int(k) for k in index["books"]}
    missing = sorted(set(folders) - in_ledger - in_index)
    report = {"orphans_found": len(missing), "orphans_recovered": 0,
              "orphans_left": max(0, len(missing) - RECOVER_LIMIT),
              "half_present": sorted((in_ledger ^ in_index) & set(folders))[:20],
              "unreadable": [], "mismatches": []}
    if not missing:
        return report

    items: list[dict] = []
    paths: list[str] = []
    created: dict[int, str] = {}
    for gid in missing[:RECOVER_LIMIT]:
        folder = folders[gid]
        data = cdn_bytes(f"{folder}/book.json")
        if data is None:
            report["unreadable"].append(gid)
            continue
        try:
            book = json.loads(data)
        except json.JSONDecodeError:
            report["unreadable"].append(gid)
            continue
        chapters = book.get("chapters") or []
        if not chapters:
            report["unreadable"].append(gid)
            continue
        try:
            entries = list(api.list_repo_tree(REPO, path_in_repo=folder, repo_type="dataset",
                                              revision=REVISION))
        except (EntryNotFoundError, HfHubHTTPError):
            report["unreadable"].append(gid)
            continue
        present = {PurePosixPath(e.path).name for e in entries}
        wanted = [f"ch{int(c['chapter_number']):03d}_en.txt" for c in chapters] + ["book.json"]
        if any(name not in present for name in wanted):
            report["unreadable"].append(gid)
            continue
        items.append({"id": gid, "folder": folder,
                      "title": book.get("title") or "", "author": book.get("author") or "",
                      "subjects": book.get("subjects") or [],
                      "bookshelves": book.get("bookshelves") or [],
                      "chapters": len(chapters),
                      "words": int(book.get("word_count") or 0),
                      "chars": int(book.get("char_count") or 0),
                      "cover": bool(book.get("cover")), "cover_url": book.get("cover") or "",
                      "text_bytes": sum(int(c.get("text_bytes") or 0) for c in chapters),
                      "text_sha256": "", "text_url": ""})
        created[gid] = book.get("created_at") or ""
        paths.extend(f"{folder}/{name}" for name in sorted(present))

    verified, bad, sizes = shelf_check(api, paths)
    report["files_checked"] = len(paths)
    report["files_verified"] = verified
    if bad:
        report["mismatches"] = bad[:20]
        log(f"orphan recovery aborted: {len(bad)} of {len(paths)} shelf files failed "
            f"verification, nothing committed; first: {bad[:3]}")
        return report
    for item in items:
        item["asset_bytes"] = sum(sizes.get(p, 0) for p in paths
                                  if p.startswith(item["folder"] + "/"))

    saved_books = dict(index["books"])
    saved_queue = json.loads(json.dumps(ledger.get("queue", [])))
    saved_updated = ledger.get("updated_at")
    for item in items:
        row = book_row(item, "verified_remote")
        row["recovered"] = True
        row["recovered_at"] = stamp()
        row["verified_at"] = stamp()
        if created.get(item["id"]):
            row["first_created_at"] = created[item["id"]]
        index["books"][str(item["id"])] = row
    merge_ledger(ledger, items)
    by_key = {e.get("key"): e for e in ledger["queue"]}
    for item in items:
        entry = by_key.get(f"gutendex-{item['id']}-en")
        if entry is not None and created.get(item["id"]):
            entry["added_at"] = created[item["id"]]

    block = budget.allow()
    if block:
        budget.stop_reason = block
        report["commit_blocked"] = block
        log(f"orphan recovery could not commit: {block}")
        return report
    expected = expectations(
        {"ledger.json": json.dumps(ledger, ensure_ascii=False).encode("utf-8")})
    payload = state_files(index, ledger, budget, len(items), expected,
                          budget.last_checkpoint.get("commit", ""))
    expected["catalog.parquet"] = expectations(
        {"catalog.parquet": payload["catalog.parquet"]})["catalog.parquet"]
    offenders = sorted(name for name in payload if misplaced(name))
    if offenders:
        raise RuntimeError(f"recovery paths violate the sharding rule: {offenders[:5]}")
    try:
        commit = api.create_commit(
            REPO, [CommitOperationAdd(path_in_repo=k, path_or_fileobj=v)
                   for k, v in sorted(payload.items())],
            commit_message=(f"library: recover {len(items)} orphan books from the shelf "
                            f"+ ledger + catalog + resume state"),
            repo_type="dataset", revision=REVISION)
    except Exception as error:
        index["books"] = saved_books
        ledger["queue"] = saved_queue
        ledger["updated_at"] = saved_updated
        waited = looks_like_quota(str(error))
        report["refused"] = (f"recovery commit refused "
                             f"({'quota' if waited else type(error).__name__})")
        budget.stop_reason = f"{report['refused']}: {str(error)[:300]}"
        if waited:
            try:
                report["parked_until_epoch"] = save_backoff(api, budget)
            except Exception as marker_error:
                report["marker_write_failed"] = str(marker_error)[:300]
        return report
    commit_url = getattr(commit, "commit_url", "") or str(commit)[:80]
    budget.record(len(payload), sum(len(d) for d in payload.values()),
                  {"commit": commit_url, "books_indexed": len(index["books"]),
                   "orphans_recovered": len(items)})
    checked, mismatched = remote_check(api, expected)
    STATE_HOOK["expected"] = expected
    report.update({"orphans_recovered": len(items), "commit": commit_url,
                   "state_files_verified": checked, "state_mismatches": mismatched[:20]})
    if mismatched:
        budget.stop_reason = f"{len(mismatched)} recovery state files did not verify remotely"
    return report


# ==============================================================
#   The run
# ==============================================================
def run(args) -> dict:
    global FETCH_DEADLINE
    api = hf_api()
    until = backoff_until(api)
    if until and time.time() < until:
        return {"waiting_for_backoff": True, "seconds_left": int(until - time.time()),
                "not_before_epoch": until,
                "reason": "a previous run was rate limited; this run exits without touching the hub"}
    budget = Budget(api, args.max_commits_per_run, args.min_commit_interval, args.min_remaining)
    if args.reserve_minutes >= args.max_minutes:
        return {"refused": f"max_minutes {args.max_minutes} must exceed reserve_minutes "
                           f"{args.reserve_minutes}, otherwise no batch can start",
                "batches": [], "commit_budget": budget.report()}
    started = time.time()
    budget.deadline = started + (args.max_minutes - args.reserve_minutes) * 60
    FETCH_DEADLINE = budget.deadline
    carried = prime_last_commit(api, budget)
    index = load_state(api)
    ledger = load_ledger(api)
    STATE_HOOK.clear()
    STATE_HOOK.update({"api": api, "index": index, "ledger": ledger, "budget": budget,
                       "expected": carried})
    legacy = backfill_legacy(api, index, ledger)
    healed, still_stale = heal_stale_rows(api, index)
    if healed or still_stale:
        log(f"index self-heal: {healed} stale rows re-verified from the shelf, "
            f"{still_stale} still unverified")
    if args.dry_run:
        folders = shelf_book_folders(api)
        already = ledger_ids(ledger) | {int(k) for k in index["books"]}
        recovery = {"orphans_found": len(set(folders) - already), "orphans_recovered": 0,
                    "dry_run": True}
    else:
        recovery = recover_orphans(api, index, ledger, budget)
    if recovery.get("orphans_found"):
        log(f"orphan recovery: {recovery['orphans_recovered']}/{recovery['orphans_found']} "
            f"rebuilt from the shelf, {len(recovery.get('unreadable') or [])} unreadable")
    if recovery.get("refused"):
        return {"repo": REPO, "revision": REVISION, "orphan_recovery": recovery,
                "refused": recovery["refused"],
                "parked_until_epoch": recovery.get("parked_until_epoch", 0),
                "batches": [], "commit_budget": budget.report()}
    catalog, stats = load_catalog(
        args.fetch_interval,
        api=api,
        allow_cache_refresh=not args.dry_run,
    )
    if not catalog and stats.get("source") == "unavailable":
        return {"repo": REPO, "revision": REVISION, "catalog_unavailable": True,
                "catalog": stats, "legacy_backfilled": legacy, "orphan_recovery": recovery,
                "books_indexed": len(index["books"]), "batches": [],
                "commit_budget": budget.report(),
                "minutes": round((time.time() - started) / 60, 1)}
    known = {int(k) for k, v in index["books"].items() if v.get("status") == "verified_remote"}
    known |= ledger_ids(ledger)
    candidates = [row for row in catalog if row["id"] not in known]
    scan = candidates[:args.scan or args.batch_size * 40]
    present = existing_books(api, [row["id"] for row in scan])
    queue = [row for row in scan if row["id"] not in present]
    log(f"catalog {stats} | candidates {len(candidates)} | scanned {len(scan)} | "
        f"already present {len(present)} | queue {len(queue)}")

    if args.dry_run:
        samples = []
        for row in queue[:3]:
            try:
                item = build_book(row, interval=args.fetch_interval)
            except Exception as error:
                log(f"book {row.get('id')} dry-run error: {type(error).__name__}: {error}")
                item = {"id": row.get("id"), "status": "failed",
                        "error": f"{type(error).__name__}: {error}"}
            samples.append({"id": row["id"], "title": row["title"], "status": item["status"],
                            "chapters": item.get("chapters"), "words": item.get("words"),
                            "chars": item.get("chars"), "cover": item.get("cover"),
                            "files": len(item.get("files") or {}),
                            "folder": item.get("folder"),
                            "first_titles": (item.get("chapter_titles") or [])[:5],
                            "error": item.get("error")})
        return {"dry_run": True, "catalog": stats, "legacy_backfilled": legacy,
                "orphan_recovery": recovery,
                "books_indexed": len(index["books"]), "candidates": len(candidates),
                "scanned": len(scan), "already_present": sorted(present),
                "queue_head": [{"id": r["id"], "title": r["title"]} for r in queue[:10]],
                "samples": samples, "commit_budget": budget.report()}

    history: list[dict] = []
    cursor = 0
    carry: dict | None = None
    dirty = bool(legacy) or healed or bool(recovery.get("orphans_recovered"))
    refused = ""
    parked_until = 0
    last_batch_seconds = 0.0
    for batch_number in range(1, args.batches + 1):
        if ((time.time() - started) + last_batch_seconds + args.reserve_minutes * 60
                > args.max_minutes * 60):
            history.append({"batch": batch_number, "skipped": "safety margin before the deadline",
                            "elapsed_minutes": round((time.time() - started) / 60, 1),
                            "last_batch_minutes": round(last_batch_seconds / 60, 1)})
            break
        batch_start = time.time()
        batch_deadline = batch_start + args.batch_minutes * 60
        built: list[dict] = []
        files: dict[str, bytes] = {}
        failures: list[dict] = []
        while len(built) < args.batch_size and (carry is not None or cursor < len(queue)):
            if out_of_time() or time.time() >= batch_deadline:
                break
            if carry is not None:
                item, carry = carry, None
            else:
                row = queue[cursor]
                cursor += 1
                try:
                    item = build_book(row, interval=args.fetch_interval)
                except Exception as error:
                    err = f"{type(error).__name__}: {error}"
                    log(f"book {row.get('id')} unexpected error ({err}) - skipping")
                    item = {"id": row["id"], "status": "failed", "error": err}
            if item["status"] == "deadline":
                break
            if item["status"] != "built":
                gid = str(item["id"])
                log(f"book {gid} skipped ({item['status']}): {item.get('error', '')}")
                previous = index["books"].get(gid, {})
                attempts = int(previous.get("attempts", 0)) + 1
                index["books"][gid] = {
                    "status": "failed" if attempts >= MAX_ATTEMPTS else item["status"],
                    "error": str(item.get("error", ""))[:200], "attempts": attempts,
                    "attempted_at": stamp(), "title": previous.get("title", ""),
                }
                failures.append({"id": item["id"], "status": item["status"],
                                 "error": item.get("error")})
                dirty = True
                continue
            if files and len(files) + len(item["files"]) > args.commit_files:
                carry = item          # already downloaded; the next commit takes it
                break
            built.append(item)
            files.update(item["files"])
        if not built:
            history.append({"batch": batch_number, "drained": cursor >= len(queue) and carry is None,
                            "books_fetched": 0, "failures": failures[:10],
                            "stopped_because_batch": "run deadline" if out_of_time()
                            else ("batch-minutes cap" if time.time() >= batch_deadline
                                  else "queue drained")})
            break

        block = budget.allow()
        if block:
            budget.stop_reason = block
            history.append({"batch": batch_number, "books_fetched": len(built),
                            "commit_blocked": block})
            dirty = False
            break

        saved_books = {str(i["id"]): index["books"].get(str(i["id"])) for i in built}
        saved_queue = json.loads(json.dumps(ledger.get("queue", [])))
        saved_updated = ledger.get("updated_at")
        for item in built:
            index["books"][str(item["id"])] = book_row(item, "uploaded_unverified")
        merge_ledger(ledger, built)
        expected = expectations({**files,
                                 "ledger.json": json.dumps(ledger, ensure_ascii=False).encode("utf-8")})
        payload = {**files, **state_files(index, ledger, budget, len(built), expected,
                                          budget.last_checkpoint.get("commit", ""))}
        expected["catalog.parquet"] = expectations(
            {"catalog.parquet": payload["catalog.parquet"]})["catalog.parquet"]
        offenders = sorted(name for name in payload if misplaced(name))
        if offenders:
            raise RuntimeError(f"staged paths violate the sharding rule; offenders: {offenders[:5]}")
        dir_capacity(api, [item["folder"] for item in built])
        try:
            commit = api.create_commit(
                REPO,
                [CommitOperationAdd(path_in_repo=name, path_or_fileobj=data)
                 for name, data in sorted(payload.items())],
                commit_message=(f"library: {len(built)} books, {len(files)} text/cover files "
                                f"+ ledger + catalog + resume state (batch {batch_number})"),
                repo_type="dataset", revision=REVISION)
        except Exception as error:
            for gid, previous in saved_books.items():
                if previous is None:
                    index["books"].pop(gid, None)
                else:
                    index["books"][gid] = previous
            ledger["queue"] = saved_queue
            ledger["updated_at"] = saved_updated
            waited = looks_like_quota(str(error))
            refused = f"commit refused by the hub ({'quota' if waited else type(error).__name__})"
            budget.stop_reason = f"{refused}: {str(error)[:300]}"
            history.append({"batch": batch_number, "refused": refused, "error": str(error)[:500],
                            "rate_window": budget.state, "rolled_back_books": len(built)})
            if waited:
                try:
                    parked_until = save_backoff(api, budget)
                    history[-1]["parked_until_epoch"] = parked_until
                    history[-1]["parked_until_utc"] = time.strftime(
                        "%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(parked_until))
                except Exception as marker_error:
                    history[-1]["marker_write_failed"] = str(marker_error)[:300]
                    budget.stop_reason += f" | marker_write_failed: {str(marker_error)[:200]}"
                dirty = False
            log(budget.stop_reason)
            break

        commit_url = getattr(commit, "commit_url", "") or str(commit)[:80]
        budget.record(len(payload), sum(len(d) for d in files.values()),
                      {"commit": commit_url, "books_indexed": len(index["books"]),
                       "queue_remaining": len(queue) - cursor})
        verified, bad = remote_check(api, expected)
        for item in built:
            row = index["books"][str(item["id"])]
            problems = [b for b in bad if b.startswith(item["folder"] + "/")]
            if problems:
                row["status"] = "failed"
                row["error"] = "; ".join(problems)[:300]
                row["attempts"] = MAX_ATTEMPTS
            else:
                row["status"] = "verified_remote"
                row["verified_at"] = stamp()
        STATE_HOOK["expected"] = expected
        dirty = True
        last_batch_seconds = time.time() - batch_start
        history.append({"batch": batch_number, "books_committed": len(built),
                        "books_failed": len(failures), "failures": failures[:10],
                        "files_committed": len(payload), "verified_remote": verified,
                        "mismatches": len(bad), "mismatch_sample": bad[:5],
                        "commit": commit_url, "commits_used": budget.used,
                        "commits_last_24h": budget.commits_last_24h(),
                        "rate_remaining": budget.state.get("remaining"),
                        "queue_remaining": len(queue) - cursor,
                        "minutes": round(last_batch_seconds / 60, 1),
                        "cut_short": out_of_time() or time.time() >= batch_deadline})
        log(f"batch {batch_number}: {len(built)} books, {verified} files verified, "
            f"{len(bad)} mismatches, {len(queue) - cursor} left in queue")
        if bad:
            refused = f"{len(bad)} committed files did not verify remotely"
            budget.stop_reason = refused
            break
        if cursor >= len(queue) and carry is None:
            history.append({"batch": batch_number, "drained": True})
            break

    if not budget.stop_reason:
        budget.stop_reason = budget.allow_ignoring_pacing() or "queue or batch budget exhausted"
    if dirty and budget.used < budget.max_per_run and not budget.allow_ignoring_pacing():
        try:
            publish_state(api, index, ledger, budget)
        except Exception as error:
            log(f"final state publish failed: {error}")
    return {"repo": REPO, "revision": REVISION, "catalog": stats,
            "legacy_backfilled": legacy, "orphan_recovery": recovery,
            "books_indexed": len(index["books"]),
            "index_self_healed": healed, "index_still_unverified": still_stale,
            "by_status": dict(Counter(r.get("status", "?") for r in index["books"].values())),
            "candidates": len(candidates), "queue_scanned": len(queue),
            "batches": history, "refused": refused, "parked_until_epoch": parked_until,
            "deadline_utc": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(FETCH_DEADLINE)),
            "commit_budget": budget.report(),
            "minutes": round((time.time() - started) / 60, 1)}


# ==============================================================
#   Self-test - a positive control that needs no network
# ==============================================================
FRONT_MATTER = (
    "TEST BOOK\r\n\r\nby A. Author\r\n\r\nPREFACE\r\n\r\n"
    "This preface stands between the contents listing and the first real chapter, "
    "as it does in a printed Gutenberg edition. It is deliberately longer than the "
    "TOC gap threshold so the contents run and the first chapter heading are "
    "distinguishable to the gap heuristic.\r\n\r\n"
)

FIXTURE = (
    "The Project Gutenberg eBook of Test Book\r\n\r\n"
    "This eBook is for the use of anyone anywhere in the United States and most\r\n"
    "other parts of the world at no cost and with almost no restrictions\r\n"
    "whatsoever. You may copy it, give it away or re-use it under the terms of\r\n"
    "the Project Gutenberg License included with this eBook or online at\r\n"
    "www.gutenberg.org. If you are not located in the United States, you will\r\n"
    "have to check the laws of the country where you are located before using\r\n"
    "this eBook.\r\n\r\n"
    "*** START OF THE PROJECT GUTENBERG EBOOK TEST BOOK ***\r\n\r\n"
    "CHAPTER I\r\nCHAPTER II\r\nCHAPTER III\r\nCHAPTER IV\r\n\r\n"
    + FRONT_MATTER +
    "CHAPTER I\r\n\r\n" + ("First chapter prose sentence. " * 120) + "\r\n\r\n"
    "CHAPTER II\r\n\r\n" + ("Second chapter prose sentence. " * 120) + "\r\n\r\n"
    "CHAPTER III\r\n\r\n" + ("Third chapter prose sentence. " * 120) + "\r\n\r\n"
    "*** END OF THE PROJECT GUTENBERG EBOOK TEST BOOK ***\r\n\r\n"
    "Updated editions will replace the previous one--the old editions will be\r\n"
    "renamed. Creating the works from print editions not protected by U.S.\r\n"
    "copyright law means that no one owns a United States copyright in these\r\n"
    "works, so the Foundation (and you!) can copy and distribute it in the\r\n"
    "United States without permission and without paying copyright royalties.\r\n"
)


def selftest() -> int:
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        print(f"{'PASS' if condition else 'FAIL'} {name} {detail}", flush=True)
        if not condition:
            failures.append(name)

    notice, body = split_gutenberg(FIXTURE)
    check("license kept in the notice", "Project Gutenberg License" in notice)
    check("body has no START marker", "*** START" not in body)
    check("body has no END marker", "*** END" not in body)
    check("CRLF normalised", "\r" not in body)
    chapters = chapterize(body)
    check("contents listing is not chapters", len(chapters) == 3, f"got {len(chapters)}")
    check("real headings survive",
          [c["title"] for c in chapters] == ["CHAPTER I", "CHAPTER II", "CHAPTER III"],
          str([c["title"] for c in chapters]))
    check("every chapter has words", all(c["word_count"] > 0 for c in chapters))
    check("no chapter below the floor",
          all(len(c["_text"]) >= MIN_CHAPTER_CHARS for c in chapters))

    def squashed(value: str) -> str:
        return re.sub(r"\s+", "", value)

    check("chapter spans are lossless",
          squashed("".join(c["_text"] for c in chapters)) == squashed(body))
    # Very short front matter lets the contents run absorb the first real heading, so
    # its title degrades to "Part 1". Not one character of the book may be lost anyway.
    _, tiny_body = split_gutenberg(FIXTURE.replace(FRONT_MATTER, "A dedication line.\r\n\r\n"))
    tiny = chapterize(tiny_body)
    check("short front matter still loses no text",
          squashed("".join(c["_text"] for c in tiny)) == squashed(tiny_body),
          f"{len(tiny)} chapters, first title {tiny[0]['title']!r}")
    check("zero-width damage removed",
          repair_text("a" + chr(0x200B) + "b" + chr(0xFEFF) + "c") == "abc")
    check("invisible class covers its codepoints",
          all(_INVISIBLE_RE.search(chr(c)) for c in (0x200B, 0x200F, 0x202A, 0x202E,
                                                     0x2060, 0x2069, 0xFEFF)))
    check("tatweel and presentation forms matched",
          bool(_TATWEEL_RE.search(chr(0x0640))) and bool(_PRESENT_FORMS_RE.search(chr(0xFB50))))
    check("orphan mark stripped between latin letters",
          repair_text("b" + chr(0x064B) + "c") == "bc")
    check("mark attached to an arabic letter is kept",
          repair_text(chr(0x0643) + chr(0x064B)) == chr(0x0643) + chr(0x064B))
    check("torn mark reattached to its arabic letter",
          repair_text(chr(0x0643) + " " + chr(0x064B)) == chr(0x0643) + chr(0x064B))
    check("git blob sha1 vector",
          git_blob_sha1(b"hello") == "b6fc4c620b67d95f953a5c1c1230aaab5db5a1b0")
    check("sharded path accepted", not misplaced("books/gutendex/76/76000/en/ch001_en.txt"))
    check("legacy path accepted", not misplaced("books/gutendex/100/en/book.json"))
    check("flat book path rejected", misplaced("books/gutendex/ch001_en.txt"))
    check("state one level down", not misplaced("_worker/library_index.json"))
    check("nested state rejected", misplaced("_worker/sub/library_index.json"))
    check("root index allowed", not misplaced("catalog.parquet"))
    check("stray root file rejected", misplaced("notes.txt"))
    check("bucket arithmetic", book_folder(76000) == "books/gutendex/76/76000/en")
    check("filter is strict english text",
          catalog_row_ok({"Type": "Text", "Language": "en"})
          and not catalog_row_ok({"Type": "Text", "Language": "en; fr"})
          and not catalog_row_ok({"Type": "Sound", "Language": "en"}))
    check("subject list split and embedded CRLF collapsed",
          split_list("A\r\nB; C ;") == ["A B", "C"])

    # A state flush must rewrite ledger.json byte-for-byte as the batch committed it,
    # otherwise --verify-last compares the repo against a stale expectation and fails
    # a run whose books are all intact.
    class _Budget:
        def report(self):
            return {}

    probe = {"version": 1, "queue": [], "updated_at": ""}
    merge_ledger(probe, [{"id": 1, "title": "T", "author": "A", "cover_url": "",
                          "chapters": 1, "chars": 10, "words": 2,
                          "text_bytes": 10, "asset_bytes": 20}])
    committed = expectations(
        {"ledger.json": json.dumps(probe, ensure_ascii=False).encode("utf-8")})
    # Advance the clock deterministically: a flush that re-stamps the ledger would
    # otherwise look identical whenever both calls land in the same second.
    real_stamp = globals()["stamp"]
    globals()["stamp"] = lambda: "1999-01-01T00:00:00+00:00"
    try:
        flushed = state_files({"books": {}}, probe, _Budget(), 1, committed, "")
    finally:
        globals()["stamp"] = real_stamp
    check("state flush rewrites the committed ledger byte-for-byte",
          git_blob_sha1(flushed["ledger.json"]) == committed["ledger.json"][1])

    # A refused commit parks the pipeline until the next UTC midnight; a run that starts
    # before then must exit without sending one request. Both halves are proved here with
    # a stub api and a frozen clock, so the check needs no network.
    class _Api:
        def __init__(self):
            self.commits = []
            self.reads = 0

        def list_repo_commits(self, *a, **k):
            self.reads += 1
            return iter(())

        def create_commit(self, repo, operations, **k):
            self.commits.append({op.path_in_repo: op.path_or_fileobj for op in operations})
            return "stub-commit"

    class _Proceeded(Exception):
        pass

    class _BudgetProbe:
        def __init__(self, *a, **k):
            raise _Proceeded()

    fake = _Api()
    parked = Budget(fake, 500, 0.0, 150)
    parked.state = {"remaining": 12, "reset_in": 45}
    parked.stop_reason = "commit refused by the hub (quota): 429"
    hook = dict(STATE_HOOK)
    STATE_HOOK.clear()
    STATE_HOOK.update({"index": {"books": {}}, "ledger": {"version": 1, "queue": []},
                       "budget": parked, "expected": {}})
    real_time, real_sleep = time.time, time.sleep
    real_api, real_read, real_budget = hf_api, read_file, Budget
    real_headers = api_headers
    frozen = 1_800_000_000                     # mid-day, so midnight beats reset+60
    midnight = ((frozen // 86400) + 1) * 86400
    try:
        time.time = lambda: float(frozen)
        epoch = save_backoff(fake, parked)
        marker = json.loads(fake.commits[-1]["_worker/backoff.json"])
        check("a refused commit parks until the next UTC midnight",
              epoch == midnight and marker["not_before_epoch"] == midnight
              and midnight % 86400 == 0, f"epoch={epoch} midnight={midnight}")
        reads_before = fake.reads
        parked.report()
        check("the report after a park sends no further request",
              fake.reads == reads_before, f"extra_reads={fake.reads - reads_before}")

        sent = len(fake.commits)
        globals()["hf_api"] = lambda: fake
        globals()["read_file"] = lambda api, path, required=False: (
            json.dumps({"not_before_epoch": epoch}).encode() if path == "_worker/backoff.json"
            else None)
        globals()["Budget"] = _BudgetProbe
        probe_args = argparse.Namespace(max_commits_per_run=500, min_commit_interval=5.0,
                                        min_remaining=150)
        time.time = lambda: float(epoch - 60)
        before = run(probe_args)
        check("a run before the marker exits at once and sends nothing",
              before.get("waiting_for_backoff") is True and len(fake.commits) == sent,
              f"requests={len(fake.commits) - sent}")
        time.time = lambda: float(epoch + 1)
        try:
            run(probe_args)
            proceeded = False
        except _Proceeded:
            proceeded = True
        check("a run after the marker proceeds, so the gate is time-sensitive", proceeded)
        globals()["Budget"] = real_budget

        # A refusal on the very first batch must not erase the checkpoint the previous
        # run verified, or --verify-last goes red on a park that is meant to be green.
        previous = {"last_commit": {"commit": "https://hub/previous",
                                    "expected": {"ledger.json": ["blob", "abc123", 12]}}}
        globals()["read_file"] = lambda api, path, required=False: (
            json.dumps(previous).encode() if path == "_worker/library_checkpoint.json" else None)
        heir = real_budget(fake, 500, 0.0, 150)
        carried = prime_last_commit(fake, heir)
        check("a run carries the previous verified expectations forward",
              carried == {"ledger.json": ("blob", "abc123", 12)}
              and heir.last_checkpoint.get("commit") == "https://hub/previous",
              f"carried={len(carried)}")
        STATE_HOOK["expected"] = carried
        save_backoff(fake, heir)
        written = json.loads(fake.commits[-1]["_worker/library_checkpoint.json"])
        check("the marker commit keeps the previous checkpoint verifiable",
              written["last_commit"] == previous["last_commit"],
              f"last_commit={written['last_commit']}")
        check("run() wires its startup helpers, not just defines them",
              {"prime_last_commit", "heal_stale_rows"} <= set(run.__code__.co_names))

        # The bookkeeping lag is proved and repaired in-memory: a stale row whose files are
        # on the shelf becomes verified_remote; one whose files are not stays as it was.
        stale_index = {"books": {"357": {"status": "uploaded_unverified",
                                         "folder": "books/gutendex/0/357/en"},
                                 "999": {"status": "uploaded_unverified",
                                         "folder": "books/gutendex/0/999/en"}}}
        real_existing = globals()["existing_books"]
        globals()["existing_books"] = lambda api, ids: {357}
        try:
            healed_now, left = heal_stale_rows(fake, stale_index)
        finally:
            globals()["existing_books"] = real_existing
        check("a stale row whose files are on the shelf is settled",
              healed_now == 1 and left == 1
              and stale_index["books"]["357"]["status"] == "verified_remote"
              and bool(stale_index["books"]["357"].get("verified_at"))
              and stale_index["books"]["999"]["status"] == "uploaded_unverified",
              f"healed={healed_now} left={left}")
        check("an index with no stale rows costs no lookup",
              heal_stale_rows(fake, {"books": {"1": {"status": "verified_remote"}}}) == (0, 0))

        # A throttled source must not eat the run: one shared clock aborts fetches and cuts
        # batches, and a deadline abort never becomes a failed attempt in the index.
        real_urlopen = urllib.request.urlopen
        real_polite = globals()["polite_get"]
        real_deadline = globals()["FETCH_DEADLINE"]
        clock = [1_000_000.0]
        calls: list[str] = []
        fetch_sleeps: list[float] = []

        class _Resp:
            def __init__(self, data):
                self._data = data
                self.headers = {}

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def geturl(self):
                return "https://www.gutenberg.org/cache/epub/1/pg1.txt.utf8"

            def read(self, n=-1):
                return self._data

        def fake_urlopen(req, timeout=None):
            calls.append(req.full_url)
            return _Resp(b"hello body")

        def refuse_urlopen(req, timeout=None):
            calls.append(req.full_url)
            raise urllib.error.HTTPError(req.full_url, 429, "slow down",
                                         {"Retry-After": "300"}, None)

        time.time = lambda: clock[0]
        time.sleep = lambda s: (fetch_sleeps.append(s), clock.__setitem__(0, clock[0] + s))
        urllib.request.urlopen = fake_urlopen
        try:
            states = []
            for value in (0.0, clock[0] - 1, clock[0] + 5):
                globals()["FETCH_DEADLINE"] = value
                states.append(out_of_time())
            check("the shared clock reads unset, past and future",
                  states == [False, True, False], f"states={states}")
            globals()["FETCH_DEADLINE"] = clock[0] - 1
            calls.clear()
            got = real_polite("https://www.gutenberg.org/cache/epub/1/pg1.txt.utf8",
                              limit=1000, interval=0.0, kind="text")
            check("a fetch past the deadline is abandoned without a request",
                  got["status"] == "deadline" and calls == [],
                  f"status={got['status']} calls={len(calls)}")
            globals()["FETCH_DEADLINE"] = 0.0
            calls.clear()
            got = real_polite("https://www.gutenberg.org/cache/epub/1/pg1.txt.utf8",
                              limit=1000, interval=0.0, kind="text")
            check("positive control: the same stub fetches when no deadline is armed",
                  got["status"] == "ok" and len(calls) == 1,
                  f"status={got['status']} calls={len(calls)}")
            urllib.request.urlopen = refuse_urlopen
            clock[0] = 2_000_000.0
            globals()["FETCH_DEADLINE"] = clock[0] + 10
            fetch_sleeps.clear()
            calls.clear()
            got = real_polite("https://www.gutenberg.org/cache/epub/1/pg1.txt.utf8",
                              limit=1000, interval=0.0, kind="text")
            check("a 300s Retry-After is clamped to the time left, then the fetch aborts",
                  got["status"] == "deadline" and fetch_sleeps == [10.0] and len(calls) == 1,
                  f"status={got['status']} sleeps={fetch_sleeps} calls={len(calls)}")

            # Transient 503/Retry-After must use fast exponential backoff (15s->30s->60s)
            # and never sleep 3600s or waste a sleep after the final attempt.
            def retry_after(value):
                def stub(req, timeout=None):
                    calls.append(req.full_url)
                    raise urllib.error.HTTPError(req.full_url, 503, "unavailable",
                                                 {"Retry-After": str(value)}, None)
                return stub

            feed = "https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv.gz"
            clock[0] = 3_000_000.0
            globals()["FETCH_DEADLINE"] = clock[0] + 100_000
            urllib.request.urlopen = retry_after(3600)
            fetch_sleeps.clear()
            calls.clear()
            got = real_polite(feed, limit=1000, interval=0.0, kind="catalog")
            check("a 3600s Retry-After is capped at 60s with fast exponential backoff",
                  got["status"] == "failed" and len(calls) == MAX_ATTEMPTS
                  and fetch_sleeps == [60.0] * (MAX_ATTEMPTS - 1),
                  f"sleeps={fetch_sleeps} calls={len(calls)}")

            def plain_503(req, timeout=None):
                calls.append(req.full_url)
                raise urllib.error.HTTPError(req.full_url, 503, "unavailable", {}, None)

            urllib.request.urlopen = plain_503
            fetch_sleeps.clear()
            calls.clear()
            got = real_polite(feed, limit=1000, interval=0.0, kind="catalog")
            check("plain 503 uses 15s -> 30s -> 60s exponential backoff",
                  got["status"] == "failed" and len(calls) == MAX_ATTEMPTS
                  and fetch_sleeps == [15.0, 30.0, 60.0],
                  f"sleeps={fetch_sleeps} calls={len(calls)}")

            def incomplete_read(req, timeout=None):
                calls.append(req.full_url)
                raise http.client.IncompleteRead(b"partial", 100)

            urllib.request.urlopen = incomplete_read
            fetch_sleeps.clear()
            calls.clear()
            got = real_polite("https://www.gutenberg.org/cache/epub/1/pg1.txt.utf8",
                              limit=1000, interval=0.0, kind="text")
            check("IncompleteRead is retried and returns failed without crashing",
                  got["status"] == "failed" and len(calls) == MAX_ATTEMPTS
                  and "IncompleteRead" in got["error"],
                  f"got={got}")
            globals()["polite_get"] = lambda url, **k: {
                "status": "deadline", "error": "run deadline reached"}
            item = build_book({"id": 1, "title": "t"}, interval=0.0)
            check("build_book propagates a text deadline instead of a failed attempt",
                  item["status"] == "deadline", f"status={item['status']}")

            def text_then_cover(url, **k):
                if k.get("kind") == "cover":
                    return {"status": "deadline", "error": "run deadline reached"}
                return {"status": "ok", "data": FIXTURE.encode(), "url": url,
                        "bytes": len(FIXTURE), "sha256": "x"}

            globals()["polite_get"] = text_then_cover
            item = build_book({"id": 1, "title": "t"}, interval=0.0)
            check("build_book propagates a cover deadline instead of shipping coverless",
                  item["status"] == "deadline", f"status={item['status']}")
            run_src = inspect.getsource(run)
            check("run() arms the shared clock and the batch loop consults it",
                  {"FETCH_DEADLINE", "out_of_time"} <= set(run.__code__.co_names)
                  and "FETCH_DEADLINE = budget.deadline" in run_src
                  and "if out_of_time() or time.time() >= batch_deadline:" in run_src)
            check("the batch loop compares against the deadline status, not failed",
                  "deadline" in run.__code__.co_consts)
        finally:
            urllib.request.urlopen = real_urlopen
            globals()["polite_get"] = real_polite
            globals()["FETCH_DEADLINE"] = real_deadline
            time.time, time.sleep = real_time, real_sleep

        # A commit the hub accepted while answering 500 leaves books on the shelf that the
        # rollback erased from the index, so the client never sees them. Recovery rebuilds
        # those rows from the books' own book.json, proves the CDN bytes against the hub's
        # digests, and publishes before any fetching starts.
        class _Node:
            def __init__(self, path):
                self.path = path
                self.size = 0

        class _Lfs:
            def __init__(self, data):
                self.sha256 = hashlib.sha256(data).hexdigest()
                self.size = len(data)

        class _Info:
            def __init__(self, path, data):
                self.path = path
                self.size = len(data)
                self.lfs = _Lfs(data) if path.lower().endswith(LFS_SUFFIXES) else None
                self.blob_id = "" if self.lfs else git_blob_sha1(data)

        class _Shelf:
            def __init__(self, tree, blobs, refuse=False):
                self.tree, self.blobs = tree, blobs
                self.commits = []
                self.refuse = refuse

            def list_repo_tree(self, repo, path_in_repo=None, **k):
                return [_Node(p) for p in self.tree.get(path_in_repo, [])]

            def get_paths_info(self, repo, paths, **k):
                return [_Info(p, self.blobs[p]) for p in paths if p in self.blobs]

            def create_commit(self, repo, operations, **k):
                if self.refuse:
                    raise RuntimeError("500 Internal Server Error")
                for op in operations:
                    self.blobs[op.path_in_repo] = op.path_or_fileobj
                self.commits.append(k.get("commit_message", ""))
                return "https://hub/recovered"

        class _RecoverBudget:
            def __init__(self):
                self.used = 0
                self.stop_reason = ""
                self.last_checkpoint = {"commit": "https://hub/previous"}

            def allow(self):
                return ""

            def record(self, files, uploaded_bytes, checkpoint):
                self.used += 1

            def report(self):
                return {}

        orphan_folder = book_folder(2821)
        chapter_text = ("CHAPTER I\n\n" + "word " * 400).encode()
        cover_bytes = b"\xff\xd8\xff" + b"cover" * 40
        orphan_created = "2026-11-16T11:17:27+00:00"
        orphan_book = {
            "external_id": 2821, "language": "en", "title": "Orphan Book",
            "author": "A. Writer", "subjects": ["Fiction"], "bookshelves": [],
            "cover": RAW.format(repo=REPO, path=f"{orphan_folder}/cover.jpg"),
            "char_count": len(chapter_text), "word_count": 401,
            "created_at": orphan_created, "audio_available": False,
            "chapters": [{"chapter_number": 1, "title": "CHAPTER I", "word_count": 401,
                          "char_count": len(chapter_text), "text_bytes": len(chapter_text),
                          "audio_urls": {}}],
        }
        pristine = {f"{orphan_folder}/book.json":
                    json.dumps(orphan_book, ensure_ascii=False).encode(),
                    f"{orphan_folder}/ch001_en.txt": chapter_text,
                    f"{orphan_folder}/cover.jpg": cover_bytes}
        simple_tree = {LEGACY_ROOT: [f"{LEGACY_ROOT}/2"],
                       f"{LEGACY_ROOT}/2": [f"{LEGACY_ROOT}/2/2821"],
                       orphan_folder: sorted(pristine)}
        collision_tree = {
            LEGACY_ROOT: [f"{LEGACY_ROOT}/2", f"{LEGACY_ROOT}/11", f"{LEGACY_ROOT}/notes.txt"],
            f"{LEGACY_ROOT}/2": [f"{LEGACY_ROOT}/2/2821"],
            f"{LEGACY_ROOT}/11": [f"{LEGACY_ROOT}/11/en", f"{LEGACY_ROOT}/11/11001"],
            f"{LEGACY_ROOT}/11/11001": [f"{LEGACY_ROOT}/11/11001/en"],
            orphan_folder: sorted(pristine)}
        ledger_entry = {"key": "gutendex-2821-en", "source": "gutendex", "external_id": 2821,
                        "language": "en"}
        real_cdn = globals()["cdn_bytes"]
        real_cdn_fetch = globals()["cdn_fetch"]
        real_polite_recovery = globals()["polite_get"]
        cdn_source = [dict(pristine)]
        reads: list[str] = []

        def serve(path):
            reads.append(path)
            return cdn_source[0].get(path)

        def fetch_stub(path):
            data = serve(path)
            return data, "" if data is not None else "stub: no bytes"

        def no_gutenberg(url, **k):
            raise AssertionError(f"recovery must not touch Gutenberg: {url}")

        globals()["cdn_bytes"] = serve
        globals()["cdn_fetch"] = fetch_stub
        globals()["polite_get"] = no_gutenberg
        try:
            check("the shelf enumeration sees both shapes and the bucket/id collision",
                  shelf_book_folders(_Shelf(collision_tree, dict(pristine))) == {
                      2821: orphan_folder, 11: f"{LEGACY_ROOT}/11/en",
                      11001: f"{LEGACY_ROOT}/11/11001/en"})

            settled = _Shelf(simple_tree, dict(pristine))
            reads.clear()
            quiet = recover_orphans(settled, {"books": {"2821": {"status": "verified_remote"}}},
                                    {"version": 1, "queue": [dict(ledger_entry)]},
                                    _RecoverBudget())
            check("a shelf with no orphans commits nothing and reads no bytes",
                  quiet["orphans_found"] == 0 and settled.commits == [] and reads == [],
                  f"found={quiet['orphans_found']} reads={len(reads)}")

            recovered_index: dict = {"books": {}}
            recovered_ledger = {"version": 1, "queue": [], "updated_at": ""}
            shelf = _Shelf(simple_tree, dict(pristine))
            probe_budget = _RecoverBudget()
            recovered = recover_orphans(shelf, recovered_index, recovered_ledger, probe_budget)
            entry = (recovered_ledger["queue"] or [{}])[0]
            row = recovered_index["books"].get("2821", {})
            needed = {"key", "source", "external_id", "language", "title", "author", "cover",
                      "stage", "status", "chapters", "chapters_ready", "chars", "word_count"}
            check("positive control: an orphan is rebuilt from its own book.json and published once",
                  recovered["orphans_recovered"] == 1 and len(shelf.commits) == 1
                  and probe_budget.used == 1 and needed <= set(entry)
                  and row.get("status") == "verified_remote"
                  and recovered.get("state_mismatches") == [],
                  f"recovered={recovered['orphans_recovered']} commits={len(shelf.commits)} "
                  f"absent={sorted(needed - set(entry))}")
            check("the recovered entry keeps the book's original created_at",
                  entry.get("added_at") == orphan_created
                  and row.get("first_created_at") == orphan_created,
                  f"added_at={entry.get('added_at')}")

            only_ledger = {"version": 1, "queue": [dict(ledger_entry)], "updated_at": "x"}
            dup = recover_orphans(_Shelf(simple_tree, dict(pristine)), {"books": {}},
                                  only_ledger, _RecoverBudget())
            check("a book already in the ledger is not duplicated",
                  dup["orphans_found"] == 0 and len(only_ledger["queue"]) == 1,
                  f"found={dup['orphans_found']} queue={len(only_ledger['queue'])}")

            paths = sorted(pristine)
            good, good_bad, sizes = shelf_check(_Shelf(simple_tree, dict(pristine)), paths)
            check("positive control: matching CDN bytes pass the shelf check",
                  good_bad == [] and good == len(paths)
                  and all(sizes.get(p) == len(pristine[p]) for p in paths),
                  f"bad={good_bad}")
            tampered = dict(pristine)
            tampered[f"{orphan_folder}/ch001_en.txt"] = b"bytes the hub never recorded"
            cdn_source[0] = tampered
            _good, liar_bad, _sizes = shelf_check(_Shelf(simple_tree, dict(pristine)), paths)
            check("the shelf check flags CDN bytes that differ from the recorded blob id",
                  any("differ from the recorded blob id" in b for b in liar_bad),
                  f"bad={liar_bad}")
            logged = io.StringIO()
            real_stderr = sys.stderr
            sys.stderr = logged
            try:
                aborted = recover_orphans(_Shelf(simple_tree, dict(pristine)), {"books": {}},
                                          {"version": 1, "queue": [], "updated_at": ""},
                                          _RecoverBudget())
            finally:
                sys.stderr = real_stderr
            check("an aborted recovery logs its reason instead of losing it in the report",
                  aborted["orphans_recovered"] == 0 and "aborted" in logged.getvalue()
                  and "differ from the recorded blob id" in logged.getvalue(),
                  f"log={logged.getvalue()[:100]!r}")
            cdn_source[0] = dict(pristine)

            refused_index: dict = {"books": {}}
            refused_ledger = {"version": 1, "queue": [], "updated_at": ""}
            angry = _Shelf(simple_tree, dict(pristine), refuse=True)
            refused_report = recover_orphans(angry, refused_index, refused_ledger,
                                             _RecoverBudget())
            check("a refused recovery commit rolls the index and the ledger back",
                  bool(refused_report.get("refused")) and refused_index["books"] == {}
                  and refused_ledger["queue"] == [] and angry.commits == [],
                  f"refused={refused_report.get('refused')}")

            run_src = inspect.getsource(run)
            check("run() recovers before it touches the catalog",
                  run_src.index("recover_orphans(") < run_src.index("load_catalog("))
            check("run() wires the recovery helpers, not just defines them",
                  {"recover_orphans", "shelf_book_folders"} <= set(run.__code__.co_names))
            check("run() arms the clock before the catalog fetch",
                  run_src.index("FETCH_DEADLINE = budget.deadline")
                  < run_src.index("load_catalog("))
        finally:
            globals()["cdn_bytes"] = real_cdn
            globals()["cdn_fetch"] = real_cdn_fetch
            globals()["polite_get"] = real_polite_recovery

        # A refused CDN read must be retried and must name its status. In run 43944429502,
        # 994 of 2440 shelf reads returned None and the swallowed status made a refusal
        # look exactly like an absent file.
        real_urlopen_cdn = urllib.request.urlopen
        real_sleep_cdn = time.sleep
        real_time_cdn = time.time
        real_deadline_cdn = globals()["FETCH_DEADLINE"]
        cdn_calls: list[str] = []
        cdn_sleeps: list[float] = []
        time.sleep = lambda s: cdn_sleeps.append(s)

        class _CdnResponse:
            def __init__(self, data):
                self.data = data

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self):
                return self.data

        def refusal(code):
            return urllib.error.HTTPError("https://cdn/none", code, "refused", {}, None)

        try:
            globals()["FETCH_DEADLINE"] = 0.0

            def two_refusals_then_bytes(url, timeout=None):
                cdn_calls.append(str(url))
                if len(cdn_calls) < 3:
                    raise refusal(429)
                return _CdnResponse(b"shelf bytes")

            urllib.request.urlopen = two_refusals_then_bytes
            data, detail = real_cdn_fetch(f"{orphan_folder}/ch001_en.txt")
            check("a refused CDN read is retried and then succeeds",
                  data == b"shelf bytes" and detail == "" and len(cdn_calls) == 3
                  and cdn_sleeps == [2, 4],
                  f"calls={len(cdn_calls)} sleeps={cdn_sleeps} detail={detail!r}")

            cdn_calls.clear()
            cdn_sleeps.clear()

            def always_missing(url, timeout=None):
                cdn_calls.append(str(url))
                raise refusal(404)

            urllib.request.urlopen = always_missing
            data, detail = real_cdn_fetch(f"{orphan_folder}/ch001_en.txt")
            check("a 404 is named as missing without wasting a retry",
                  data is None and detail == "HTTP 404" and len(cdn_calls) == 1
                  and cdn_sleeps == [],
                  f"calls={len(cdn_calls)} detail={detail!r}")

            cdn_calls.clear()
            cdn_sleeps.clear()

            def always_refused(url, timeout=None):
                cdn_calls.append(str(url))
                raise refusal(429)

            urllib.request.urlopen = always_refused
            _ok, named_bad, _sizes = shelf_check(_Shelf(simple_tree, dict(pristine)),
                                                 sorted(pristine))
            check("the shelf check names the HTTP status of an unreadable file",
                  len(named_bad) == len(pristine)
                  and all("unreadable over the CDN (HTTP 429)" in b for b in named_bad),
                  f"bad={named_bad[:1]}")

            # Retrying must not sleep past the run's deadline: 994 refused reads at a
            # 120s Retry-After would outlive the job and a timeout cancel flushes nothing.
            cdn_clock = [2_000_000.0]
            time.time = lambda: cdn_clock[0]
            time.sleep = lambda s: (cdn_sleeps.append(s),
                                    cdn_clock.__setitem__(0, cdn_clock[0] + s))
            globals()["FETCH_DEADLINE"] = cdn_clock[0] - 1
            cdn_calls.clear()
            cdn_sleeps.clear()
            data, detail = real_cdn_fetch(f"{orphan_folder}/ch001_en.txt")
            check("a CDN read past the deadline is abandoned without a request",
                  data is None and detail == "deadline" and cdn_calls == [],
                  f"detail={detail!r} calls={len(cdn_calls)}")

            def slow_refusal(url, timeout=None):
                cdn_calls.append(str(url))
                raise urllib.error.HTTPError("https://cdn/none", 429, "slow down",
                                             {"Retry-After": "300"}, None)

            urllib.request.urlopen = slow_refusal
            globals()["FETCH_DEADLINE"] = cdn_clock[0] + 10
            cdn_calls.clear()
            cdn_sleeps.clear()
            data, detail = real_cdn_fetch(f"{orphan_folder}/ch001_en.txt")
            check("a CDN Retry-After is clamped to the time left, then the read aborts",
                  data is None and detail == "deadline" and cdn_sleeps == [10.0]
                  and len(cdn_calls) == 1,
                  f"detail={detail!r} sleeps={cdn_sleeps} calls={len(cdn_calls)}")
        finally:
            urllib.request.urlopen = real_urlopen_cdn
            time.sleep = real_sleep_cdn
            time.time = real_time_cdn
            globals()["FETCH_DEADLINE"] = real_deadline_cdn

        sleeps: list[float] = []
        time.sleep = lambda s: sleeps.append(s)
        windows = iter([{"RateLimit": '"api";r=12;t=7', "RateLimit-Policy": '"api";q=1000;w=300'},
                        {"RateLimit": '"api";r=980;t=293', "RateLimit-Policy": '"api";q=1000;w=300'}])
        globals()["api_headers"] = lambda *a, **k: next(windows)
        time.time = real_time
        waiter = Budget(fake, 500, 0.0, 150)
        check("a low rate window waits inside the run and then continues",
              waiter.allow() == "" and sleeps == [12.0], f"sleeps={sleeps}")
        globals()["api_headers"] = lambda *a, **k: {"RateLimit": '"api";r=12;t=200'}
        tight = Budget(fake, 500, 0.0, 150)
        tight.deadline = time.time() + 30
        block = tight.allow()
        check("a low window near the deadline stops instead of waiting past it",
              block.startswith("rate window low and no time left") and sleeps == [12.0],
              f"block={block!r}")

        # The park is a planned stop, so the job must be green; a refusal that could not
        # write its marker has no guaranteed wait and must stay red.
        real_run, real_argv, real_stdout = run, sys.argv, sys.stdout
        globals()["run"] = lambda args: {"refused": "commit refused by the hub (quota)",
                                         "parked_until_epoch": midnight}
        sys.argv = ["worker.py"]
        sys.stdout = io.StringIO()
        try:
            parked_code = main()
            globals()["run"] = lambda args: {"refused": "commit refused by the hub (quota)"}
            unmarked_code = main()
        finally:
            globals()["run"], sys.argv, sys.stdout = real_run, real_argv, real_stdout
        check("an intentional quota park exits green", parked_code == 0, f"code={parked_code}")
        check("a refusal whose marker failed stays red", unmarked_code == 1,
              f"code={unmarked_code}")

        # A >10 MiB .json (like ledger.json) is auto-promoted to LFS by HF Hub; verify both
        # expectations() classification and dynamic entry.lfs detection in remote_check().
        big_json = b"{" + b" " * (LFS_SIZE_THRESHOLD + 64) + b"}"
        big_exp = expectations({"ledger.json": big_json})
        check(">10 MiB .json is expected as LFS with sha256",
              big_exp["ledger.json"][0] == "lfs"
              and big_exp["ledger.json"][1] == hashlib.sha256(big_json).hexdigest()
              and big_exp["ledger.json"][2] == len(big_json),
              f"exp={big_exp['ledger.json']}")

        class _BigLfsInfo:
            def __init__(self, path, data):
                self.path = path
                self.size = len(data)
                self.blob_id = git_blob_sha1(b"version https://git-lfs.github.com/spec/v1\n")
                self.lfs = type("_Lfs", (), {
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "size": len(data),
                })()

        class _BigLfsApi:
            def get_paths_info(self, repo, paths, **kw):
                return [_BigLfsInfo("ledger.json", big_json)] if "ledger.json" in paths else []

        ok_lfs, bad_lfs = remote_check(_BigLfsApi(), big_exp)
        check(">10 MiB .json LFS entry passes remote_check without false mismatch",
              ok_lfs == 1 and bad_lfs == [], f"ok={ok_lfs} bad={bad_lfs}")

        real_cdn_bytes = cdn_bytes
        globals()["cdn_bytes"] = lambda p: big_json if p == "ledger.json" else None
        try:
            legacy_exp = {"ledger.json": ("blob", git_blob_sha1(big_json), len(big_json))}
            ok_dyn, bad_dyn = remote_check(_BigLfsApi(), legacy_exp)
        finally:
            globals()["cdn_bytes"] = real_cdn_bytes
        check("legacy blob expectation promoted to LFS verifies dynamically via CDN bytes",
              ok_dyn == 1 and bad_dyn == [], f"ok={ok_dyn} bad={bad_dyn}")
    finally:
        time.time, time.sleep = real_time, real_sleep
        globals()["hf_api"], globals()["read_file"] = real_api, real_read
        globals()["Budget"], globals()["api_headers"] = real_budget, real_headers
        STATE_HOOK.clear()
        STATE_HOOK.update(hook)
    print(f"self-test: {len(failures)} failures", flush=True)
    return 1 if failures else 0


def main() -> int:
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--commit-files", type=int, default=2500)
    parser.add_argument("--batches", type=int, default=500)
    parser.add_argument("--scan", type=int, default=0)
    parser.add_argument("--fetch-interval", type=float, default=0.3)
    parser.add_argument("--max-minutes", type=float, default=320.0)
    parser.add_argument("--batch-minutes", type=float, default=12.0)
    parser.add_argument("--reserve-minutes", type=float, default=10.0)
    parser.add_argument("--max-commits-per-run", type=int,
                        default=int(os.environ.get("MAX_COMMITS_PER_RUN", "500")))
    parser.add_argument("--min-commit-interval", type=float, default=5.0)
    parser.add_argument("--min-remaining", type=int, default=150)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--verify-last", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return selftest()
    if args.verify_last:
        report = verify_last(hf_api())
        print(json.dumps(report, ensure_ascii=False, indent=1))
        return 1 if report.get("mismatches") or report.get("refused") else 0
    report = run(args)
    print(json.dumps(report, ensure_ascii=False, indent=1))
    # Parking until UTC midnight after a quota refusal is a planned stop, so the job is
    # green; a refusal whose marker could not be written is still a failure.
    if report.get("refused") and not report.get("parked_until_epoch"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())