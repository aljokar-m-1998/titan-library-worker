#!/usr/bin/env python3
"""Daily Hugging Face UTF-8 byte-offset `.idx.json` sidecar indexer for M-hv1/Titan-Learn.

Scans `M-hv1/Titan-Learn` (dataset repo, `main` branch) for:
  1. `enriched_v3/{unit}.jsonl`
     -> `enriched_v3/{unit}.idx.json`
     Schema: {"v":1,"items":{"<lesson_id>":[startByte,endByte]}}

  2. `enriched_v3_i18n/{lang}/segments/{unit}/shard_*.jsonl` (lang in ar, es, uk)
     -> `enriched_v3_i18n/{lang}/segments/{unit}.idx.json`
     Schema: {"v":1,"shards":["shard_001.jsonl",...],"items":{"<lesson_id>":[shardIdx,startByte,endByte]}}

Byte offsets are inclusive UTF-8 byte ranges `[startByte, endByte]` excluding trailing
`\\r` / `\\n` line terminators, matching `ByteOffsetIndex.kt` and HTTP `Range: bytes=start-end`.

Smart change detection:
  - Downloads via `hf_hub_download` (LFS-transparent, never reads LFS pointer text).
  - Compares each computed `.idx.json` against the remote `.idx.json` when present.
  - Commits only missing or changed indexes in a single atomic `HfApi.create_commit` call.
  - Performs zero commits when everything is already up to date or when `--dry-run` is set.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

DEFAULT_REPO_ID = "M-hv1/Titan-Learn"
DEFAULT_REVISION = "main"
FORBIDDEN_REVISIONS = {"index-20261105"}
DEFAULT_LANGS = ("ar", "es", "uk")
INDEX_SCHEMA_VERSION = 1
LFS_POINTER_PREFIX = b"version https://git-lfs.github.com/spec/v1"


def scan_jsonl_byte_offsets(file_path: Path) -> Dict[str, Tuple[int, int]]:
    """Scan a UTF-8 JSONL file in binary mode and return `{lesson_id: (start_byte, end_byte)}`.

    Byte offsets are inclusive on both ends (`bytes=start_byte-end_byte`) and exclude trailing
    `\\r` / `\\n` line terminators.
    """
    offsets: Dict[str, Tuple[int, int]] = {}
    with file_path.open("rb") as fh:
        first_line = True
        while True:
            start_byte = fh.tell()
            raw_line = fh.readline()
            if not raw_line:
                break
            stripped = raw_line.rstrip(b"\r\n")
            if first_line:
                first_line = False
                if stripped.startswith(LFS_POINTER_PREFIX):
                    raise RuntimeError(
                        f"Refusing to index LFS pointer text instead of real content: {file_path}"
                    )
            if not stripped:
                continue
            try:
                record = json.loads(stripped.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(record, dict):
                continue
            nested = record.get("lesson") if isinstance(record.get("lesson"), dict) else {}
            lesson_id = str(
                record.get("lesson_id")
                or record.get("id")
                or nested.get("lesson_id")
                or nested.get("id")
                or ""
            ).strip()
            if not lesson_id:
                continue
            end_byte = start_byte + len(stripped) - 1
            if end_byte >= start_byte:
                offsets[lesson_id] = (start_byte, end_byte)
    return offsets


def build_v3_unit_index(jsonl_path: Path) -> Dict[str, object]:
    """Build `enriched_v3/{unit}.idx.json` payload from a single unit JSONL file."""
    offsets = scan_jsonl_byte_offsets(jsonl_path)
    return {
        "v": INDEX_SCHEMA_VERSION,
        "items": {lid: [start, end] for lid, (start, end) in offsets.items()},
    }


def build_i18n_unit_index(shard_paths: Sequence[Tuple[str, Path]]) -> Dict[str, object]:
    """Build `enriched_v3_i18n/{lang}/segments/{unit}.idx.json` from `(shard_name, path)` pairs."""
    sorted_pairs = sorted(shard_paths, key=lambda pair: pair[0])
    shards: List[str] = []
    items: Dict[str, List[int]] = {}
    for shard_idx, (shard_name, shard_path) in enumerate(sorted_pairs):
        shards.append(shard_name)
        offsets = scan_jsonl_byte_offsets(shard_path)
        for lid, (start, end) in offsets.items():
            items[lid] = [shard_idx, start, end]
    return {
        "v": INDEX_SCHEMA_VERSION,
        "shards": shards,
        "items": items,
    }


def serialize_compact_json(payload: Dict[str, object]) -> bytes:
    """Serialize index payload to compact UTF-8 JSON bytes."""
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def indexes_equal(remote_bytes: bytes, computed_bytes: bytes) -> bool:
    """Compare remote and computed `.idx.json` payloads (exact bytes or semantically equal JSON)."""
    if remote_bytes == computed_bytes:
        return True
    try:
        return json.loads(remote_bytes.decode("utf-8")) == json.loads(computed_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False


def discover_targets(
    repo_files: Iterable[str],
    langs: Iterable[str],
    unit_filter: Optional[set[str]] = None,
) -> List[Tuple[str, str, List[str]]]:
    """Return sorted list of `(kind, target_idx_path, source_jsonl_paths)` targets."""
    lang_set = set(langs)
    v3_files: List[str] = []
    i18n_unit_shards: Dict[Tuple[str, str], List[str]] = {}

    for rel in repo_files:
        if rel.startswith("enriched_v3/") and rel.endswith(".jsonl") and rel.count("/") == 1:
            unit_id = Path(rel).stem
            if not unit_filter or unit_id in unit_filter:
                v3_files.append(rel)
        elif rel.startswith("enriched_v3_i18n/") and rel.endswith(".jsonl"):
            parts = rel.split("/")
            # Expected: enriched_v3_i18n/{lang}/segments/{unit}/shard_NNN.jsonl
            if (
                len(parts) == 5
                and parts[1] in lang_set
                and parts[2] == "segments"
                and parts[4].startswith("shard_")
            ):
                lang, unit_id = parts[1], parts[3]
                if not unit_filter or unit_id in unit_filter:
                    i18n_unit_shards.setdefault((lang, unit_id), []).append(rel)

    targets: List[Tuple[str, str, List[str]]] = []
    for rel in sorted(v3_files):
        unit_id = Path(rel).stem
        targets.append(("v3", f"enriched_v3/{unit_id}.idx.json", [rel]))
    for (lang, unit_id), shard_rels in sorted(i18n_unit_shards.items()):
        targets.append(
            ("i18n", f"enriched_v3_i18n/{lang}/segments/{unit_id}.idx.json", sorted(shard_rels))
        )
    return targets


def sync_hf_byte_indexes(
    repo_id: str = DEFAULT_REPO_ID,
    revision: str = DEFAULT_REVISION,
    langs: Sequence[str] = DEFAULT_LANGS,
    unit_filter: Optional[set[str]] = None,
    limit: int = 0,
    dry_run: bool = False,
) -> Dict[str, object]:
    """Scan Hugging Face dataset JSONL files, diff `.idx.json` sidecars, and commit updates."""
    if revision in FORBIDDEN_REVISIONS:
        raise ValueError(f"Refusing to operate on forbidden revision: {revision}")

    token = os.environ.get("HF_TOKEN", "").strip() or None
    if not dry_run and not token:
        raise RuntimeError("HF_TOKEN environment variable is required unless --dry-run is set.")

    from huggingface_hub import CommitOperationAdd, HfApi, hf_hub_download

    api = HfApi(token=token)
    repo_files = api.list_repo_files(repo_id=repo_id, repo_type="dataset", revision=revision)
    remote_file_set = set(repo_files)

    targets = discover_targets(repo_files, langs=langs, unit_filter=unit_filter)
    total_discovered = len(targets)
    if limit > 0:
        targets = targets[:limit]

    changed: Dict[str, bytes] = {}
    unchanged: List[str] = []
    empty_skipped: List[str] = []
    created_count = 0
    updated_count = 0

    for kind, idx_path, source_rels in targets:
        if kind == "v3":
            local_jsonl = Path(
                hf_hub_download(
                    repo_id=repo_id,
                    filename=source_rels[0],
                    repo_type="dataset",
                    revision=revision,
                    token=token,
                )
            )
            payload = build_v3_unit_index(local_jsonl)
        else:
            local_shards: List[Tuple[str, Path]] = []
            for rel in source_rels:
                local_path = Path(
                    hf_hub_download(
                        repo_id=repo_id,
                        filename=rel,
                        repo_type="dataset",
                        revision=revision,
                        token=token,
                    )
                )
                local_shards.append((Path(rel).name, local_path))
            payload = build_i18n_unit_index(local_shards)

        items = payload.get("items") or {}
        if not items:
            empty_skipped.append(idx_path)
            print(f"  [skip-empty] {idx_path} (0 items)")
            continue

        computed_bytes = serialize_compact_json(payload)

        if idx_path in remote_file_set:
            remote_path = Path(
                hf_hub_download(
                    repo_id=repo_id,
                    filename=idx_path,
                    repo_type="dataset",
                    revision=revision,
                    token=token,
                )
            )
            remote_bytes = remote_path.read_bytes()
            if indexes_equal(remote_bytes, computed_bytes):
                unchanged.append(idx_path)
                print(f"  [unchanged]  {idx_path} ({len(items)} items, {len(computed_bytes):,} B)")
                continue
            updated_count += 1
            status_tag = "update"
        else:
            created_count += 1
            status_tag = "create"

        changed[idx_path] = computed_bytes
        print(f"  [{status_tag:9s}]  {idx_path} ({len(items)} items, {len(computed_bytes):,} B)")

    committed = False
    commit_url = ""
    if changed and not dry_run:
        operations = [
            CommitOperationAdd(path_in_repo=rel_path, path_or_fileobj=data)
            for rel_path, data in sorted(changed.items())
        ]
        commit_info = api.create_commit(
            repo_id=repo_id,
            repo_type="dataset",
            revision=revision,
            operations=operations,
            commit_message=(
                f"chore: sync {len(operations)} byte-offset .idx.json sidecars "
                f"({created_count} new, {updated_count} updated)"
            ),
        )
        committed = True
        commit_url = str(getattr(commit_info, "commit_url", "") or "")

    return {
        "repo": repo_id,
        "revision": revision,
        "dry_run": dry_run,
        "targets_discovered": total_discovered,
        "targets_scanned": len(targets),
        "created": created_count,
        "updated": updated_count,
        "unchanged": len(unchanged),
        "empty_skipped": len(empty_skipped),
        "committed": committed,
        "commit_url": commit_url,
    }


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sync UTF-8 byte-offset .idx.json sidecars on M-hv1/Titan-Learn."
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO_ID,
        help=f"Hugging Face dataset repo id (default: {DEFAULT_REPO_ID}).",
    )
    parser.add_argument(
        "--revision",
        default=DEFAULT_REVISION,
        help=f"Hugging Face dataset branch/revision (default: {DEFAULT_REVISION}).",
    )
    parser.add_argument(
        "--langs",
        default=",".join(DEFAULT_LANGS),
        help="Comma-separated i18n languages (default: ar,es,uk).",
    )
    parser.add_argument(
        "--units",
        default="",
        help="Optional comma-separated unit IDs to process (default: all units).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional maximum number of index targets to scan (0 = unlimited).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute and diff indexes without committing anything to Hugging Face.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    langs = [lang.strip().lower() for lang in args.langs.split(",") if lang.strip()]
    unit_filter = {u.strip() for u in args.units.split(",") if u.strip()} or None

    summary = sync_hf_byte_indexes(
        repo_id=args.repo,
        revision=args.revision,
        langs=langs,
        unit_filter=unit_filter,
        limit=max(0, args.limit),
        dry_run=args.dry_run,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
