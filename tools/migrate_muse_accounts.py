#!/usr/bin/env python3
"""Standalone bidirectional account migrator: Muse2API Classic <-> HadesDev99.

Guarantees:
- Verified identity dedup ONLY (`id` or auth cookie token fingerprint). Label-only
  collisions with unverified identity are reported as `conflicts` and left untouched.
- Repeat migrations never overwrite fresher target sessions (`cookies`/`cookies_exp`),
  fresher quota, or newer/longer 1h/24h/168h cooldowns at target.
- Mid-migration write failures automatically trigger atomic rollback (all-or-nothing).
- Post-migration rollback detects live changes after migration and uses data-preserving
  record-level rollback so post-migration tasks, new accounts, FlowKit batches/clips,
  rotated cookies, and new cooldowns are never lost.
- Never prints or logs raw cookies or proxy passwords.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time
import uuid
from typing import Any

ESSENTIAL_COOKIES = ("hatch_sess",)
ONE_TAP_COOKIE = "__Host-hatch_one_tap"
DEVICE_COOKIE = "hatch_native_auth_device"
VML_TTL = 2 * 86400
WEEKLY_VIDEO_COOLDOWN_SEC = 7 * 24 * 3600

EPHEMERAL_AUTH_COOKIES = frozenset({
    "hatch_native_auth_csrf",
    "hatch_native_auth_state",
    "hatch_native_auth_temp",
    "hatch_native_auth_save_login",
    "hatch_native_auth_provider_sso",
    "hatch_native_auth_provider_disclosure",
    "hatch_native_auth_provider_completion",
    "oauth_csrf_token",
    "hatch_post_login_oauth_url",
})

LIMIT_RANK = {
    "WEEKLY_VIDEO_LIMIT": 3,
    "LIMIT_REACHED": 2,
    "HOURLY_VIDEO_LIMIT": 1,
}


class MigrationError(RuntimeError):
    """Raised when migration validation, write, backup verification, or rollback fails."""


def _is_pos(v: Any) -> bool:
    try:
        return int(v) > 0
    except (TypeError, ValueError):
        return False


def clean_auth_cookies(
    cookies: dict[str, Any] | None,
    cookies_exp: dict[str, Any] | None = None,
) -> tuple[dict[str, str], dict[str, int]]:
    ck = {
        str(k): str(v)
        for k, v in (cookies or {}).items()
        if k and v and str(k) not in EPHEMERAL_AUTH_COOKIES
    }
    ce = {
        str(k): int(v)
        for k, v in (cookies_exp or {}).items()
        if k and _is_pos(v) and str(k) not in EPHEMERAL_AUTH_COOKIES and str(k) in ck
    }
    return ck, ce


def account_expiry(cookies_exp: dict[str, int] | None, base_ts: int | None = None) -> int | None:
    ce = cookies_exp or {}
    vml = ce.get("hatch_vml")
    sess = ce.get("hatch_sess")
    exp: int | None = None
    if _is_pos(vml):
        exp = int(vml)
    elif _is_pos(base_ts):
        exp = int(base_ts) + VML_TTL
    else:
        pos_vals = [int(v) for v in ce.values() if _is_pos(v)]
        exp = min(pos_vals) if pos_vals else None
    if _is_pos(sess):
        sess_ts = int(sess)
        exp = min(exp, sess_ts) if exp is not None else sess_ts
    return exp


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write_json(path: Path, obj: Any, *, compact: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_str = tempfile.mkstemp(prefix=".mig-", dir=str(path.parent))
    tmp = Path(tmp_str)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            if compact:
                json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
            else:
                json.dump(obj, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        for attempt in range(5):
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                if os.name != "nt" or attempt == 4:
                    raise
                time.sleep(0.02 * (attempt + 1))
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _norm_label(label: Any, aid: Any = "") -> str:
    s = str(label or "").strip().lower()
    if not s or s == str(aid or "").strip().lower():
        return ""
    return s


def _token_fingerprints(acc: dict[str, Any]) -> dict[str, str]:
    ck = acc.get("cookies") or {}
    out: dict[str, str] = {}
    for key in (ONE_TAP_COOKIE, DEVICE_COOKIE, "hatch_sess"):
        val = str(ck.get(key) or "").strip()
        if val:
            out[key] = hashlib.sha256(f"{key}:{val}".encode("utf-8")).hexdigest()
    return out


# ---------------------------------------------------------------------------
# Store Readers & Writers (Classic JSON <-> HadesDev99 SQLite + Backup JSON)
# ---------------------------------------------------------------------------
def resolve_classic_accounts_path(classic_path: Path) -> Path:
    if classic_path.suffix.lower() == ".json":
        return classic_path
    return classic_path / "data" / "accounts.json"


def resolve_hades_paths(hades_path: Path) -> tuple[Path, Path, Path]:
    if hades_path.suffix.lower() == ".db":
        db_path = hades_path
        data_dir = db_path.parent
    else:
        data_dir = (
            hades_path / "data"
            if (hades_path / "store.py").exists()
            or (hades_path / "src" / "muse2api" / "store.py").exists()
            or not hades_path.name.endswith("data")
            else hades_path
        )
        db_path = data_dir / "muse2api.db"
    backup_json = Path(f"{os.path.splitext(str(db_path))[0]}.accounts.backup.json")
    legacy_json = data_dir / "accounts.json"
    return db_path, backup_json, legacy_json


def load_classic_accounts(classic_json: Path) -> list[dict[str, Any]]:
    if not classic_json.is_file():
        return []
    data = json.loads(classic_json.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise MigrationError(f"Classic accounts file is not a JSON list: {classic_json}")
    return [dict(a) for a in data if isinstance(a, dict) and a.get("id")]


def _open_hades_sqlite(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=15.0)
    conn.execute("PRAGMA busy_timeout=10000")
    qc = conn.execute("PRAGMA quick_check").fetchone()
    if not qc or qc[0] != "ok":
        conn.close()
        raise MigrationError(f"HadesDev99 SQLite integrity check failed ({db_path}): {qc}")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS tasks ("
        "id TEXT PRIMARY KEY, status TEXT NOT NULL, created_at INTEGER NOT NULL, "
        "updated_at INTEGER NOT NULL, payload TEXT NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS accounts ("
        "id TEXT PRIMARY KEY, seq INTEGER NOT NULL, payload TEXT NOT NULL)"
    )
    conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.commit()
    return conn


def _sqlite_ro_uri(db_path: Path) -> str:
    return "file:" + str(db_path.resolve()).replace("\\", "/") + "?mode=ro"


def load_hades_accounts(db_path: Path, backup_json: Path, legacy_json: Path) -> list[dict[str, Any]]:
    if db_path.is_file():
        conn = sqlite3.connect(_sqlite_ro_uri(db_path), uri=True, timeout=15.0)
        try:
            tbls = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            rows = conn.execute("SELECT payload FROM accounts ORDER BY seq ASC").fetchall() if "accounts" in tbls else []
            meta_keys = {r[0] for r in conn.execute("SELECT key FROM meta").fetchall()} if "meta" in tbls else set()
        finally:
            conn.close()
        if rows or "accounts_imported" in meta_keys:
            return [json.loads(r[0]) for r in rows]
    for candidate in (backup_json, legacy_json):
        if candidate.is_file():
            raw = json.loads(candidate.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                return [dict(a) for a in raw if isinstance(a, dict) and a.get("id")]
    return []


def save_hades_accounts(
    db_path: Path,
    backup_json: Path,
    legacy_json: Path,
    accounts: list[dict[str, Any]],
) -> None:
    conn = _open_hades_sqlite(db_path)
    try:
        rows = [
            (a["id"], idx, json.dumps(a, ensure_ascii=False, separators=(",", ":")))
            for idx, a in enumerate(accounts)
        ]
        with conn:
            conn.execute("DELETE FROM accounts")
            if rows:
                conn.executemany("INSERT INTO accounts (id, seq, payload) VALUES (?, ?, ?)", rows)
            conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('accounts_imported', '1')")
        jmode = str(conn.execute("PRAGMA journal_mode").fetchone()[0] or "").upper()
        if jmode == "WAL":
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        qc = conn.execute("PRAGMA quick_check").fetchone()
        if not qc or qc[0] != "ok":
            raise MigrationError(f"Post-write SQLite quick_check failed on {db_path}: {qc}")
    finally:
        conn.close()
    if len(accounts) <= 5000:
        atomic_write_json(backup_json, accounts, compact=True)
    if legacy_json.is_file():
        atomic_write_json(legacy_json, accounts, compact=False)


# ---------------------------------------------------------------------------
# Normalization, Verified-Identity Matching & Lossless Field Merging
# ---------------------------------------------------------------------------
def _session_freshness_key(acc: dict[str, Any]) -> tuple[int, int, int, int]:
    """Compare session freshness by real token expiries first, then latest sync/keepalive ts."""
    ce = acc.get("cookies_exp") or {}
    activity_ts = max(
        int(acc.get(k) or 0) for k in ("synced_at", "last_keepalive", "checked_at", "created_at")
    )
    return (
        int(ce.get("hatch_sess") or 0),
        int(ce.get(ONE_TAP_COOKIE) or 0),
        int(ce.get("hatch_vml") or 0),
        activity_ts,
    )


def normalize_cooldown_fields(acc: dict[str, Any], target_kind: str, now_ts: int) -> None:
    """Ensure 1h/24h/168h cooldown fields are lossless & active in both Classic and HadesDev99."""
    v_until = int(acc.get("video_limit_until") or 0)
    c_until = int(acc.get("video_cooldown_until") or 0)
    v_kind = str(acc.get("video_limit_kind") or "").strip()
    c_reason = str(acc.get("video_cooldown_reason") or "").strip()

    # Upgrade legacy 6h weekly probe window to full 168h per docs/BUSINESS_RULES.md §3
    if (
        v_kind == "WEEKLY_VIDEO_LIMIT"
        and not acc.get("video_limit_reset_known")
        and int(acc.get("video_limit_window_sec") or 0) < WEEKLY_VIDEO_COOLDOWN_SEC
        and now_ts < v_until <= now_ts + 6 * 3600 + 300
    ):
        detected_ts = v_until - 6 * 3600
        v_until = detected_ts + WEEKLY_VIDEO_COOLDOWN_SEC
        acc["video_limit_window_sec"] = WEEKLY_VIDEO_COOLDOWN_SEC

    eff_until = max(v_until, c_until)
    if eff_until > now_ts:
        eff_kind = v_kind if v_kind in LIMIT_RANK else (c_reason if c_reason in LIMIT_RANK else "LIMIT_REACHED")
        acc["video_limit_kind"] = eff_kind
        acc["video_limit_until"] = eff_until
        win = int(acc.get("video_limit_window_sec") or 0)
        acc["video_limit_window_sec"] = max(
            win,
            WEEKLY_VIDEO_COOLDOWN_SEC if eff_kind == "WEEKLY_VIDEO_LIMIT" else max(0, eff_until - now_ts),
        )
        acc["video_limit_reset_known"] = bool(acc.get("video_limit_reset_known"))
        acc["video_scheduled_task"] = bool(acc.get("video_scheduled_task"))
        if target_kind == "hades":
            acc["video_cooldown_until"] = eff_until
            acc["video_cooldown_reason"] = eff_kind
    else:
        for k in (
            "video_limit_kind",
            "video_limit_until",
            "video_limit_window_sec",
            "video_limit_reset_known",
            "video_scheduled_task",
        ):
            acc.pop(k, None)
        if target_kind == "hades":
            acc["video_cooldown_until"] = 0
            acc["video_cooldown_reason"] = ""


def merge_account_records(
    src: dict[str, Any],
    dst_existing: dict[str, Any] | None,
    *,
    target_kind: str,
    now_ts: int,
    preserve_target_enabled_override: bool | None = None,
) -> tuple[dict[str, Any], bool, dict[str, bool]]:
    """Merge `src` into `dst_existing` without ever overwriting fresher sessions or cooldowns.
    Returns `(merged_record, activate_on_target, flags)`.
    """
    src_ck, src_ce = clean_auth_cookies(src.get("cookies"), src.get("cookies_exp"))
    dst_ck, dst_ce = clean_auth_cookies(
        (dst_existing or {}).get("cookies"), (dst_existing or {}).get("cookies_exp")
    )

    if preserve_target_enabled_override is not None:
        activate_on_target = preserve_target_enabled_override
    else:
        src_enabled = bool(src.get("enabled", True))
        src_mig_disabled = bool(src.get("disabled_by_migration"))
        dst_enabled = bool(dst_existing.get("enabled", True)) if dst_existing else False
        if src_enabled:
            activate_on_target = True
        elif src_mig_disabled:
            activate_on_target = dst_enabled if dst_existing is not None else True
        else:
            activate_on_target = False

    dst_session_fresher = bool(
        dst_existing is not None and _session_freshness_key(dst_existing) > _session_freshness_key(src)
    )
    if dst_session_fresher and dst_existing is not None:
        primary_ck, primary_ce = dst_ck, dst_ce
        secondary_ck, secondary_ce = src_ck, src_ce
        base_meta = dict(dst_existing)
        fresher_rec = dst_existing
    else:
        primary_ck, primary_ce = src_ck, src_ce
        secondary_ck, secondary_ce = dst_ck, dst_ce
        base_meta = dict(dst_existing or {})
        base_meta.update({k: v for k, v in src.items() if k not in ("id", "cookies", "cookies_exp")})
        fresher_rec = src

    merged_ck = dict(secondary_ck)
    merged_ck.update(primary_ck)
    merged_ce = dict(secondary_ce)
    for k, exp_v in primary_ce.items():
        if merged_ck.get(k) == primary_ck.get(k):
            merged_ce[k] = exp_v
    if ONE_TAP_COOKIE in merged_ce and merged_ce[ONE_TAP_COOKIE] <= now_ts and ONE_TAP_COOKIE not in primary_ck:
        merged_ck.pop(ONE_TAP_COOKIE, None)
        merged_ce.pop(ONE_TAP_COOKIE, None)
    merged_ck, merged_ce = clean_auth_cookies(merged_ck, merged_ce)

    target_id = str((dst_existing or {}).get("id") or src["id"])
    created_at = int((dst_existing or {}).get("created_at") or src.get("created_at") or now_ts)
    expiry_anchor = (
        fresher_rec.get("expiry_anchor")
        if fresher_rec.get("expiry_anchor") is not None
        else (dst_existing or {}).get("expiry_anchor")
    )

    out = dict(base_meta)
    out["id"] = target_id
    out["label"] = str(fresher_rec.get("label") or src.get("label") or (dst_existing or {}).get("label") or target_id)
    out["cookies"] = merged_ck
    out["cookies_exp"] = merged_ce
    out["created_at"] = created_at
    out["expiry_anchor"] = expiry_anchor
    out["expires_at"] = account_expiry(merged_ce, expiry_anchor or created_at)
    out["enabled"] = activate_on_target
    out["ok"] = fresher_rec.get("ok")
    out["note"] = str(fresher_rec.get("note") or "")
    out.pop("disabled_by_migration", None)
    out.pop("migrated_to", None)

    # Proxy: prefer fresher record's proxy if configured, else fallback to the other record's proxy
    other_rec = src if dst_session_fresher else (dst_existing or {})
    f_proxy = fresher_rec.get("proxy")
    o_proxy = other_rec.get("proxy")
    if isinstance(f_proxy, dict) and f_proxy.get("server"):
        out["proxy"] = dict(f_proxy)
        if isinstance(fresher_rec.get("proxy_status"), dict):
            out["proxy_status"] = dict(fresher_rec["proxy_status"])
    elif isinstance(o_proxy, dict) and o_proxy.get("server"):
        out["proxy"] = dict(o_proxy)
        if isinstance(other_rec.get("proxy_status"), dict):
            out["proxy_status"] = dict(other_rec["proxy_status"])

    # Quota: keep whichever snapshot has `found=True` and latest `checked_at`
    sq = src.get("quota") if isinstance(src.get("quota"), dict) else None
    dq = (dst_existing or {}).get("quota") if isinstance((dst_existing or {}).get("quota"), dict) else None
    if sq and dq:
        s_key = (bool(sq.get("found", True)), int(sq.get("checked_at") or 0))
        d_key = (bool(dq.get("found", True)), int(dq.get("checked_at") or 0))
        out["quota"] = dict(sq if s_key >= d_key else dq)
    elif sq:
        out["quota"] = dict(sq)
    elif dq:
        out["quota"] = dict(dq)

    # Cooldowns (1h / 24h / 168h): never overwrite or shorten a newer/longer active cooldown!
    s_until = max(int(src.get("video_limit_until") or 0), int(src.get("video_cooldown_until") or 0))
    d_until = max(
        int((dst_existing or {}).get("video_limit_until") or 0),
        int((dst_existing or {}).get("video_cooldown_until") or 0),
    )
    s_kind = str(src.get("video_limit_kind") or src.get("video_cooldown_reason") or "")
    d_kind = str((dst_existing or {}).get("video_limit_kind") or (dst_existing or {}).get("video_cooldown_reason") or "")

    active_candidates: list[tuple[int, int, str, dict[str, Any]]] = []
    if s_until > now_ts:
        active_candidates.append((LIMIT_RANK.get(s_kind, 0), s_until, s_kind or "LIMIT_REACHED", src))
    if d_until > now_ts and dst_existing is not None:
        active_candidates.append((LIMIT_RANK.get(d_kind, 0), d_until, d_kind or "LIMIT_REACHED", dst_existing))

    dst_cooldown_newer = False
    if active_candidates:
        active_candidates.sort(key=lambda x: (x[0], x[1]), reverse=True)
        _, _, best_kind, best_rec = active_candidates[0]
        max_until = max(c[1] for c in active_candidates)
        dst_cooldown_newer = bool(dst_existing is not None and d_until > now_ts and (
            (LIMIT_RANK.get(d_kind, 0), d_until) > (LIMIT_RANK.get(s_kind, 0), s_until)
        ))
        out["video_limit_kind"] = best_kind if best_kind in LIMIT_RANK else "LIMIT_REACHED"
        out["video_limit_until"] = max_until
        out["video_limit_window_sec"] = max(
            int(src.get("video_limit_window_sec") or 0),
            int((dst_existing or {}).get("video_limit_window_sec") or 0),
            max(0, max_until - now_ts),
        )
        out["video_limit_reset_known"] = bool(best_rec.get("video_limit_reset_known"))
        out["video_scheduled_task"] = bool(
            src.get("video_scheduled_task") or (dst_existing or {}).get("video_scheduled_task")
        )

    ts_merged = sorted({
        int(x)
        for x in (*(src.get("video_timestamps") or []), *((dst_existing or {}).get("video_timestamps") or []))
        if isinstance(x, (int, float)) and int(x) > now_ts - 86400
    })
    if ts_merged:
        out["video_timestamps"] = ts_merged

    normalize_cooldown_fields(out, target_kind, now_ts)
    return out, activate_on_target, {
        "dst_session_fresher": dst_session_fresher,
        "dst_cooldown_newer": dst_cooldown_newer,
    }


def find_target_match_index(
    src_acc: dict[str, Any],
    dst_accounts: list[dict[str, Any]],
    already_matched_indices: set[int],
) -> tuple[int | None, str | None, dict[str, Any] | None]:
    """Match ONLY on verified identity (`id` or auth cookie token).

    If NO verified identity matches, but a target account shares the same normalized
    `label`, DO NOT merge — return a conflict descriptor so both accounts stay untouched.
    Returns `(matched_index, match_reason, conflict_info)`.
    """
    src_id = str(src_acc.get("id") or "").strip()
    for idx, cand in enumerate(dst_accounts):
        if idx not in already_matched_indices and str(cand.get("id") or "").strip() == src_id:
            return idx, "id", None

    src_fps = _token_fingerprints(src_acc)
    if src_fps:
        for key in (ONE_TAP_COOKIE, DEVICE_COOKIE, "hatch_sess"):
            fp = src_fps.get(key)
            if not fp:
                continue
            for idx, cand in enumerate(dst_accounts):
                if idx in already_matched_indices:
                    continue
                if _token_fingerprints(cand).get(key) == fp:
                    return idx, f"cookie:{key}", None

    # Label-only collision check: NEVER auto-merge on label alone!
    src_lbl = _norm_label(src_acc.get("label"), src_id)
    if src_lbl:
        for idx, cand in enumerate(dst_accounts):
            if _norm_label(cand.get("label"), cand.get("id")) == src_lbl:
                return None, None, {
                    "source_id": src_id,
                    "target_id": str(cand.get("id") or ""),
                    "label": str(src_acc.get("label") or ""),
                    "reason": "label_collision_unverified_identity",
                }

    return None, None, None


# ---------------------------------------------------------------------------
# Optional FlowKit `production_muse_account_state` Mirroring
# ---------------------------------------------------------------------------
def _fk_state_key(account_id: str, provider_id: str) -> str:
    prov = provider_id.strip()
    return account_id if prov.upper() == "CLASSIC" else f"{prov}:{account_id}"


def _max_iso(a: str | None, b: str | None) -> str | None:
    if a and b:
        return a if a >= b else b
    return a or b


def _read_fk_state_row(conn: sqlite3.Connection, key: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM production_muse_account_state WHERE account_id=?", (key,)).fetchone()
    return dict(row) if row else None


def sync_flowkit_account_states(
    flowkit_db_path: Path,
    id_pairs: list[tuple[str, str, str]],
    *,
    src_provider_id: str,
    dst_provider_id: str,
    dry_run: bool,
) -> tuple[int, list[dict[str, Any]]]:
    """Mirror `production_muse_account_state` without losing fresher locks/cooldowns at dst."""
    if not flowkit_db_path.is_file() or not id_pairs:
        return 0, []
    conn = (
        sqlite3.connect(_sqlite_ro_uri(flowkit_db_path), uri=True, timeout=15.0)
        if dry_run
        else sqlite3.connect(str(flowkit_db_path), timeout=15.0)
    )
    conn.row_factory = sqlite3.Row
    try:
        tbl = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='production_muse_account_state'"
        ).fetchone()
        if not tbl:
            return 0, []
        cols = {r[1] for r in conn.execute("PRAGMA table_info(production_muse_account_state)").fetchall()}
        sample_cols = [
            c for c in (
                "account_id", "label", "cooldown_until", "cooldown_reason",
                "video_limit_until", "video_limit_kind", "weekly_video_limit_until",
                "weekly_video_limit_reset_known", "video_unblocked_at", "blocked_reason",
                "quota", "quota_checked_at", "last_assigned_at", "updated_at",
            )
            if c in cols
        ]
        mirrored = 0
        upserts: list[tuple[Any, ...]] = []
        fk_ledger: list[dict[str, Any]] = []
        for src_aid, dst_aid, label in id_pairs:
            s_key = _fk_state_key(src_aid, src_provider_id)
            d_key = _fk_state_key(dst_aid, dst_provider_id)
            s = _read_fk_state_row(conn, s_key)
            d = _read_fk_state_row(conn, d_key)
            if not s and not d:
                continue
            fk_ledger.append({
                "src_key": s_key,
                "dst_key": d_key,
                "dst_existed_before": d is not None,
                "dst_prev_row": d,
                "src_prev_row": s,
            })
            s_d = s or {}
            d_d = d or {}
            merged_wk = _max_iso(s_d.get("weekly_video_limit_until"), d_d.get("weekly_video_limit_until"))
            merged_vl = _max_iso(s_d.get("video_limit_until"), d_d.get("video_limit_until"))
            if merged_vl == s_d.get("video_limit_until") and s_d.get("video_limit_kind"):
                merged_vk = s_d.get("video_limit_kind")
            else:
                merged_vk = d_d.get("video_limit_kind") or s_d.get("video_limit_kind")
            merged_cd = _max_iso(s_d.get("cooldown_until"), d_d.get("cooldown_until"))
            merged_cr = s_d.get("cooldown_reason") if merged_cd == s_d.get("cooldown_until") else d_d.get("cooldown_reason")
            merged_blk = d_d.get("blocked_reason") or s_d.get("blocked_reason")
            merged_wk_known = int(bool(s_d.get("weekly_video_limit_reset_known") or d_d.get("weekly_video_limit_reset_known")))
            merged_unblk = _max_iso(s_d.get("video_unblocked_at"), d_d.get("video_unblocked_at"))

            if (d_d.get("quota_checked_at") or "") > (s_d.get("quota_checked_at") or "") and d_d.get("quota"):
                merged_q, merged_qa = d_d.get("quota"), d_d.get("quota_checked_at")
            elif s_d.get("quota"):
                merged_q, merged_qa = s_d.get("quota"), s_d.get("quota_checked_at")
            else:
                merged_q, merged_qa = d_d.get("quota"), d_d.get("quota_checked_at")

            record = {
                "account_id": d_key,
                "label": label or d_d.get("label") or s_d.get("label"),
                "cooldown_until": merged_cd,
                "cooldown_reason": merged_cr,
                "video_limit_until": merged_vl,
                "video_limit_kind": merged_vk,
                "weekly_video_limit_until": merged_wk,
                "weekly_video_limit_reset_known": merged_wk_known,
                "video_unblocked_at": merged_unblk,
                "blocked_reason": merged_blk,
                "quota": merged_q,
                "quota_checked_at": merged_qa,
                "last_assigned_at": d_d.get("last_assigned_at"),
                "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            }
            upserts.append(tuple(record[c] for c in sample_cols))
            mirrored += 1

        if upserts and not dry_run:
            placeholders = ",".join("?" * len(sample_cols))
            updates = ",".join(f"{c}=excluded.{c}" for c in sample_cols if c != "account_id")
            with conn:
                conn.executemany(
                    f"INSERT INTO production_muse_account_state ({','.join(sample_cols)}) "
                    f"VALUES ({placeholders}) ON CONFLICT(account_id) DO UPDATE SET {updates}",
                    upserts,
                )
        return mirrored, fk_ledger
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Backup & Data-Preserving Rollback Engine
# ---------------------------------------------------------------------------
def _expand_tracked_paths(tracked_paths: list[Path]) -> list[Path]:
    expanded: list[Path] = []
    seen_resolved: set[str] = set()
    for p in tracked_paths:
        candidates = [p]
        if p.suffix.lower() == ".db":
            candidates.extend([Path(str(p) + "-wal"), Path(str(p) + "-shm"), Path(str(p) + "-journal")])
        for c in candidates:
            key = os.path.normcase(str(c.resolve()))
            if key not in seen_resolved:
                seen_resolved.add(key)
                expanded.append(c)
    return expanded


def create_backup_bundle(tracked_paths: list[Path], backup_root: Path, meta: dict[str, Any]) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    bundle_dir = backup_root / f"mig-{stamp}"
    files_dir = bundle_dir / "files"
    files_dir.mkdir(parents=True, exist_ok=True)

    entries: list[dict[str, Any]] = []
    for idx, orig in enumerate(_expand_tracked_paths(tracked_paths)):
        existed = orig.is_file()
        entry: dict[str, Any] = {
            "index": idx,
            "original_path": str(orig.resolve()),
            "existed": existed,
            "backup_name": None,
            "sha256": None,
            "size": 0,
            "post_migration_exists": None,
            "post_migration_sha256": None,
        }
        if existed:
            bname = f"{idx:02d}_{orig.name}"
            bpath = files_dir / bname
            shutil.copy2(orig, bpath)
            digest = sha256_file(bpath)
            if digest != sha256_file(orig):
                raise MigrationError(f"Backup checksum mismatch while snapshotting {orig}")
            entry["backup_name"] = bname
            entry["sha256"] = digest
            entry["size"] = bpath.stat().st_size
        entries.append(entry)

    manifest = {
        "version": 2,
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "meta": meta,
        "entries": entries,
        "affected_accounts": [],
        "fk_ledger": [],
    }
    atomic_write_json(bundle_dir / "manifest.json", manifest, compact=False)
    return bundle_dir


def finalize_backup_manifest(
    bundle_dir: Path,
    *,
    affected_accounts: list[dict[str, Any]],
    fk_ledger: list[dict[str, Any]],
) -> None:
    manifest_path = bundle_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for e in manifest["entries"]:
        p = Path(e["original_path"])
        e["post_migration_exists"] = p.is_file()
        e["post_migration_sha256"] = sha256_file(p) if p.is_file() else None
    manifest["affected_accounts"] = affected_accounts
    manifest["fk_ledger"] = fk_ledger
    atomic_write_json(manifest_path, manifest, compact=False)


def _exact_file_restore(entries: list[dict[str, Any]], files_dir: Path, *, dry_run: bool) -> tuple[list[str], list[str]]:
    restored, removed = [], []
    ordered = sorted(
        entries,
        key=lambda x: (0 if any(str(x["original_path"]).endswith(s) for s in ("-wal", "-shm", "-journal")) else 1),
    )
    if not dry_run:
        for e in ordered:
            orig = Path(e["original_path"])
            if e.get("existed"):
                bpath = files_dir / str(e["backup_name"])
                orig.parent.mkdir(parents=True, exist_ok=True)
                fd, tmp_str = tempfile.mkstemp(prefix=".rb-", dir=str(orig.parent))
                os.close(fd)
                tmp = Path(tmp_str)
                try:
                    shutil.copy2(bpath, tmp)
                    os.replace(tmp, orig)
                finally:
                    if tmp.exists():
                        tmp.unlink(missing_ok=True)
                if sha256_file(orig) != e["sha256"]:
                    raise MigrationError(f"Post-rollback verification failed for {orig}")
                restored.append(str(orig))
            else:
                if orig.is_file():
                    orig.unlink()
                    removed.append(str(orig))
    else:
        for e in entries:
            if e.get("existed"):
                restored.append(e["original_path"])
            elif Path(e["original_path"]).is_file():
                removed.append(e["original_path"])
    return restored, removed


def _detect_post_migration_changes(entries: list[dict[str, Any]]) -> list[str]:
    changed: list[str] = []
    for e in entries:
        if e.get("post_migration_exists") is None:
            continue
        p = Path(e["original_path"])
        cur_exists = p.is_file()
        if cur_exists != bool(e["post_migration_exists"]):
            changed.append(e["original_path"])
            continue
        if cur_exists and sha256_file(p) != e.get("post_migration_sha256"):
            changed.append(e["original_path"])
    return changed


def _data_preserving_rollback(
    manifest: dict[str, Any],
    *,
    dry_run: bool,
    now_ts: int,
) -> dict[str, Any]:
    """Revert migration ownership while preserving ALL post-migration data:
    - HadesDev99 `tasks` table untouched
    - Accounts added or modified outside `affected_accounts` untouched
    - Post-migration rotated sessions, fresher quota, and new 1h/24h/168h cooldowns rescued back to source
    - FlowKit DB other tables (batches/jobs/clips/attempts) untouched; only affected `account_state` synced
    """
    meta = manifest["meta"]
    direction = meta["direction"]
    classic_json = Path(meta["classic_json"])
    hades_db = Path(meta["hades_db"])
    hades_bak = Path(meta["hades_backup_json"])
    hades_leg = Path(meta["hades_legacy_json"])
    fk_db = Path(meta["flowkit_db"]) if meta.get("flowkit_db") else None

    classic_accs = load_classic_accounts(classic_json)
    hades_accs = load_hades_accounts(hades_db, hades_bak, hades_leg)

    if direction == "classic-to-hades":
        src_accs, dst_accs = classic_accs, hades_accs
        src_kind, dst_kind = "classic", "hades"
    else:
        src_accs, dst_accs = hades_accs, classic_accs
        src_kind, dst_kind = "hades", "classic"

    src_by_id = {str(a["id"]): i for i, a in enumerate(src_accs)}
    dst_by_id = {str(a["id"]): i for i, a in enumerate(dst_accs)}

    rescued_sessions = 0
    rescued_cooldowns = 0
    reverted_accounts = 0
    removed_new_dst_ids: set[str] = set()

    for rec in manifest.get("affected_accounts") or []:
        sid = str(rec["source_id"])
        did = str(rec["target_id"])
        was_new_dst = bool(rec["was_new_on_target"])
        src_was_enabled = bool(rec["source_was_enabled"])
        dst_was_enabled = rec.get("target_was_enabled")

        s_idx = src_by_id.get(sid)
        d_idx = dst_by_id.get(did)
        if s_idx is not None and d_idx is not None:
            s_cur = src_accs[s_idx]
            d_cur = dst_accs[d_idx]
            # Rescue fresher session, quota, and newer/longer cooldowns from target back onto source!
            merged_back, _, flags = merge_account_records(
                d_cur,
                s_cur,
                target_kind=src_kind,
                now_ts=now_ts,
                preserve_target_enabled_override=src_was_enabled,
            )
            if _session_freshness_key(d_cur) > _session_freshness_key(s_cur):
                rescued_sessions += 1
            d_until = max(int(d_cur.get("video_limit_until") or 0), int(d_cur.get("video_cooldown_until") or 0))
            s_until = max(int(s_cur.get("video_limit_until") or 0), int(s_cur.get("video_cooldown_until") or 0))
            if d_until > now_ts and d_until > s_until:
                rescued_cooldowns += 1
            merged_back["id"] = sid
            src_accs[s_idx] = merged_back
            reverted_accounts += 1

            if was_new_dst:
                removed_new_dst_ids.add(did)
            else:
                d_reverted = dict(d_cur)
                d_reverted["enabled"] = bool(dst_was_enabled)
                if src_was_enabled and not bool(dst_was_enabled):
                    d_reverted["disabled_by_migration"] = True
                dst_accs[d_idx] = d_reverted
        elif s_idx is not None:
            s_cur = dict(src_accs[s_idx])
            s_cur["enabled"] = src_was_enabled
            s_cur.pop("disabled_by_migration", None)
            s_cur.pop("migrated_to", None)
            src_accs[s_idx] = s_cur
            reverted_accounts += 1

    if removed_new_dst_ids:
        dst_accs = [a for a in dst_accs if str(a["id"]) not in removed_new_dst_ids]

    final_classic, final_hades = (src_accs, dst_accs) if direction == "classic-to-hades" else (dst_accs, src_accs)

    fk_reverted = 0
    if fk_db is not None and fk_db.is_file() and manifest.get("fk_ledger"):
        conn = sqlite3.connect(str(fk_db), timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            tbl = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='production_muse_account_state'"
            ).fetchone()
            if tbl:
                cols = {r[1] for r in conn.execute("PRAGMA table_info(production_muse_account_state)").fetchall()}
                sample_cols = [
                    c for c in (
                        "account_id", "label", "cooldown_until", "cooldown_reason",
                        "video_limit_until", "video_limit_kind", "weekly_video_limit_until",
                        "weekly_video_limit_reset_known", "video_unblocked_at", "blocked_reason",
                        "quota", "quota_checked_at", "last_assigned_at", "updated_at",
                    )
                    if c in cols
                ]
                for item in manifest["fk_ledger"]:
                    s_key = item["src_key"]
                    d_key = item["dst_key"]
                    d_live = _read_fk_state_row(conn, d_key)
                    s_live = _read_fk_state_row(conn, s_key)
                    if d_live and s_live:
                        # Rescue newer cooldowns/locks from dst_key back into src_key
                        rescued = dict(s_live)
                        rescued["weekly_video_limit_until"] = _max_iso(
                            s_live.get("weekly_video_limit_until"), d_live.get("weekly_video_limit_until")
                        )
                        rescued["video_limit_until"] = _max_iso(
                            s_live.get("video_limit_until"), d_live.get("video_limit_until")
                        )
                        if rescued["video_limit_until"] == d_live.get("video_limit_until") and d_live.get("video_limit_kind"):
                            rescued["video_limit_kind"] = d_live.get("video_limit_kind")
                        rescued["cooldown_until"] = _max_iso(
                            s_live.get("cooldown_until"), d_live.get("cooldown_until")
                        )
                        rescued["blocked_reason"] = d_live.get("blocked_reason") or s_live.get("blocked_reason")
                        rescued["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                        if not dry_run:
                            placeholders = ",".join("?" * len(sample_cols))
                            updates = ",".join(f"{c}=excluded.{c}" for c in sample_cols if c != "account_id")
                            with conn:
                                conn.execute(
                                    f"INSERT INTO production_muse_account_state ({','.join(sample_cols)}) "
                                    f"VALUES ({placeholders}) ON CONFLICT(account_id) DO UPDATE SET {updates}",
                                    tuple(rescued.get(c) for c in sample_cols),
                                )
                    if not item.get("dst_existed_before") and d_live is not None:
                        if not dry_run:
                            with conn:
                                conn.execute("DELETE FROM production_muse_account_state WHERE account_id=?", (d_key,))
                    fk_reverted += 1
        finally:
            conn.close()

    if not dry_run:
        save_hades_accounts(hades_db, hades_bak, hades_leg, final_hades)
        atomic_write_json(classic_json, final_classic, compact=False)

    hades_task_count = 0
    if hades_db.is_file():
        conn = _open_hades_sqlite(hades_db)
        try:
            hades_task_count = int(conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0])
        finally:
            conn.close()

    return {
        "reverted_accounts": reverted_accounts,
        "removed_new_target_accounts": len(removed_new_dst_ids),
        "rescued_sessions": rescued_sessions,
        "rescued_cooldowns": rescued_cooldowns,
        "preserved_hades_tasks": hades_task_count,
        "flowkit_states_reverted": fk_reverted,
    }


def rollback_from_bundle(
    bundle_dir: Path,
    *,
    dry_run: bool = False,
    force_exact_restore: bool = False,
    now_ts: int | None = None,
) -> dict[str, Any]:
    manifest_path = bundle_dir / "manifest.json"
    if not manifest_path.is_file():
        raise MigrationError(f"Backup manifest not found: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files_dir = bundle_dir / "files"
    entries = manifest.get("entries") or []

    # Verify ALL backup checksums BEFORE touching any live file!
    for e in entries:
        if e.get("existed"):
            bpath = files_dir / str(e["backup_name"])
            if not bpath.is_file():
                raise MigrationError(f"Missing backup artifact: {bpath}")
            actual = sha256_file(bpath)
            if actual != e.get("sha256"):
                raise MigrationError(f"Corrupt backup artifact {bpath}: expected {e.get('sha256')}, got {actual}")

    post_changed = _detect_post_migration_changes(entries)
    if post_changed and not force_exact_restore and manifest.get("affected_accounts"):
        cur_ts = int(time.time() if now_ts is None else now_ts)
        dp = _data_preserving_rollback(manifest, dry_run=dry_run, now_ts=cur_ts)
        return {
            "ok": True,
            "dry_run": dry_run,
            "rollback_strategy": "data_preserving_merge",
            "post_migration_changed_files": post_changed,
            "bundle_dir": str(bundle_dir.resolve()),
            **dp,
        }

    restored, removed = _exact_file_restore(entries, files_dir, dry_run=dry_run)
    return {
        "ok": True,
        "dry_run": dry_run,
        "rollback_strategy": "exact_file_restore",
        "post_migration_changed_files": post_changed,
        "bundle_dir": str(bundle_dir.resolve()),
        "restored_files": restored,
        "removed_new_files": removed,
    }


# ---------------------------------------------------------------------------
# Selection & Core Bidirectional Migration Orchestrator
# ---------------------------------------------------------------------------
def select_source_accounts(
    src_accounts: list[dict[str, Any]],
    *,
    select_all: bool = False,
    selectors: list[str] | None = None,
    select_file: Path | None = None,
    only_enabled: bool = False,
    count: int | None = None,
) -> list[int]:
    tokens: list[str] = []
    for raw in selectors or []:
        for part in str(raw).split(","):
            s = part.strip()
            if s:
                tokens.append(s)
    if select_file is not None:
        for ln in select_file.read_text(encoding="utf-8").splitlines():
            s = ln.strip()
            if s and not s.startswith("#"):
                tokens.append(s)

    if not select_all and not tokens and not only_enabled and count is None:
        raise MigrationError("Must specify account selection (`--all`, `--select`, `--select-file`, `--only-enabled`, or `--count`).")

    want_exact = {t.lower() for t in tokens}
    matched_exact: set[str] = set()
    chosen_indices: list[int] = []

    for idx, acc in enumerate(src_accounts):
        if only_enabled and not acc.get("enabled", True):
            continue
        aid = str(acc.get("id") or "").strip().lower()
        lbl = str(acc.get("label") or "").strip().lower()
        if want_exact:
            hit = False
            if aid in want_exact:
                matched_exact.add(aid)
                hit = True
            if lbl in want_exact:
                matched_exact.add(lbl)
                hit = True
            if not hit:
                continue
        chosen_indices.append(idx)
        if count is not None and len(chosen_indices) >= count:
            break

    unresolved = sorted(want_exact - matched_exact)
    if unresolved:
        raise MigrationError(f"Requested account selector(s) not found in source: {', '.join(unresolved[:20])}")
    return chosen_indices


def run_migration(
    *,
    direction: str,
    classic_path: Path,
    hades_path: Path,
    backup_root: Path,
    select_all: bool = False,
    selectors: list[str] | None = None,
    select_file: Path | None = None,
    only_enabled: bool = False,
    count: int | None = None,
    flowkit_db_path: Path | None = None,
    hades_provider_id: str = "HADESDEV99",
    keep_source_enabled: bool = False,
    dry_run: bool = False,
    now_ts: int | None = None,
) -> dict[str, Any]:
    if direction not in ("classic-to-hades", "hades-to-classic"):
        raise MigrationError(f"Unsupported direction: {direction}")

    cur_ts = int(time.time() if now_ts is None else now_ts)
    classic_json = resolve_classic_accounts_path(classic_path)
    hades_db, hades_backup_json, hades_legacy_json = resolve_hades_paths(hades_path)

    classic_accs = load_classic_accounts(classic_json)
    hades_accs = load_hades_accounts(hades_db, hades_backup_json, hades_legacy_json)

    if direction == "classic-to-hades":
        src_accs, dst_accs = classic_accs, hades_accs
        target_kind = "hades"
        src_prov, dst_prov = "CLASSIC", hades_provider_id
    else:
        src_accs, dst_accs = hades_accs, classic_accs
        target_kind = "classic"
        src_prov, dst_prov = hades_provider_id, "CLASSIC"

    selected_indices = select_source_accounts(
        src_accs,
        select_all=select_all,
        selectors=selectors,
        select_file=select_file,
        only_enabled=only_enabled,
        count=count,
    )

    new_src_accs = [dict(a) for a in src_accs]
    new_dst_accs = [dict(a) for a in dst_accs]
    matched_dst_indices: set[int] = set()

    inserted_count = 0
    merged_existing_count = 0
    dedup_reasons: dict[str, int] = {}
    conflicts: list[dict[str, Any]] = []
    activated_on_target = 0
    kept_locked_disabled = 0
    deactivated_on_source = 0
    preserved_fresher_target_sessions = 0
    preserved_newer_target_cooldowns = 0
    cooldown_summary = {"WEEKLY_VIDEO_LIMIT": 0, "LIMIT_REACHED": 0, "HOURLY_VIDEO_LIMIT": 0}
    proxies_preserved = 0
    one_tap_preserved = 0
    fk_id_pairs: list[tuple[str, str, str]] = []
    affected_accounts: list[dict[str, Any]] = []

    for s_idx in selected_indices:
        s_acc = new_src_accs[s_idx]
        d_idx, match_reason, conflict = find_target_match_index(s_acc, new_dst_accs, matched_dst_indices)
        if conflict is not None:
            # Ambiguous label-only collision: report conflict & keep BOTH source and target untouched!
            conflicts.append(conflict)
            continue

        dst_existing = new_dst_accs[d_idx] if d_idx is not None else None
        was_new_dst = dst_existing is None
        src_was_enabled = bool(s_acc.get("enabled", True))
        dst_was_enabled = bool(dst_existing.get("enabled", True)) if dst_existing is not None else None

        merged_rec, will_activate, flags = merge_account_records(
            s_acc,
            dst_existing,
            target_kind=target_kind,
            now_ts=cur_ts,
        )
        if flags["dst_session_fresher"]:
            preserved_fresher_target_sessions += 1
        if flags["dst_cooldown_newer"]:
            preserved_newer_target_cooldowns += 1

        if d_idx is not None:
            matched_dst_indices.add(d_idx)
            new_dst_accs[d_idx] = merged_rec
            merged_existing_count += 1
            dedup_reasons[match_reason or "id"] = dedup_reasons.get(match_reason or "id", 0) + 1
        else:
            matched_dst_indices.add(len(new_dst_accs))
            new_dst_accs.append(merged_rec)
            inserted_count += 1

        if will_activate:
            activated_on_target += 1
        else:
            kept_locked_disabled += 1

        if isinstance(merged_rec.get("proxy"), dict) and merged_rec["proxy"].get("server"):
            proxies_preserved += 1
        if (merged_rec.get("cookies") or {}).get(ONE_TAP_COOKIE):
            one_tap_preserved += 1
        vk = merged_rec.get("video_limit_kind")
        if vk in cooldown_summary and int(merged_rec.get("video_limit_until") or 0) > cur_ts:
            cooldown_summary[vk] += 1

        if not keep_source_enabled and s_acc.get("enabled", True):
            s_updated = dict(s_acc)
            s_updated["enabled"] = False
            s_updated["disabled_by_migration"] = True
            s_updated["migrated_to"] = dst_prov
            new_src_accs[s_idx] = s_updated
            deactivated_on_source += 1

        affected_accounts.append({
            "source_id": str(s_acc["id"]),
            "target_id": str(merged_rec["id"]),
            "was_new_on_target": was_new_dst,
            "source_was_enabled": src_was_enabled,
            "target_was_enabled": dst_was_enabled,
        })
        fk_id_pairs.append((str(s_acc["id"]), str(merged_rec["id"]), str(merged_rec.get("label") or "")))

    backup_bundle_path: str | None = None
    fk_mirrored = 0
    fk_ledger: list[dict[str, Any]] = []

    if flowkit_db_path is not None and flowkit_db_path.is_file():
        fk_mirrored, fk_ledger = sync_flowkit_account_states(
            flowkit_db_path,
            fk_id_pairs,
            src_provider_id=src_prov,
            dst_provider_id=dst_prov,
            dry_run=True,
        )

    if not dry_run:
        tracked = [classic_json, hades_db, hades_backup_json, hades_legacy_json]
        if flowkit_db_path is not None:
            tracked.append(flowkit_db_path)
        bundle = create_backup_bundle(
            tracked,
            backup_root,
            meta={
                "direction": direction,
                "selected_count": len(selected_indices),
                "conflict_count": len(conflicts),
                "src_provider": src_prov,
                "dst_provider": dst_prov,
                "classic_json": str(classic_json.resolve()),
                "hades_db": str(hades_db.resolve()),
                "hades_backup_json": str(hades_backup_json.resolve()),
                "hades_legacy_json": str(hades_legacy_json.resolve()),
                "flowkit_db": str(flowkit_db_path.resolve()) if flowkit_db_path is not None else None,
            },
        )
        backup_bundle_path = str(bundle.resolve())

        if direction == "classic-to-hades":
            final_classic, final_hades = new_src_accs, new_dst_accs
        else:
            final_classic, final_hades = new_dst_accs, new_src_accs

        try:
            save_hades_accounts(hades_db, hades_backup_json, hades_legacy_json, final_hades)
            atomic_write_json(classic_json, final_classic, compact=False)
            if flowkit_db_path is not None and flowkit_db_path.is_file():
                fk_mirrored, fk_ledger = sync_flowkit_account_states(
                    flowkit_db_path,
                    fk_id_pairs,
                    src_provider_id=src_prov,
                    dst_provider_id=dst_prov,
                    dry_run=False,
                )
        except Exception as exc:
            # Automatic all-or-nothing rollback on ANY mid-migration failure!
            rollback_from_bundle(bundle, force_exact_restore=True)
            raise MigrationError(
                f"Mid-migration write failed ({type(exc).__name__}: {exc}); "
                f"automatically rolled back all stores from {backup_bundle_path}"
            ) from exc

        finalize_backup_manifest(bundle, affected_accounts=affected_accounts, fk_ledger=fk_ledger)

    return {
        "ok": True,
        "dry_run": dry_run,
        "direction": direction,
        "source_total_before": len(src_accs),
        "target_total_before": len(dst_accs),
        "selected_count": len(selected_indices),
        "migrated_count": inserted_count + merged_existing_count,
        "inserted_new": inserted_count,
        "merged_existing_dedup": merged_existing_count,
        "dedup_by": dedup_reasons,
        "conflict_count": len(conflicts),
        "conflicts": conflicts,
        "target_total_after": len(new_dst_accs),
        "activated_on_target": activated_on_target,
        "kept_locked_or_disabled": kept_locked_disabled,
        "deactivated_on_source": deactivated_on_source,
        "preserved_fresher_target_sessions": preserved_fresher_target_sessions,
        "preserved_newer_target_cooldowns": preserved_newer_target_cooldowns,
        "proxies_preserved": proxies_preserved,
        "one_tap_preserved": one_tap_preserved,
        "active_cooldowns_preserved": cooldown_summary,
        "flowkit_states_mirrored": fk_mirrored,
        "backup_dir": backup_bundle_path,
    }


def _build_cli() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Muse2API Classic <-> HadesDev99 Safe Account Migrator")
    sub = p.add_subparsers(dest="cmd", required=True)

    mig = sub.add_parser("migrate", help="Migrate accounts between Classic and HadesDev99")
    mig.add_argument("--direction", required=True, choices=("classic-to-hades", "hades-to-classic"))
    mig.add_argument("--classic", required=True, type=Path, help="Classic gateway root dir or data/accounts.json")
    mig.add_argument("--hades", required=True, type=Path, help="HadesDev99 gateway root dir or data/muse2api.db")
    mig.add_argument("--backup-root", required=True, type=Path, help="Directory to store atomic backup bundles")
    mig.add_argument("--flowkit-db", type=Path, default=None, help="Optional flow_agent.db for account_state mirroring")
    mig.add_argument("--hades-provider-id", default="HADESDEV99", help="FlowKit provider ID (default: HADESDEV99)")
    mig.add_argument("--all", action="store_true", dest="select_all", help="Select all accounts from source")
    mig.add_argument("--select", action="append", default=[], help="Account ID or email/label (repeatable or comma-separated)")
    mig.add_argument("--select-file", type=Path, default=None, help="Text file of account IDs or labels (1 per line)")
    mig.add_argument("--only-enabled", action="store_true", help="Select only enabled accounts from source")
    mig.add_argument("--count", type=int, default=None, help="Maximum number of matching accounts to migrate")
    mig.add_argument("--keep-source-enabled", action="store_true", help="Do NOT disable migrated accounts on source (not recommended)")
    mig.add_argument("--dry-run", action="store_true", help="Simulate without writing any file or creating backups")

    rb = sub.add_parser("rollback", help="Restore stores from a migration backup bundle")
    rb.add_argument("--backup-dir", required=True, type=Path, help="Path to mig-<timestamp> backup directory")
    rb.add_argument("--force-exact-restore", action="store_true", help="Overwrite files even if post-migration changes exist")
    rb.add_argument("--dry-run", action="store_true", help="Verify backup checksums without restoring")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_cli().parse_args(argv)
    if args.cmd == "migrate":
        report = run_migration(
            direction=args.direction,
            classic_path=args.classic,
            hades_path=args.hades,
            backup_root=args.backup_root,
            select_all=args.select_all,
            selectors=args.select,
            select_file=args.select_file,
            only_enabled=args.only_enabled,
            count=args.count,
            flowkit_db_path=args.flowkit_db,
            hades_provider_id=args.hades_provider_id,
            keep_source_enabled=args.keep_source_enabled,
            dry_run=args.dry_run,
        )
    else:
        report = rollback_from_bundle(
            args.backup_dir,
            dry_run=args.dry_run,
            force_exact_restore=args.force_exact_restore,
        )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
