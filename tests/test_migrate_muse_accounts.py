"""Offline 150-account round-trip + final 3 safety checks for migrate_muse_accounts.py.

Covers:
1. Verified-identity dedup ONLY (`id` or auth cookie token). Label-only collisions with
   unverified identity report `conflicts` and leave both source & target untouched.
2. Repeat migrations never overwrite fresher sessions (`cookies`/`cookies_exp`/`ok`),
   fresher quota, or newer/longer 1h/24h/168h cooldowns at target.
3. Mid-migration failure auto-rollbacks all stores atomically, AND rollback after
   post-migration activity preserves post-migration tasks, newly added accounts,
   FlowKit tables, rotated sessions, and new cooldowns without data loss.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import migrate_muse_accounts as mig


FIXED_NOW = 1_800_000_000


def _iso_from_ts(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _make_synthetic_classic_account(idx: int, now_ts: int = FIXED_NOW) -> dict:
    aid = f"c1a551c{idx:05x}"
    email = f"sim.user{idx:03d}@example.test"
    cookies = {
        "hatch_sess": f"syn_sess_classic_{idx:03d}_v1",
        "hatch_vml": f"syn_vml_classic_{idx:03d}_v1",
        "hatch_gw": f"syn_gw_{idx:03d}",
        "hatch_native_auth_device": f"syn_dev_{idx:03d}_v1",
        "__Host-hatch_one_tap": f"syn_onetap_{idx:03d}_v1",
        "datr": f"syn_datr_{idx:03d}",
    }
    cookies_exp = {
        "hatch_sess": now_ts + 25 * 86400,
        "hatch_vml": now_ts + 36 * 3600,
        "hatch_native_auth_device": now_ts + 25 * 86400,
        "__Host-hatch_one_tap": now_ts + 80 * 86400,
    }
    if idx % 5 == 0:
        cookies["hatch_native_auth_csrf"] = f"ephemeral_csrf_{idx}"
        cookies["oauth_csrf_token"] = f"ephemeral_oauth_{idx}"
        cookies_exp["hatch_native_auth_csrf"] = now_ts + 300

    acc: dict = {
        "id": aid,
        "label": email,
        "cookies": cookies,
        "cookies_exp": cookies_exp,
        "expires_at": cookies_exp["hatch_vml"],
        "expiry_anchor": now_ts - 3600,
        "enabled": True,
        "created_at": now_ts - 86400 * 5,
        "last_used": float(now_ts - 600 - idx),
        "last_keepalive": now_ts - 1800,
        "synced_at": now_ts - 1200,
        "checked_at": now_ts - 1200,
        "use_count": idx % 17,
        "ok": True,
        "note": "会话有效 · 自动保活",
        "quota": {
            "found": True,
            "plan": "Free plan",
            "weekly_reset": "Dec 30",
            "weekly_used_pct": idx % 95,
            "extra_left": "1.5B tokens left",
            "checked_at": now_ts - 900,
        },
    }

    if idx < 30:
        acc["proxy"] = {
            "server": f"http://127.0.0.1:{24000 + idx}",
            "username": f"px_user_{idx:03d}",
            "password": f"px_secret_pw_{idx:03d}",
        }
        acc["proxy_status"] = {"ok": True, "ip": f"198.51.100.{(idx % 200) + 1}"}

    if 80 <= idx < 105:
        acc["video_limit_kind"] = "WEEKLY_VIDEO_LIMIT"
        acc["video_limit_until"] = now_ts + (7 * 86400 - idx * 60)
        acc["video_limit_window_sec"] = 7 * 86400
        acc["video_limit_reset_known"] = bool(idx % 2 == 0)
        acc["video_scheduled_task"] = bool(idx % 3 == 0)
    elif 105 <= idx < 110:
        acc["video_limit_kind"] = "WEEKLY_VIDEO_LIMIT"
        acc["video_limit_until"] = now_ts + 4 * 3600
        acc["video_limit_window_sec"] = 6 * 3600
        acc["video_limit_reset_known"] = False
        acc["video_scheduled_task"] = True
    elif 110 <= idx < 120:
        acc["video_limit_kind"] = "LIMIT_REACHED"
        acc["video_limit_until"] = now_ts + 20 * 3600
        acc["video_limit_window_sec"] = 24 * 3600
        acc["video_limit_reset_known"] = False
        acc["video_scheduled_task"] = False
    elif 120 <= idx < 130:
        acc["video_limit_kind"] = "HOURLY_VIDEO_LIMIT"
        acc["video_limit_until"] = now_ts + 45 * 60
        acc["video_limit_window_sec"] = 3600
        acc["video_limit_reset_known"] = False
        acc["video_scheduled_task"] = False
    elif 130 <= idx < 140:
        acc["enabled"] = False
        if idx < 135:
            acc["ok"] = False
            acc["note"] = "REFUSAL_REGION: unavailable in country"
        else:
            acc["ok"] = True
            acc["note"] = "disabled by operator"
    elif 140 <= idx < 150:
        acc["enabled"] = True
        acc["ok"] = False
        acc["note"] = "保活认证失败"

    return acc


def _init_flowkit_state_db(db_path: Path, classic_accs: list[dict], now_ts: int) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE production_muse_account_state (
            account_id TEXT PRIMARY KEY,
            label TEXT,
            cooldown_until TEXT,
            cooldown_reason TEXT,
            video_limit_until TEXT,
            video_limit_kind TEXT,
            weekly_video_limit_until TEXT,
            weekly_video_limit_reset_known INTEGER NOT NULL DEFAULT 0,
            video_unblocked_at TEXT,
            blocked_reason TEXT,
            quota TEXT,
            quota_checked_at TEXT,
            last_assigned_at TEXT,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE TABLE production_clip (id TEXT PRIMARY KEY, status TEXT NOT NULL, note TEXT)"
    )
    rows = []
    for idx, acc in enumerate(classic_accs):
        aid = acc["id"]
        lbl = acc["label"]
        blk = "REFUSAL_REGION" if 130 <= idx < 135 else None
        wk_until = _iso_from_ts(acc["video_limit_until"]) if acc.get("video_limit_kind") == "WEEKLY_VIDEO_LIMIT" else None
        vl_until = (
            _iso_from_ts(acc["video_limit_until"])
            if acc.get("video_limit_kind") in ("LIMIT_REACHED", "HOURLY_VIDEO_LIMIT")
            else None
        )
        vl_kind = acc.get("video_limit_kind") if vl_until else None
        if blk or wk_until or vl_until:
            rows.append((
                aid, lbl, None, None, vl_until, vl_kind, wk_until,
                int(bool(acc.get("video_limit_reset_known"))), None, blk,
                json.dumps(acc["quota"]), _iso_from_ts(now_ts - 900), None, _iso_from_ts(now_ts - 600),
            ))
    with conn:
        conn.executemany(
            "INSERT INTO production_muse_account_state VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )
    conn.close()


def _seed_prepopulated_hades(hades_dir: Path, classic_accs: list[dict], now_ts: int) -> list[dict]:
    """25 pre-existing Hades accounts:
    - 10 exclusive Hades accounts
    - 8 verified overlap by exact `id` (acc 0..7)
    - 5 AMBIGUOUS label-only collisions (acc 10..14: different ID + disjoint tokens -> MUST CONFLICT, NEVER MERGE!)
    - 2 verified overlap by `__Host-hatch_one_tap` token (acc 20..21)
    """
    pre_accs: list[dict] = []

    for j in range(10):
        pre_accs.append({
            "id": f"hade50n1y{j:03x}",
            "label": f"hades.exclusive{j:02d}@example.test",
            "cookies": {
                "hatch_sess": f"syn_hades_only_sess_{j:02d}",
                "__Host-hatch_one_tap": f"syn_hades_only_ot_{j:02d}",
            },
            "cookies_exp": {
                "hatch_sess": now_ts + 20 * 86400,
                "__Host-hatch_one_tap": now_ts + 70 * 86400,
            },
            "expires_at": now_ts + 2 * 86400,
            "enabled": True,
            "created_at": now_ts - 86400 * 3,
            "synced_at": now_ts - 500,
            "ok": True,
            "note": "hades native",
        })

    for i in range(8):
        base = dict(classic_accs[i])
        base["cookies"] = {"hatch_sess": f"stale_hades_sess_{i}"}
        base["cookies_exp"] = {"hatch_sess": now_ts + 5 * 86400}
        base["synced_at"] = now_ts - 86400 * 10
        base["last_keepalive"] = now_ts - 86400 * 10
        base["checked_at"] = now_ts - 86400 * 10
        base["quota"] = {"found": True, "weekly_used_pct": 88, "checked_at": now_ts - 86400 * 10}
        base["enabled"] = False
        base["disabled_by_migration"] = True
        pre_accs.append(base)

    # 5 label-only collisions with DISJOINT IDs and DISJOINT cookies (unverified identity -> CONFLICT!)
    for k, i in enumerate(range(10, 15)):
        pre_accs.append({
            "id": f"hpre1b1{k:05x}",
            "label": classic_accs[i]["label"].upper(),
            "cookies": {
                "hatch_sess": f"completely_different_account_sess_{k}",
                "__Host-hatch_one_tap": f"completely_different_account_ot_{k}",
            },
            "cookies_exp": {
                "hatch_sess": now_ts + 20 * 86400,
                "__Host-hatch_one_tap": now_ts + 70 * 86400,
            },
            "enabled": True,
            "created_at": now_ts - 86400 * 8,
            "synced_at": now_ts - 86400 * 8,
            "ok": True,
            "note": "other account sharing label",
        })

    # 2 verified matches by __Host-hatch_one_tap cookie token (acc 20..21)
    for k, i in enumerate(range(20, 22)):
        pre_accs.append({
            "id": f"hpret0k{k:05x}",
            "label": f"hpret0k{k:05x}",
            "cookies": {
                "hatch_sess": f"older_tok_sess_{k}",
                "__Host-hatch_one_tap": classic_accs[i]["cookies"]["__Host-hatch_one_tap"],
            },
            "cookies_exp": {
                "hatch_sess": now_ts + 2 * 86400,
                "__Host-hatch_one_tap": now_ts + 40 * 86400,
            },
            "enabled": False,
            "disabled_by_migration": True,
            "created_at": now_ts - 86400 * 7,
            "synced_at": now_ts - 86400 * 7,
            "ok": True,
        })

    hdb, hbak, hleg = mig.resolve_hades_paths(hades_dir)
    mig.save_hades_accounts(hdb, hbak, hleg, pre_accs)
    return pre_accs


def test_150_accounts_verified_identity_conflicts_round_trip_and_exact_rollback(tmp_path: Path):
    classic_dir = tmp_path / "classic_gw"
    hades_dir = tmp_path / "hades_gw"
    backup_root = tmp_path / "backups"
    fk_db = tmp_path / "flow_agent.db"

    classic_accs = [_make_synthetic_classic_account(i, FIXED_NOW) for i in range(150)]
    classic_json = mig.resolve_classic_accounts_path(classic_dir)
    mig.atomic_write_json(classic_json, classic_accs, compact=False)
    _seed_prepopulated_hades(hades_dir, classic_accs, FIXED_NOW)
    _init_flowkit_state_db(fk_db, classic_accs, FIXED_NOW)

    hdb, hbak, _ = mig.resolve_hades_paths(hades_dir)
    pre_hashes = {
        "classic": mig.sha256_file(classic_json),
        "hades_db": mig.sha256_file(hdb),
        "hades_bak": mig.sha256_file(hbak),
        "fk_db": mig.sha256_file(fk_db),
    }

    # --- A. DRY-RUN: detects 5 label-only conflicts, writes zero bytes, leaks zero secrets ---
    cli_proc = subprocess.run(
        [
            sys.executable, "-B", str(Path(mig.__file__).resolve()),
            "migrate",
            "--direction", "classic-to-hades",
            "--classic", str(classic_dir),
            "--hades", str(hades_dir),
            "--backup-root", str(backup_root),
            "--flowkit-db", str(fk_db),
            "--all",
            "--dry-run",
        ],
        capture_output=True, text=True, encoding="utf-8", check=True,
    )
    assert "syn_sess_classic_" not in cli_proc.stdout
    assert "syn_onetap_" not in cli_proc.stdout
    assert "px_secret_pw_" not in cli_proc.stdout
    dry_report = json.loads(cli_proc.stdout)
    assert dry_report["selected_count"] == 150
    assert dry_report["conflict_count"] == 5
    assert dry_report["migrated_count"] == 145
    assert dry_report["inserted_new"] == 135
    assert dry_report["merged_existing_dedup"] == 10
    assert dry_report["dedup_by"] == {"id": 8, "cookie:__Host-hatch_one_tap": 2}
    assert dry_report["target_total_after"] == 160  # 25 pre-existing + 135 new (5 conflicts NOT inserted/merged!)
    assert {c["reason"] for c in dry_report["conflicts"]} == {"label_collision_unverified_identity"}
    assert mig.sha256_file(classic_json) == pre_hashes["classic"]
    assert mig.sha256_file(hdb) == pre_hashes["hades_db"]

    # --- B. Full Forward Migration: 145 migrated, 5 label-only conflicts untouched on BOTH sides ---
    fwd_res = mig.run_migration(
        direction="classic-to-hades",
        classic_path=classic_dir,
        hades_path=hades_dir,
        backup_root=backup_root,
        select_all=True,
        flowkit_db_path=fk_db,
        now_ts=FIXED_NOW,
    )
    assert fwd_res["conflict_count"] == 5
    assert fwd_res["migrated_count"] == 145
    assert fwd_res["target_total_after"] == 160
    assert fwd_res["activated_on_target"] == 135
    assert fwd_res["kept_locked_or_disabled"] == 10

    c_after = mig.load_classic_accounts(classic_json)
    h_after = mig.load_hades_accounts(hdb, hbak, hades_dir / "data/accounts.json")
    c_by_id = {a["id"]: a for a in c_after}
    h_by_id = {a["id"]: a for a in h_after}

    # Verify all 5 label-only conflicting accounts remained 100% UNTOUCHED on BOTH Classic and Hades!
    for k, i in enumerate(range(10, 15)):
        c_conf = c_by_id[classic_accs[i]["id"]]
        h_conf = h_by_id[f"hpre1b1{k:05x}"]
        assert c_conf["enabled"] is True and not c_conf.get("disabled_by_migration")
        assert c_conf["cookies"]["hatch_sess"] == f"syn_sess_classic_{i:03d}_v1"
        assert h_conf["enabled"] is True
        assert h_conf["cookies"]["hatch_sess"] == f"completely_different_account_sess_{k}"
        assert h_conf["note"] == "other account sharing label"

    # Zero split-brain among all 145 migrated accounts!
    conflict_ids = {classic_accs[i]["id"] for i in range(10, 15)}
    for acc in c_after:
        if acc["id"] not in conflict_ids:
            assert acc["enabled"] is False

    # Verify real HadesDev99 Store loads all 160 accounts cleanly (on an isolated copy so hdb stays pristine)
    repo_root = Path(__file__).resolve().parents[1]
    src_store = repo_root / "src" / "muse2api" / "store.py"
    if src_store.is_file():
        probe_dir = tmp_path / "hades_probe_copy" / "data"
        probe_dir.mkdir(parents=True, exist_ok=True)
        probe_db = probe_dir / "muse2api.db"
        probe_db.write_bytes(hdb.read_bytes())
        probe_code = (
            "import json, sys; from types import SimpleNamespace; "
            f"sys.path.insert(0, {str(repo_root / 'src')!r}); "
            "from muse2api import store as hstore; "
            f"cfg = SimpleNamespace(data_dir={str(probe_dir)!r}, sqlite_path={str(probe_db)!r}, "
            f"accounts_file={str(probe_dir / 'accounts.json')!r}, tasks_file={str(probe_dir / 'tasks.json')!r}, max_tasks=500); "
            "s = hstore.Store(cfg); items = s.list_accounts(); s._db.close(); "
            "print(json.dumps({'count': len(items), 'cooling': sum(1 for a in items if a.get('video_cooldown_until'))}))"
        )
        pr = subprocess.run([sys.executable, "-B", "-c", probe_code], capture_output=True, text=True, check=True)
        out = json.loads(pr.stdout)
        assert out["count"] == 160 and out["cooling"] == 50

    # --- C. Round-Trip Return (145 migrated accounts back to Classic) ---
    migrated_hades_ids = [
        (f"hpret0k{i - 20:05x}" if i in (20, 21) else classic_accs[i]["id"])
        for i in range(150) if i not in range(10, 15)
    ]
    ret_res = mig.run_migration(
        direction="hades-to-classic",
        classic_path=classic_dir,
        hades_path=hades_dir,
        backup_root=backup_root,
        selectors=migrated_hades_ids,
        flowkit_db_path=fk_db,
        now_ts=FIXED_NOW + 60,
    )
    assert ret_res["conflict_count"] == 0
    assert ret_res["migrated_count"] == 145
    assert ret_res["inserted_new"] == 0
    assert ret_res["merged_existing_dedup"] == 145
    assert ret_res["target_total_after"] == 150

    # Immediate exact rollback (zero post-migration changes -> exact_file_restore!)
    rb = mig.rollback_from_bundle(Path(ret_res["backup_dir"]))
    assert rb["rollback_strategy"] == "exact_file_restore"
    rb_fwd = mig.rollback_from_bundle(Path(fwd_res["backup_dir"]))
    assert rb_fwd["rollback_strategy"] == "exact_file_restore"
    assert mig.sha256_file(classic_json) == pre_hashes["classic"]
    assert mig.sha256_file(hdb) == pre_hashes["hades_db"]
    assert mig.sha256_file(hbak) == pre_hashes["hades_bak"]
    assert mig.sha256_file(fk_db) == pre_hashes["fk_db"]


def test_repeat_migration_never_overwrites_fresher_target_session_or_cooldown(tmp_path: Path):
    classic_dir = tmp_path / "classic_gw"
    hades_dir = tmp_path / "hades_gw"
    backup_root = tmp_path / "backups"
    fk_db = tmp_path / "flow_agent.db"

    accs = [_make_synthetic_classic_account(i, FIXED_NOW) for i in range(25)]
    # Make acc 3 initially ok=False on Classic, acc 4 have short 1h cooldown on Classic
    accs[3]["ok"] = False
    accs[3]["note"] = "old auth hiccup"
    accs[4]["video_limit_kind"] = "HOURLY_VIDEO_LIMIT"
    accs[4]["video_limit_until"] = FIXED_NOW + 30 * 60
    accs[4]["video_limit_window_sec"] = 3600

    classic_json = mig.resolve_classic_accounts_path(classic_dir)
    mig.atomic_write_json(classic_json, accs, compact=False)
    _init_flowkit_state_db(fk_db, accs, FIXED_NOW)

    # First migration Classic -> Hades
    mig.run_migration(
        direction="classic-to-hades",
        classic_path=classic_dir,
        hades_path=hades_dir,
        backup_root=backup_root,
        select_all=True,
        flowkit_db_path=fk_db,
        now_ts=FIXED_NOW,
    )

    # Now Hades runs live:
    # - acc 0: One-Tap rotates hatch_sess (+30d) & __Host-hatch_one_tap (+90d) & fresher quota
    # - acc 1: /api/session renews hatch_vml (+48h) & updates last_keepalive (synced_at unchanged!)
    # - acc 2: hits NEW 168h WEEKLY_VIDEO_LIMIT on Hades
    # - acc 3: recovers ok=True with fresher session
    # - acc 4: escalates from 1h HOURLY_VIDEO_LIMIT -> 24h LIMIT_REACHED on Hades
    hdb, hbak, hleg = mig.resolve_hades_paths(hades_dir)
    h_live = mig.load_hades_accounts(hdb, hbak, hleg)
    h_by_id = {a["id"]: a for a in h_live}

    h_by_id[accs[0]["id"]]["cookies"]["hatch_sess"] = "syn_sess_ROTATED_ON_HADES_000"
    h_by_id[accs[0]["id"]]["cookies"]["__Host-hatch_one_tap"] = "syn_ot_ROTATED_ON_HADES_000"
    h_by_id[accs[0]["id"]]["cookies_exp"]["hatch_sess"] = FIXED_NOW + 30 * 86400
    h_by_id[accs[0]["id"]]["cookies_exp"]["__Host-hatch_one_tap"] = FIXED_NOW + 90 * 86400
    h_by_id[accs[0]["id"]]["quota"] = {"found": True, "weekly_used_pct": 12, "checked_at": FIXED_NOW + 5000}

    h_by_id[accs[1]["id"]]["cookies"]["hatch_vml"] = "syn_vml_RENEWED_ON_HADES_001"
    h_by_id[accs[1]["id"]]["cookies_exp"]["hatch_vml"] = FIXED_NOW + 48 * 3600
    h_by_id[accs[1]["id"]]["last_keepalive"] = FIXED_NOW + 5000

    h_by_id[accs[2]["id"]]["video_limit_kind"] = "WEEKLY_VIDEO_LIMIT"
    h_by_id[accs[2]["id"]]["video_limit_until"] = FIXED_NOW + 7 * 86400 + 2000
    h_by_id[accs[2]["id"]]["video_limit_window_sec"] = 7 * 86400
    h_by_id[accs[2]["id"]]["video_cooldown_until"] = FIXED_NOW + 7 * 86400 + 2000
    h_by_id[accs[2]["id"]]["video_cooldown_reason"] = "WEEKLY_VIDEO_LIMIT"

    h_by_id[accs[3]["id"]]["ok"] = True
    h_by_id[accs[3]["id"]]["note"] = "recovered on hades"
    h_by_id[accs[3]["id"]]["cookies"]["hatch_sess"] = "syn_sess_RECOVERED_003"
    h_by_id[accs[3]["id"]]["cookies_exp"]["hatch_sess"] = FIXED_NOW + 29 * 86400
    h_by_id[accs[3]["id"]]["synced_at"] = FIXED_NOW + 4000

    h_by_id[accs[4]["id"]]["video_limit_kind"] = "LIMIT_REACHED"
    h_by_id[accs[4]["id"]]["video_limit_until"] = FIXED_NOW + 24 * 3600 + 1000
    h_by_id[accs[4]["id"]]["video_limit_window_sec"] = 24 * 3600
    h_by_id[accs[4]["id"]]["video_cooldown_until"] = FIXED_NOW + 24 * 3600 + 1000
    h_by_id[accs[4]["id"]]["video_cooldown_reason"] = "LIMIT_REACHED"

    mig.save_hades_accounts(hdb, hbak, hleg, h_live)

    # REPEAT migration Classic -> Hades with STALE Classic data!
    rep = mig.run_migration(
        direction="classic-to-hades",
        classic_path=classic_dir,
        hades_path=hades_dir,
        backup_root=backup_root,
        select_all=True,
        flowkit_db_path=fk_db,
        now_ts=FIXED_NOW + 5000,
    )
    assert rep["inserted_new"] == 0
    assert rep["merged_existing_dedup"] == 25
    assert rep["preserved_fresher_target_sessions"] >= 3
    assert rep["preserved_newer_target_cooldowns"] == 2

    h_after = {a["id"]: a for a in mig.load_hades_accounts(hdb, hbak, hleg)}
    assert h_after[accs[0]["id"]]["cookies"]["hatch_sess"] == "syn_sess_ROTATED_ON_HADES_000"
    assert h_after[accs[0]["id"]]["cookies"]["__Host-hatch_one_tap"] == "syn_ot_ROTATED_ON_HADES_000"
    assert h_after[accs[0]["id"]]["quota"]["weekly_used_pct"] == 12
    assert h_after[accs[1]["id"]]["cookies"]["hatch_vml"] == "syn_vml_RENEWED_ON_HADES_001"
    assert h_after[accs[2]["id"]]["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
    assert h_after[accs[2]["id"]]["video_limit_until"] == FIXED_NOW + 7 * 86400 + 2000
    assert h_after[accs[2]["id"]]["video_cooldown_until"] == FIXED_NOW + 7 * 86400 + 2000
    assert h_after[accs[3]["id"]]["ok"] is True
    assert h_after[accs[3]["id"]]["cookies"]["hatch_sess"] == "syn_sess_RECOVERED_003"
    assert h_after[accs[4]["id"]]["video_limit_kind"] == "LIMIT_REACHED"
    assert h_after[accs[4]["id"]]["video_limit_until"] == FIXED_NOW + 24 * 3600 + 1000


def test_mid_migration_write_failure_auto_rolls_back_all_stores(tmp_path: Path, monkeypatch):
    classic_dir = tmp_path / "classic_gw"
    hades_dir = tmp_path / "hades_gw"
    backup_root = tmp_path / "backups"
    fk_db = tmp_path / "flow_agent.db"

    accs = [_make_synthetic_classic_account(i, FIXED_NOW) for i in range(20)]
    classic_json = mig.resolve_classic_accounts_path(classic_dir)
    mig.atomic_write_json(classic_json, accs, compact=False)
    _init_flowkit_state_db(fk_db, accs, FIXED_NOW)
    hdb, hbak, hleg = mig.resolve_hades_paths(hades_dir)
    mig.save_hades_accounts(hdb, hbak, hleg, [])

    pre_hashes = {
        "classic": mig.sha256_file(classic_json),
        "hades_db": mig.sha256_file(hdb),
        "hades_bak": mig.sha256_file(hbak),
        "fk_db": mig.sha256_file(fk_db),
    }

    # Fault 1: Crash while writing Classic accounts.json AFTER Hades muse2api.db was already updated!
    orig_atomic_write = mig.atomic_write_json

    def fail_on_classic(path: Path, obj, *, compact: bool = False):
        if path.resolve() == classic_json.resolve():
            raise OSError("Simulated disk full mid-migration on Classic accounts.json")
        return orig_atomic_write(path, obj, compact=compact)

    monkeypatch.setattr(mig, "atomic_write_json", fail_on_classic)
    with pytest.raises(mig.MigrationError, match="automatically rolled back all stores"):
        mig.run_migration(
            direction="classic-to-hades",
            classic_path=classic_dir,
            hades_path=hades_dir,
            backup_root=backup_root,
            select_all=True,
            flowkit_db_path=fk_db,
            now_ts=FIXED_NOW,
        )
    assert mig.sha256_file(classic_json) == pre_hashes["classic"]
    assert mig.sha256_file(hdb) == pre_hashes["hades_db"]
    assert mig.sha256_file(hbak) == pre_hashes["hades_bak"]
    assert mig.sha256_file(fk_db) == pre_hashes["fk_db"]

    # Fault 2: Crash during FlowKit DB mirror AFTER BOTH Hades & Classic were already written!
    monkeypatch.setattr(mig, "atomic_write_json", orig_atomic_write)
    orig_fk_sync = mig.sync_flowkit_account_states

    def fail_on_fk_write(*args, **kwargs):
        if not kwargs.get("dry_run"):
            raise sqlite3.OperationalError("Simulated database is locked on flow_agent.db")
        return orig_fk_sync(*args, **kwargs)

    monkeypatch.setattr(mig, "sync_flowkit_account_states", fail_on_fk_write)
    with pytest.raises(mig.MigrationError, match="automatically rolled back all stores"):
        mig.run_migration(
            direction="classic-to-hades",
            classic_path=classic_dir,
            hades_path=hades_dir,
            backup_root=backup_root,
            select_all=True,
            flowkit_db_path=fk_db,
            now_ts=FIXED_NOW,
        )
    assert mig.sha256_file(classic_json) == pre_hashes["classic"]
    assert mig.sha256_file(hdb) == pre_hashes["hades_db"]
    assert mig.sha256_file(hbak) == pre_hashes["hades_bak"]
    assert mig.sha256_file(fk_db) == pre_hashes["fk_db"]


def test_post_migration_rollback_preserves_all_post_migration_data(tmp_path: Path):
    classic_dir = tmp_path / "classic_gw"
    hades_dir = tmp_path / "hades_gw"
    backup_root = tmp_path / "backups"
    fk_db = tmp_path / "flow_agent.db"

    accs = [_make_synthetic_classic_account(i, FIXED_NOW) for i in range(40)]
    classic_json = mig.resolve_classic_accounts_path(classic_dir)
    mig.atomic_write_json(classic_json, accs, compact=False)
    _init_flowkit_state_db(fk_db, accs, FIXED_NOW)
    hdb, hbak, hleg = mig.resolve_hades_paths(hades_dir)
    mig.save_hades_accounts(hdb, hbak, hleg, [])

    # Migrate first 20 accounts Classic -> Hades
    res = mig.run_migration(
        direction="classic-to-hades",
        classic_path=classic_dir,
        hades_path=hades_dir,
        backup_root=backup_root,
        only_enabled=True,
        count=20,
        flowkit_db_path=fk_db,
        now_ts=FIXED_NOW,
    )
    bundle = Path(res["backup_dir"])

    # --- Simulate REAL post-migration data generated across ALL 3 stores! ---
    # 1. Hades muse2api.db gets 5 new video tasks + 1 brand-new account + rotated session on acc[0] + new 168h limit on acc[1]
    conn_h = sqlite3.connect(str(hdb))
    with conn_h:
        for t_i in range(5):
            conn_h.execute(
                "INSERT INTO tasks (id, status, created_at, updated_at, payload) VALUES (?,?,?,?,?)",
                (f"task_post_{t_i}", "completed", FIXED_NOW + 100 + t_i, FIXED_NOW + 200 + t_i, json.dumps({"id": f"task_post_{t_i}"})),
            )
    conn_h.close()

    h_live = mig.load_hades_accounts(hdb, hbak, hleg)
    h_by_id = {a["id"]: a for a in h_live}
    h_by_id[accs[0]["id"]]["cookies"]["hatch_sess"] = "syn_sess_POST_MIG_ROTATED_000"
    h_by_id[accs[0]["id"]]["cookies_exp"]["hatch_sess"] = FIXED_NOW + 30 * 86400
    h_by_id[accs[0]["id"]]["synced_at"] = FIXED_NOW + 7000
    h_by_id[accs[1]["id"]]["video_limit_kind"] = "WEEKLY_VIDEO_LIMIT"
    h_by_id[accs[1]["id"]]["video_limit_until"] = FIXED_NOW + 7 * 86400 + 7000
    h_by_id[accs[1]["id"]]["video_limit_window_sec"] = 7 * 86400
    h_by_id[accs[1]["id"]]["video_cooldown_until"] = FIXED_NOW + 7 * 86400 + 7000
    h_by_id[accs[1]["id"]]["video_cooldown_reason"] = "WEEKLY_VIDEO_LIMIT"
    h_live.append({
        "id": "hpostnew0001",
        "label": "new.on.hades@example.test",
        "cookies": {"hatch_sess": "syn_new_hades_post_sess"},
        "cookies_exp": {"hatch_sess": FIXED_NOW + 28 * 86400},
        "enabled": True,
        "created_at": FIXED_NOW + 6000,
        "ok": True,
    })
    mig.save_hades_accounts(hdb, hbak, hleg, h_live)

    # 2. Classic accounts.json gets keepalive update on unselected acc[35] + 1 brand-new account added post-migration
    c_live = mig.load_classic_accounts(classic_json)
    c_live[35]["note"] = "post-migration keepalive on classic"
    c_live.append({
        "id": "cpostnew0001",
        "label": "new.on.classic@example.test",
        "cookies": {"hatch_sess": "syn_new_classic_post_sess"},
        "cookies_exp": {"hatch_sess": FIXED_NOW + 28 * 86400},
        "enabled": True,
        "created_at": FIXED_NOW + 6100,
        "ok": True,
    })
    mig.atomic_write_json(classic_json, c_live, compact=False)

    # 3. FlowKit flow_agent.db gets a new post-migration clip row in `production_clip`
    conn_f = sqlite3.connect(str(fk_db))
    with conn_f:
        conn_f.execute("INSERT INTO production_clip (id, status, note) VALUES ('clip_post_99', 'READY', 'post-mig final')")
    conn_f.close()

    # --- Execute Rollback: MUST use data_preserving_merge and lose ZERO post-migration data! ---
    rb = mig.rollback_from_bundle(bundle, now_ts=FIXED_NOW + 7000)
    assert rb["ok"] is True
    assert rb["rollback_strategy"] == "data_preserving_merge"
    assert rb["reverted_accounts"] == 20
    assert rb["removed_new_target_accounts"] == 20
    assert rb["rescued_sessions"] >= 1
    assert rb["rescued_cooldowns"] >= 1
    assert rb["preserved_hades_tasks"] == 5

    # Verify ALL post-migration data survived 100%!
    c_post_rb = {a["id"]: a for a in mig.load_classic_accounts(classic_json)}
    h_post_rb = {a["id"]: a for a in mig.load_hades_accounts(hdb, hbak, hleg)}

    # Classic has original 40 + 1 newly added post-migration account = 41; migrated 20 restored to enabled=True!
    assert len(c_post_rb) == 41
    assert "cpostnew0001" in c_post_rb
    assert c_post_rb[accs[35]["id"]]["note"] == "post-migration keepalive on classic"
    for i in range(20):
        assert c_post_rb[accs[i]["id"]]["enabled"] is True
        assert not c_post_rb[accs[i]["id"]].get("disabled_by_migration")

    # Rescued rotated session & new 168h cooldown carried back to Classic!
    assert c_post_rb[accs[0]["id"]]["cookies"]["hatch_sess"] == "syn_sess_POST_MIG_ROTATED_000"
    assert c_post_rb[accs[1]["id"]]["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
    assert c_post_rb[accs[1]["id"]]["video_limit_until"] == FIXED_NOW + 7 * 86400 + 7000

    # Hades kept its newly imported account `hpostnew0001` AND all 5 post-migration tasks!
    assert list(h_post_rb.keys()) == ["hpostnew0001"]
    conn_h2 = sqlite3.connect(str(hdb))
    assert conn_h2.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 5
    conn_h2.close()

    # FlowKit DB kept post-migration `production_clip` row untouched!
    conn_f2 = sqlite3.connect(str(fk_db))
    assert conn_f2.execute("SELECT note FROM production_clip WHERE id='clip_post_99'").fetchone()[0] == "post-mig final"
    conn_f2.close()


def test_fresh_empty_hades_db_creation_and_clean_rollback_removes_created_files(tmp_path: Path):
    classic_dir = tmp_path / "classic_gw"
    hades_dir = tmp_path / "hades_empty"
    backup_root = tmp_path / "backups"

    accs = [_make_synthetic_classic_account(i, FIXED_NOW) for i in range(12)]
    classic_json = mig.resolve_classic_accounts_path(classic_dir)
    mig.atomic_write_json(classic_json, accs, compact=False)
    pre_classic_hash = mig.sha256_file(classic_json)

    hdb, hbak, _ = mig.resolve_hades_paths(hades_dir)
    res = mig.run_migration(
        direction="classic-to-hades",
        classic_path=classic_dir,
        hades_path=hades_dir,
        backup_root=backup_root,
        only_enabled=True,
        count=5,
        now_ts=FIXED_NOW,
    )
    assert res["selected_count"] == 5 and hdb.is_file() and hbak.is_file()

    rb = mig.rollback_from_bundle(Path(res["backup_dir"]))
    assert rb["rollback_strategy"] == "exact_file_restore"
    assert not hdb.exists() and not hbak.exists()
    assert mig.sha256_file(classic_json) == pre_classic_hash
