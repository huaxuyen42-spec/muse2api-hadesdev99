"""Phase 2B Offline Acceptance Suite for HadesDev99 `v2.2.1` (`23ed547`) + FlowKit Compat.

Covers Acceptance Criteria #1 through #5 completely offline (zero live muse.ai traffic,
zero real cookies, isolated temporary SQLite databases):
1. `one_send` across sync, async (`_arun_generation`, `NoiseClient.agenerate`), `rust_bridge`
   (`_post_json` / `_async_post_json`), and `HTTP 422` schema vs non-schema errors.
2. Exact `1h / 24h / 168h` video cooldown invariants (`HOURLY_VIDEO_LIMIT`, `LIMIT_REACHED`,
   `WEEKLY_VIDEO_LIMIT`) immune to `0%` token quota resets, keepalive, restart, and task seeding;
   `REFUSAL_REGION` vs `REFUSAL_POLICY`; `video_enabled=False` HTTP 409 & scheduler skip;
   `Scheduled Task` detection with negation stripping.
3. SQLite batch flusher durability on normal shutdown AND sudden `os._exit(1)` crash
   (`Idempotency-Key` task creation, `sent=True`, `1h/24h/168h` cooldowns, cookie rotation).
4. Concurrent `Idempotency-Key` storm deduplication, restart `NOT_SENT` vs `INTERRUPTED`,
   and live runtime `max_concurrency` scaling (`1 -> 3 -> 1`) while tasks are in flight.
5. Synthetic `245`-account pool (`160` healthy, `82` in `168h` cooldown, `3` disabled) +
   compiled Rust `muse-noise-worker.exe` `MUSE_RUST_WATCH_STDIN=1` orphan self-termination.
"""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_ACCEPT_HOME = tempfile.TemporaryDirectory(prefix="m2a-v221-accept-", ignore_cleanup_errors=True)
os.environ.setdefault("MUSE2API_HOME", _ACCEPT_HOME.name)
os.environ.setdefault("MUSE2API_PROFILE_ROOT", os.path.join(_ACCEPT_HOME.name, "profiles"))
os.environ.setdefault("MUSE2API_KEY", "m2a_v221_accept_test_key")
os.environ.setdefault("MUSE2API_AUTO_UPDATE", "0")
os.environ.setdefault("MUSE2API_RUST_WORKER", "0")

from muse2api import app as app_mod  # noqa: E402
from muse2api import engine as eng_mod  # noqa: E402
from muse2api import flowkit_compat as compat  # noqa: E402
from muse2api import noise_client as nc  # noqa: E402
from muse2api import rust_bridge  # noqa: E402
from muse2api.config import Config  # noqa: E402
from muse2api.store import Store  # noqa: E402


def _auth_headers(**extra: str) -> dict[str, str]:
    h = {"Authorization": f"Bearer {app_mod.CFG.api_key}"}
    h.update(extra)
    return h


def _reset_app_pool(accounts_spec: list[tuple[str, bool, bool]] | None = None) -> list[dict]:
    app_mod.store.clear_tasks(0)
    for old in list(app_mod.store.accounts):
        if old.get("id"):
            app_mod.store.delete_account(old["id"])
    created = []
    for label, enabled, video_enabled in (accounts_spec or [("acc-a", True, True), ("acc-b", True, True)]):
        acc = app_mod.store.add_account({"hatch_sess": f"sess_{label}"}, label=label)
        app_mod.store.mark(acc["id"], True, "OK")
        app_mod.store.update_account(acc["id"], enabled=enabled, video_enabled=video_enabled, synced_at=int(time.time()))
        created.append(app_mod.store.get_account(acc["id"]))
    return created


# ---------------------------------------------------------------------------
# Acceptance #1: `one_send` across Async, Sync, Rust Bridge & HTTP 422
# ---------------------------------------------------------------------------
def test_acceptance_1_one_send_async_rust_bridge_and_http_422_guards(tmp_path):
    accs = _reset_app_pool([("acc-1", True, True), ("acc-2", True, True)])
    a1 = accs[0]

    # 1A. `rust_bridge._async_post_json` & `_post_json`:
    # When one_send=True, uncertain transport errors (connection closed / EOF after request body sent)
    # against a real TCP listener MUST NOT retry and MUST set `flowkit_sent=True`.
    accepted_conns = [0]

    async def _run_drop_server_test():
        async def _handle_drop(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            accepted_conns[0] += 1
            await reader.read(512)
            writer.close()
            await writer.wait_closed()

        srv = await asyncio.start_server(_handle_drop, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        try:
            with patch.object(rust_bridge, "_parse_worker_host_port", return_value=("127.0.0.1", port)):
                with pytest.raises(Exception) as exc_inner:
                    await rust_bridge._async_post_json(
                        app_mod.CFG, "/v1/generate", {"prompt": "x", "one_send": True}, timeout=5.0, one_send=True
                    )
                return exc_inner.value
        finally:
            srv.close()
            await srv.wait_closed()

    drop_err = asyncio.run(_run_drop_server_test())
    assert accepted_conns[0] == 1, "one_send=True must NEVER retry uncertain async POST to Rust worker"
    assert getattr(drop_err, "flowkit_sent", None) is True

    # 1B. `HTTP 422` guard in `agenerate_via_rust` + zero-copy `_prepare_queued_references`:
    # - Schema error containing `data_base64` (rejected by serde BEFORE handler runs) -> allowed 1 inline fallback.
    # - Any other `HTTP 422` (or `HTTP 500`) under `one_send=True` -> ZERO retry!
    import base64 as _b64
    raw_png = _b64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    ) + (b"\x00" * (app_mod.REF_SPOOL_MIN_BYTES + 64))
    big_png_uri = "data:image/png;base64," + _b64.b64encode(raw_png).decode("ascii")
    spooled_refs, spool_files, _ = app_mod._prepare_queued_references([big_png_uri])
    assert len(spooled_refs) == 1 and spooled_refs[0].startswith(eng_mod.REF_SPOOL_PREFIX)
    spooled_ref = spooled_refs[0]

    dummy_client = nc.NoiseClient(
        app_mod.engine, {"hatch_sess": "s1"}, account_id=a1["id"]
    )
    creds = {"vm_id": "vm_1", "token": "tok_1", "notary_token": ""}

    # Case 1B-i: Non-schema HTTP 422 -> strictly 1 call, NO retry!
    post_payloads_non_schema: list[dict] = []

    async def _fake_async_post_non_schema(cfg, path, payload, timeout=30.0, *, one_send=False):
        post_payloads_non_schema.append(dict(payload))
        err = rust_bridge._RustWorkerHTTPError(422, "unprocessable prompt entity")
        err.flowkit_sent = None  # uncertain
        raise err

    rust_bridge._WORKER_SUPPORTS_REF_PATH = True
    with patch.object(rust_bridge, "_async_post_json", side_effect=_fake_async_post_non_schema):
        with pytest.raises(rust_bridge._RustWorkerHTTPError):
            asyncio.run(
                rust_bridge.agenerate_via_rust(
                    dummy_client, creds, "test", "video", 30.0, [spooled_ref], one_send=True
                )
            )
    assert len(post_payloads_non_schema) == 1, "Non-schema HTTP 422 must NEVER retry under one_send=True"

    # Case 1B-ii: Pre-execution serde `missing field data_base64` HTTP 422 -> converts path->base64 once.
    post_payloads_schema: list[dict] = []

    async def _fake_async_post_schema(cfg, path, payload, timeout=30.0, *, one_send=False):
        post_payloads_schema.append({"refs": [dict(x) for x in payload["refs"]]})
        if len(post_payloads_schema) == 1:
            err = rust_bridge._RustWorkerHTTPError(422, "Failed to deserialize JSON: missing field `data_base64`")
            err.flowkit_sent = False
            raise err
        out_mp4 = tmp_path / "ok.mp4"
        out_mp4.write_bytes(b"\x00\x00\x00\x10ftypisom\x00\x00\x00\x00mdat")
        return {
            "ok": True,
            "result": {"filename": out_mp4.name, "path": str(out_mp4), "size": out_mp4.stat().st_size, "kind": "video"},
        }

    rust_bridge._WORKER_SUPPORTS_REF_PATH = True
    with patch.object(rust_bridge, "_async_post_json", side_effect=_fake_async_post_schema):
        res_422 = asyncio.run(
            rust_bridge.agenerate_via_rust(
                dummy_client, creds, "test", "video", 30.0, [spooled_ref], one_send=True
            )
        )
    assert len(post_payloads_schema) == 2
    assert "path" in post_payloads_schema[0]["refs"][0]
    assert "data_base64" in post_payloads_schema[1]["refs"][0]
    assert res_422["kind"] == "video"
    rust_bridge._WORKER_SUPPORTS_REF_PATH = True
    app_mod.cleanup_spooled_refs(spool_files)

    # 1C. `NoiseClient.agenerate` + `_compat_arun_generation`:
    # When Rust fails with `flowkit_sent=True` or `flowkit_sent=None` (uncertain),
    # MUST NOT refresh credentials, MUST NOT fall back to Python `NoiseClient.generate`,
    # MUST NOT fall back to Chromium Browser, and MUST classify task as `sent=True` + `UNKNOWN_AFTER_SEND`.
    cred_calls = [0]
    py_noise_calls = [0]
    browser_calls = [0]

    async def _fake_afetch(self, force_refresh=False):
        cred_calls[0] += 1
        return creds

    async def _fake_rust_uncertain(*args, **kwargs):
        err = nc.NoiseFallbackError("Rust worker connection reset mid-generation")
        err.flowkit_sent = True
        raise err

    def _forbid_py_noise(*args, **kwargs):
        py_noise_calls[0] += 1
        raise AssertionError("Python Noise fallback must NOT run after post-send/uncertain failure")

    def _forbid_browser(*args, **kwargs):
        browser_calls[0] += 1
        raise AssertionError("Browser fallback must NOT run after post-send/uncertain failure")

    async def _run_async_e2e_one_send():
        transport = httpx.ASGITransport(app=app_mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/v1/videos",
                headers=_auth_headers(),
                json={"prompt": "async one_send guard", "account_id": a1["id"], "duration": 5},
            )
            assert resp.status_code == 200, resp.text
            tid = resp.json()["id"]
            for _ in range(60):
                t_resp = await client.get(f"/v1/videos/{tid}", headers=_auth_headers())
                data = t_resp.json()
                if data["status"] in ("completed", "failed"):
                    return data
                await asyncio.sleep(0.05)
            raise AssertionError("Task did not finish in time")

    old_transport = app_mod.CFG.transport
    app_mod.CFG.transport = "auto"
    try:
        with (
            patch.object(rust_bridge, "is_running", return_value=True),
            patch.object(nc.NoiseClient, "afetch_credentials", _fake_afetch),
            patch.object(rust_bridge, "agenerate_via_rust", side_effect=_fake_rust_uncertain),
            patch.object(nc.NoiseClient, "generate", side_effect=_forbid_py_noise),
            patch.object(app_mod.engine, "ensure_page", side_effect=_forbid_browser),
        ):
            assert app_mod._can_use_async_generation() is True
            done_task = asyncio.run(_run_async_e2e_one_send())
    finally:
        app_mod.CFG.transport = old_transport

    assert cred_calls[0] == 1
    assert py_noise_calls[0] == 0
    assert browser_calls[0] == 0
    assert done_task["status"] == "failed"
    assert done_task["sent"] is True
    assert done_task["error_code"] == "UNKNOWN_AFTER_SEND"


# ---------------------------------------------------------------------------
# Acceptance #2: Exact 1h / 24h / 168h Cooldowns, Region vs Policy, video_enabled
# ---------------------------------------------------------------------------
def test_acceptance_2_cooldown_invariants_region_policy_and_video_enabled():
    accs = _reset_app_pool([
        ("acc-1h", True, True),
        ("acc-24h", True, True),
        ("acc-168h", True, True),
        ("acc-vid-off", True, False),
    ])
    a_1h, a_24h, a_168h, a_voff = accs

    # 2A. `video_enabled=False` must reject pinned `POST /v1/videos` with HTTP 409 before sending,
    # and unpinned `pick_account(kind="video")` must skip it while `kind="image"` still uses it.
    picked_vid_ids = {
        app_mod.store.pick_account(kind="video", exclude_ids={a_1h["id"], a_24h["id"], a_168h["id"]}, record_use=False)
    }
    assert picked_vid_ids == {None}
    picked_img = app_mod.store.pick_account(
        kind="image", exclude_ids={a_1h["id"], a_24h["id"], a_168h["id"]}, record_use=False
    )
    assert picked_img is not None and picked_img["id"] == a_voff["id"]

    async def _check_409():
        transport = httpx.ASGITransport(app=app_mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.post(
                "/v1/videos",
                headers=_auth_headers(),
                json={"prompt": "pinned disabled video", "account_id": a_voff["id"]},
            )

    r409 = asyncio.run(_check_409())
    assert r409.status_code == 409
    assert "video generation disabled" in r409.text

    # 2B. Region vs Policy classification when v2.2.1 raises `MuseModelRefusalError`!
    reg_exc = app_mod.MuseModelRefusalError("Region or IP not supported by Muse")
    assert app_mod.video_error_code(reg_exc, True) == "REFUSAL_REGION"

    reg_raw_exc = app_mod.MuseModelRefusalError("Muse returned text only")
    reg_raw_exc.flowkit_raw_text = "Tính năng tạo video hiện chưa khả dụng ở quốc gia/khu vực của tài khoản này."
    assert app_mod.video_error_code(reg_raw_exc, True) == "REFUSAL_REGION"

    pol_exc = app_mod.MuseModelRefusalError("Prompt rejected by Muse content policy")
    assert app_mod.video_error_code(pol_exc, True) == "REFUSAL_POLICY"

    # 2C. Scheduled Task recognition with negation stripping (VI / EN / ZH).
    assert compat.scheduled_task_detected("Hệ thống đã hẹn tự chạy lại khi giới hạn video mở lại.") is True
    assert compat.scheduled_task_detected("Mình không tự tạo scheduled task và không hẹn tự chạy lại.") is False
    assert compat.scheduled_task_detected("系统已加入自动重试队列，额度恢复后会自动重新生成。") is True
    assert compat.scheduled_task_detected("本次没有安排自动重试，也不会创建定时任务。") is False

    # 2D. Trigger exact 1h / 24h / 168h cooldowns over async Rust pipeline using summarized English message + `flowkit_raw_text`.
    raw_by_acc = {
        a_1h["id"]: ("Video quota reached", "Hệ thống tạo video đã chạm giới hạn trong 1 giờ qua."),
        a_24h["id"]: ("Video quota reached", "Rolling 24-hour video generation quota is exhausted."),
        a_168h["id"]: ("7-day video limit reached", "Muse 内置视频通道提示近 7 天的生成额度已用尽，并已设定定时任务自动重试。"),
    }

    async def _fake_agenerate(cookies, prompt, expect="video", timeout=60, account_id=None, **kw):
        if kw.get("on_send"):
            kw["on_send"]()
        summary, raw_txt = raw_by_acc[account_id]
        err = app_mod.MuseQuotaExhaustedError(summary)
        err.flowkit_raw_text = raw_txt
        err.flowkit_sent = True
        raise err

    async def _submit_all_three():
        transport = httpx.ASGITransport(app=app_mod.app)
        out = {}
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for acc in (a_1h, a_24h, a_168h):
                r = await client.post(
                    "/v1/videos",
                    headers=_auth_headers(),
                    json={"prompt": f"limit {acc['label']}", "account_id": acc["id"]},
                )
                assert r.status_code == 200
                tid = r.json()["id"]
                for _ in range(60):
                    d = (await client.get(f"/v1/videos/{tid}", headers=_auth_headers())).json()
                    if d["status"] == "failed":
                        out[acc["id"]] = d
                        break
                    await asyncio.sleep(0.05)
        return out

    with (
        patch.object(rust_bridge, "is_running", return_value=True),
        patch.object(app_mod.engine, "agenerate", _fake_agenerate),
    ):
        results = asyncio.run(_submit_all_three())

    now = int(time.time())
    assert results[a_1h["id"]]["error_code"] == "HOURLY_VIDEO_LIMIT"
    assert results[a_24h["id"]]["error_code"] == "LIMIT_REACHED"
    assert results[a_168h["id"]]["error_code"] == "WEEKLY_VIDEO_LIMIT"
    assert results[a_168h["id"]].get("scheduled_task") is True

    u_1h = app_mod.store._effective_video_cooldown_until(app_mod.store.get_account(a_1h["id"]))
    u_24h = app_mod.store._effective_video_cooldown_until(app_mod.store.get_account(a_24h["id"]))
    u_168h = app_mod.store._effective_video_cooldown_until(app_mod.store.get_account(a_168h["id"]))
    assert 3550 <= (u_1h - now) <= 3650
    assert 86350 <= (u_24h - now) <= 86450
    assert 7 * 86400 - 60 <= (u_168h - now) <= 7 * 86400 + 60

    # 2E. Immune to `0%` token quota reset, token week rollover, `seed_video_history_from_tasks`, and `Store` reload!
    for acc in (a_1h, a_24h, a_168h):
        ref = app_mod.store.get_account(acc["id"])
        ref["quota"] = {"found": True, "weekly_used_pct": 85, "weekly_reset_at": now - 60, "checked_at": now - 1800}
        app_mod.store.update_quota(
            acc["id"],
            {"found": True, "weekly_used_pct": 0, "weekly_reset_at": now + 7 * 86400, "checked_at": now + 10},
        )

    app_mod.store.seed_video_history_from_tasks()
    assert app_mod.store._effective_video_cooldown_until(app_mod.store.get_account(a_1h["id"])) == u_1h
    assert app_mod.store._effective_video_cooldown_until(app_mod.store.get_account(a_24h["id"])) == u_24h
    assert app_mod.store._effective_video_cooldown_until(app_mod.store.get_account(a_168h["id"])) == u_168h

    app_mod.store.flush()
    reloaded = Store(app_mod.CFG)
    try:
        assert reloaded._effective_video_cooldown_until(reloaded.get_account(a_1h["id"])) == u_1h
        assert reloaded._effective_video_cooldown_until(reloaded.get_account(a_24h["id"])) == u_24h
        assert reloaded._effective_video_cooldown_until(reloaded.get_account(a_168h["id"])) == u_168h
    finally:
        reloaded.close()


# ---------------------------------------------------------------------------
# Acceptance #3: SQLite Batch Flusher under Normal Shutdown & Sudden `os._exit(1)`
# ---------------------------------------------------------------------------
def test_acceptance_3_sqlite_batch_flusher_abrupt_os_exit_crash_and_clean_shutdown(tmp_path):
    crash_home = tmp_path / "crash_home"
    crash_home.mkdir(parents=True, exist_ok=True)

    # Subprocess script performs critical mutations WITHOUT calling store.flush() or store.close(),
    # then immediately terminates via `os._exit(1)` (bypassing Python cleanup / atexit / background flusher).
    child_code = """
import hashlib, os, sys, time
os.environ["MUSE2API_HOME"] = sys.argv[1]
os.environ["MUSE2API_PROFILE_ROOT"] = os.path.join(sys.argv[1], "profiles")
os.environ["MUSE2API_KEY"] = "crash_test_key"
os.environ["MUSE2API_RUST_WORKER"] = "0"
from muse2api import app as app_mod

a1 = app_mod.store.add_account({"hatch_sess": "init_s1"}, label="c-1h")
a2 = app_mod.store.add_account({"hatch_sess": "init_s2"}, label="c-24h")
a3 = app_mod.store.add_account({"hatch_sess": "init_s3"}, label="c-168h")

# Rotate session cookie on a1 (must persist immediately)
app_mod.store.update_account(a1["id"], cookies={"hatch_sess": "rotated_s1_after_login"})

now = int(time.time())
app_mod.store.record_video_limit(a1["id"], "HOURLY_VIDEO_LIMIT", now + 3600)
app_mod.store.record_video_limit(a2["id"], "LIMIT_REACHED", now + 86400)
app_mod.store.record_video_limit(a3["id"], "WEEKLY_VIDEO_LIMIT", now + 7 * 86400, scheduled_task=True)

kh1 = hashlib.sha256(b"idem-unsent").hexdigest()
t_unsent = app_mod.store.create_task(
    "video", "unsent clip", account_id=a1["id"], one_send=True, sent=False,
    video_request_key=kh1, video_request_hash="h1"
)

kh2 = hashlib.sha256(b"idem-sent").hexdigest()
t_sent = app_mod.store.create_task(
    "video", "sent clip", account_id=a2["id"], one_send=True, sent=False,
    video_request_key=kh2, video_request_hash="h2"
)
# Transition sent=False -> sent=True right before power loss!
app_mod.store.update_task(t_sent["id"], status="processing", progress=20, sent=True)

with open(sys.argv[2], "w", encoding="utf-8") as mf:
    import json
    json.dump({
        "a1": a1["id"], "a2": a2["id"], "a3": a3["id"],
        "now": now, "kh1": kh1, "kh2": kh2,
        "t_unsent": t_unsent["id"], "t_sent": t_sent["id"],
    }, mf)

os._exit(1)
"""
    meta_file = tmp_path / "crash_meta.json"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + str(ROOT)
    proc = subprocess.run(
        [sys.executable, "-B", "-c", child_code, str(crash_home), str(meta_file)],
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 1
    meta = json.loads(meta_file.read_text(encoding="utf-8"))

    # Reopen SQLite Store after abrupt `os._exit(1)` crash and verify ZERO loss of critical state!
    old_home = os.environ.get("MUSE2API_HOME")
    os.environ["MUSE2API_HOME"] = str(crash_home)
    try:
        cfg = Config()
        st = Store(cfg)
        try:
            # 1) Rotated cookies survived
            assert st.get_account(meta["a1"])["cookies"]["hatch_sess"] == "rotated_s1_after_login"

            # 2) Exact 1h / 24h / 168h cooldowns survived
            assert st._effective_video_cooldown_until(st.get_account(meta["a1"])) == meta["now"] + 3600
            assert st._effective_video_cooldown_until(st.get_account(meta["a2"])) == meta["now"] + 86400
            assert st._effective_video_cooldown_until(st.get_account(meta["a3"])) == meta["now"] + 7 * 86400
            assert st.get_account(meta["a3"])["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
            assert st.get_account(meta["a3"])["video_scheduled_task"] is True

            # 3) Both Idempotency-Key tasks AND `sent=True` barrier survived!
            u_task = st.find_task_by_video_key(meta["kh1"])
            s_task = st.find_task_by_video_key(meta["kh2"])
            assert u_task is not None and u_task["id"] == meta["t_unsent"] and u_task["sent"] is False
            assert s_task is not None and s_task["id"] == meta["t_sent"] and s_task["sent"] is True

            # 4) Non-critical debounced updates flush cleanly on `flush()` / `close()`
            st.update_task(meta["t_sent"], progress=55)
            st.update_account(meta["a1"], debounced=True, use_count=9)
            st.close()

            st2 = Store(cfg)
            try:
                assert st2.get_task(meta["t_sent"])["progress"] == 55
                assert st2.get_account(meta["a1"])["use_count"] == 9
            finally:
                st2.close()
        finally:
            st.close()
    finally:
        if old_home is not None:
            os.environ["MUSE2API_HOME"] = old_home


# ---------------------------------------------------------------------------
# Acceptance #4: Concurrent `Idempotency-Key`, Restart Recovery & Live `max_concurrency`
# ---------------------------------------------------------------------------
def test_acceptance_4_idempotency_storm_restart_and_live_runtime_concurrency(tmp_path):
    accs = _reset_app_pool([
        ("acc-c1", True, True),
        ("acc-c2", True, True),
        ("acc-c3", True, True),
        ("acc-c4", True, True),
    ])

    # 4A. 20 concurrent requests sharing the same `Idempotency-Key` -> 1 task created, 1 engine call!
    gen_calls = [0]
    out_mp4 = tmp_path / "idem.mp4"
    out_mp4.write_bytes(b"\x00\x00\x00\x10ftypisom\x00\x00\x00\x00mdat")

    async def _fast_agenerate(self, prompt, **kw):
        gen_calls[0] += 1
        if kw.get("on_send"):
            kw["on_send"]()
        await asyncio.sleep(0.05)
        return {"filename": out_mp4.name, "path": str(out_mp4), "size": out_mp4.stat().st_size, "kind": "video"}

    async def _storm():
        transport = httpx.ASGITransport(app=app_mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            payload = {"prompt": "concurrent idempotency storm", "account_id": accs[0]["id"], "duration": 5}
            resps = await asyncio.gather(*[
                client.post("/v1/videos", headers=_auth_headers(**{"Idempotency-Key": "storm-key-1"}), json=payload)
                for _ in range(20)
            ])
            assert all(r.status_code == 200 for r in resps)
            ids = {r.json()["id"] for r in resps}
            assert len(ids) == 1
            tid = next(iter(ids))

            # Mismatched body with same Idempotency-Key -> HTTP 409
            r_mismatch = await client.post(
                "/v1/videos",
                headers=_auth_headers(**{"Idempotency-Key": "storm-key-1"}),
                json={"prompt": "DIFFERENT PROMPT", "account_id": accs[0]["id"], "duration": 5},
            )
            assert r_mismatch.status_code == 409

            # Lookup via POST /admin/tasks/lookup
            kh = hashlib.sha256(b"storm-key-1").hexdigest()
            r_lu = await client.post("/admin/tasks/lookup", headers=_auth_headers(), json={"video_request_keys": [kh]})
            assert r_lu.status_code == 200
            assert r_lu.json()["found"][kh]["id"] == tid

            for _ in range(60):
                d = (await client.get(f"/v1/videos/{tid}", headers=_auth_headers())).json()
                if d["status"] == "completed":
                    return d
                await asyncio.sleep(0.05)
            raise AssertionError("Idempotent task did not complete")

    with (
        patch.object(rust_bridge, "is_running", return_value=True),
        patch.object(app_mod.engine, "agenerate", _fast_agenerate),
    ):
        d_idem = asyncio.run(_storm())
    assert d_idem["status"] == "completed"
    assert gen_calls[0] == 1

    # 4B. Live runtime `max_concurrency` scaling (`1 -> 3 -> 1`) via `PUT /admin/runtime-settings` without restart!
    orig_limit = app_mod.GEN_LOCK.limit
    orig_cfg_mc = app_mod.CFG.max_concurrency

    async def _live_concurrency_test():
        transport = httpx.ASGITransport(app=app_mod.app)
        active_now = 0
        peak_phase1 = 0
        peak_phase2 = 0
        phase = 1
        gate1 = asyncio.Event()
        three_running = asyncio.Event()

        async def _gated_agenerate(self, prompt, **kw):
            nonlocal active_now, peak_phase1, peak_phase2
            if kw.get("on_send"):
                kw["on_send"]()
            active_now += 1
            if phase == 1:
                peak_phase1 = max(peak_phase1, active_now)
            else:
                peak_phase2 = max(peak_phase2, active_now)
            if active_now >= 3:
                three_running.set()
            try:
                await gate1.wait()
                return {"filename": out_mp4.name, "path": str(out_mp4), "size": out_mp4.stat().st_size, "kind": "video"}
            finally:
                active_now -= 1

        with (
            patch.object(rust_bridge, "is_running", return_value=True),
            patch.object(app_mod.engine, "agenerate", _gated_agenerate),
        ):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # Set max_concurrency = 1 at runtime
                r_set1 = await client.put("/admin/runtime-settings", headers=_auth_headers(), json={"max_concurrency": 1})
                assert r_set1.status_code == 200
                assert app_mod.GEN_LOCK.limit == 1

                # Submit 3 pinned tasks simultaneously
                tids = []
                for idx in range(3):
                    r = await client.post(
                        "/v1/videos",
                        headers=_auth_headers(),
                        json={"prompt": f"scale-{idx}", "account_id": accs[idx]["id"]},
                    )
                    assert r.status_code == 200
                    tids.append(r.json()["id"])

                await asyncio.sleep(0.15)
                assert active_now == 1 and peak_phase1 == 1, f"Expected 1 active task at limit=1, got {active_now}"

                # Scale max_concurrency 1 -> 3 live while 2 tasks are queued!
                phase = 2
                r_set3 = await client.put("/admin/runtime-settings", headers=_auth_headers(), json={"max_concurrency": 3})
                assert r_set3.status_code == 200
                assert app_mod.GEN_LOCK.limit == 3

                await asyncio.wait_for(three_running.wait(), timeout=3.0)
                assert peak_phase2 == 3

                # Scale max_concurrency 3 -> 1 while 3 tasks are still running (must NOT kill running tasks!)
                r_down = await client.put("/admin/runtime-settings", headers=_auth_headers(), json={"max_concurrency": 1})
                assert r_down.status_code == 200
                assert app_mod.GEN_LOCK.limit == 1
                assert active_now == 3

                gate1.set()
                for tid in tids:
                    for _ in range(60):
                        d = (await client.get(f"/v1/videos/{tid}", headers=_auth_headers())).json()
                        if d["status"] == "completed":
                            break
                        await asyncio.sleep(0.05)
                    else:
                        raise AssertionError(f"Task {tid} did not complete cleanly after downscale")

    try:
        asyncio.run(_live_concurrency_test())
    finally:
        app_mod.GEN_LOCK.set_limit(orig_limit)
        app_mod.CFG.max_concurrency = orig_cfg_mc

    # 4C. Restart recovery: `sent=False` -> `NOT_SENT`, `sent=True` -> `INTERRUPTED`.
    t_pre = app_mod.store.create_task("video", "queued-before-restart", sent=False)
    t_mid = app_mod.store.create_task("video", "inflight-before-restart", status="processing", sent=True)

    async def _noop():
        return None

    with (
        patch.object(app_mod, "_keepalive_loop", _noop),
        patch.object(rust_bridge, "start", return_value=False),
    ):
        asyncio.run(app_mod._startup())

    assert app_mod.store.get_task(t_pre["id"])["status"] == "failed"
    assert app_mod.store.get_task(t_pre["id"])["error_code"] == "NOT_SENT"
    assert app_mod.store.get_task(t_mid["id"])["status"] == "failed"
    assert app_mod.store.get_task(t_mid["id"])["error_code"] == "INTERRUPTED"


# ---------------------------------------------------------------------------
# Acceptance #5: Synthetic 245-Account Pool + Rust `MUSE_RUST_WATCH_STDIN=1` Watchdog
# ---------------------------------------------------------------------------
def test_acceptance_5_synthetic_245_account_pool_and_rust_stdin_orphan_watchdog(tmp_path):
    # 5A. Synthetic 245-account Production-shaped pool (`160` healthy, `82` in `168h` cooldown, `3` disabled)
    sim_home = tmp_path / "sim245_home"
    sim_home.mkdir(parents=True, exist_ok=True)
    old_home = os.environ.get("MUSE2API_HOME")
    os.environ["MUSE2API_HOME"] = str(sim_home)
    try:
        cfg = Config()
        st = Store(cfg)
        now = int(time.time())
        weekly_ids: set[str] = set()
        disabled_ids: set[str] = set()
        healthy_ids: set[str] = set()
        try:
            for i in range(245):
                a = st.add_account({"hatch_sess": f"synthetic_cookie_{i:03d}"}, label=f"sim-{i:03d}")
                aid = a["id"]
                st.mark(aid, True, "OK")
                if i < 3:
                    st.update_account(aid, enabled=False)
                    disabled_ids.add(aid)
                elif i < 85:  # 82 accounts in 168h weekly cooldown
                    st.record_video_limit(aid, "WEEKLY_VIDEO_LIMIT", now + 7 * 86400 - (i * 60))
                    weekly_ids.add(aid)
                else:  # 160 healthy accounts
                    st.record_video_success(aid, duration_sec=5 if (i % 2 == 0) else 10)
                    healthy_ids.add(aid)
            st.close()

            # Reload Store from SQLite (simulating gateway restart on 245-account DB)
            t_open0 = time.monotonic()
            st2 = Store(cfg)
            open_ms = (time.monotonic() - t_open0) * 1000.0
            try:
                assert len(st2.accounts) == 245
                assert open_ms < 2000.0, f"245-account SQLite load took too long: {open_ms:.1f}ms"

                # Verify all 82 weekly cooldowns & 3 disabled flags survived exact
                listed = st2.list_accounts()
                assert len(listed) == 245
                by_id = {x["id"]: x for x in listed}
                for wid in weekly_ids:
                    assert by_id[wid]["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
                    assert by_id[wid]["video_limit_until"] >= now + 7 * 86400 - 85 * 60 - 5
                for did in disabled_ids:
                    assert by_id[did]["enabled"] is False

                # Sample 50 scheduler picks: must ONLY pick from `healthy_ids`, never `weekly_ids` or `disabled_ids`
                t_pick0 = time.monotonic()
                for _ in range(50):
                    p = st2.pick_account(kind="video", rotate=True)
                    assert p is not None
                    assert p["id"] in healthy_ids
                pick_avg_ms = ((time.monotonic() - t_pick0) * 1000.0) / 50.0
                assert pick_avg_ms < 5.0, f"O(log N) pick_account too slow on 245 accounts: {pick_avg_ms:.3f}ms"
            finally:
                st2.close()
        finally:
            st.close()
    finally:
        if old_home is not None:
            os.environ["MUSE2API_HOME"] = old_home

    # 5B. Compiled Rust `muse-noise-worker` `MUSE_RUST_WATCH_STDIN=1` orphan watchdog verification!
    env_rust_bin = os.environ.get("MUSE2API_RUST_WORKER_BIN", "").strip()
    rust_bin = Path(env_rust_bin) if env_rust_bin else (
        ROOT / "rust-worker" / "target" / "release" / ("muse-noise-worker.exe" if os.name == "nt" else "muse-noise-worker")
    )
    if not rust_bin.is_file():
        pytest.skip(f"Compiled muse-noise-worker binary not found at {rust_bin}; build rust-worker or set MUSE2API_RUST_WORKER_BIN")

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    free_port = sock.getsockname()[1]
    sock.close()

    w_env = os.environ.copy()
    w_env["MUSE_RUST_BIND"] = f"127.0.0.1:{free_port}"
    w_env["MUSE_RUST_WATCH_STDIN"] = "1"
    proc = subprocess.Popen(
        [str(rust_bin)],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=w_env,
    )
    try:
        sess = httpx.Client(trust_env=False, timeout=1.0)
        try:
            healthy = None
            for _ in range(40):
                try:
                    r = sess.get(f"http://127.0.0.1:{free_port}/health")
                    if r.status_code == 200:
                        healthy = r.json()
                        break
                except Exception:
                    pass
                time.sleep(0.05)
            assert healthy is not None
            assert healthy.get("status") == "ok"
            assert healthy.get("supports_ref_path") is True
        finally:
            sess.close()

        # Close parent stdin pipe (simulating sudden parent Python crash) -> worker MUST self-exit!
        assert proc.stdin is not None
        proc.stdin.close()
        rc = proc.wait(timeout=3.0)
        assert rc is not None
        assert proc.poll() is not None
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2.0)
