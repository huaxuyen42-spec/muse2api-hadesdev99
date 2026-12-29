"""Phase 2D — Final Safety Audit Suite before Production Cutover.

Verifies completely offline (zero live muse.ai traffic, zero real cookies, isolated temp dirs):
1. Requirement #1: Every FlowKit request with `account_id` OR `one_send=True` strictly disables
   dual-account `503` video hedge, post-send/internal `503` retries, policy-refusal rotation,
   quota/region rotation, and post-send fallback across BOTH Async (Rust worker) and Sync
   (Python Noise) pipelines — EVEN WHEN Admin explicitly turns ON `video_hedge=True`,
   `busy_retries=3`, `max_tasks=500`, `mcp_enabled=True` during an active `503` overload window.
2. Requirement #2: `max_tasks = 500` stress test with `3,200` tasks (`2,400` FlowKit tasks across
   `completed`, `UNKNOWN_AFTER_SEND`, `INTERRUPTED`, `TIMEOUT` + `800` ephemeral non-FlowKit tasks)
   preserves 100% of `POST /admin/tasks/lookup`, `Idempotency-Key` dedup, `GET /v1/videos/{id}`
   `UNKNOWN` reconciliation, and `7d` second-based quota history across pruning and full restart.
3. Requirement #3: `MUSE2API_FLOWKIT_PROFILE=1` disables `video_hedge`, `MCP`, `Tunnel`,
   `CLI setup`, `Auto-Update` / online `git pull` self-overwrite, `tool_protocol`, `rtk_compress`,
   and `thread_cache` by default (`max_concurrency=16`, `max_tasks=5000`) without deleting features.
4. Requirement #5: 4-stage bidirectional upgrade & live-DB rollback drill
   (`v2.0.3-compat -> v2.2.1-compat -> v2.0.3-compat -> v2.2.1-compat`) proving zero data loss
   even for accounts, tasks, and cooldowns newly created after upgrading to `v2.2.1-compat`.
"""
import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import zlib

import httpx
import websockets

ROOT = Path(__file__).resolve().parents[1]
_v203_env = os.environ.get("MUSE2API_V203_COMPAT_ROOT", "").strip()
V203_COMPAT_ROOT = Path(_v203_env) if _v203_env else None
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _resolve_rust_worker_bin() -> Path:
    env_bin = os.environ.get("MUSE2API_RUST_WORKER_BIN", "").strip()
    if env_bin:
        return Path(env_bin)
    exe = "muse-noise-worker.exe" if os.name == "nt" else "muse-noise-worker"
    return ROOT / "rust-worker" / "target" / "release" / exe

_P2D_HOME = tempfile.TemporaryDirectory(prefix="m2a-phase2d-", ignore_cleanup_errors=True)
os.environ.setdefault("MUSE2API_HOME", _P2D_HOME.name)
os.environ.setdefault("MUSE2API_PROFILE_ROOT", os.path.join(_P2D_HOME.name, "profiles"))
os.environ.setdefault("MUSE2API_KEY", "m2a_phase2d_audit_key")
os.environ.setdefault("MUSE2API_AUTO_UPDATE", "0")
os.environ.setdefault("MUSE2API_RUST_WORKER", "0")

from muse2api import app as app_mod  # noqa: E402
from muse2api import engine as eng_mod  # noqa: E402
from muse2api import noise_client as nc  # noqa: E402
from muse2api import rust_bridge  # noqa: E402
from muse2api.config import Config  # noqa: E402
from muse2api.store import Store  # noqa: E402


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _make_png_uri() -> str:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    w, h = 24, 24
    raw = b"".join(b"\x00" + (b"\x30\x60\x90" * w) for _ in range(h))
    png = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )
    return "data:image/png;base64," + base64.b64encode(png).decode("ascii")


def _make_mp4() -> bytes:
    ftyp = struct.pack(">I4s4sI", 16, b"ftyp", b"isom", 0)
    mvhd_body = bytes([0, 0, 0, 0]) + struct.pack(">IIII", 0, 0, 1000, 10000) + (b"\x00" * 80)
    mvhd = struct.pack(">I4s", 8 + len(mvhd_body), b"mvhd") + mvhd_body
    moov = struct.pack(">I4s", 8 + len(mvhd), b"moov") + mvhd
    mdat = struct.pack(">I4s", 8 + 1024, b"mdat") + (b"\x55" * 1024)
    return ftyp + mdat + moov


class _NoiseResponder:
    def __init__(self):
        proto = b"Noise_XX_25519_AESGCM_SHA256"
        h = proto + b"\x00" * (32 - len(proto))
        self.ck = h
        self.h = hashlib.sha256(h).digest()
        self.cs = nc.CipherState(None)
        self.s_priv, self.s_pub = nc.x25519_keypair()
        self.e_priv, self.e_pub = nc.x25519_keypair()
        self.re = None
        self.rs = None

    def _mix_hash(self, data: bytes):
        self.h = hashlib.sha256(self.h + data).digest()

    def _mix_key(self, ikm: bytes):
        self.ck, k = nc._hkdf(self.ck, ikm)
        self.cs = nc.CipherState(k)

    def _enc(self, pt: bytes) -> bytes:
        ct = self.cs.encrypt_with_ad(self.h, pt)
        self._mix_hash(ct)
        return ct

    def _dec(self, ct: bytes) -> bytes:
        pt = self.cs.decrypt_with_ad(self.h, ct)
        self._mix_hash(ct)
        return pt

    def handshake(self, msg1: bytes) -> bytes:
        self.re = msg1[:32]
        self._mix_hash(self.re)
        self._dec(msg1[32:])
        self._mix_hash(self.e_pub)
        out = bytearray(self.e_pub)
        self._mix_key(nc.x25519_dh(self.e_priv, self.re))
        out += self._enc(self.s_pub)
        self._mix_key(nc.x25519_dh(self.s_priv, self.re))
        out += self._enc(b"")
        return bytes(out)

    def finish(self, msg3: bytes):
        self.rs = self._dec(msg3[:48])
        self.ck, k_dh = nc._hkdf(self.ck, nc.x25519_dh(self.e_priv, self.rs))
        self.cs = nc.CipherState(k_dh)
        self._dec(msg3[48:])
        k1, k2 = nc._hkdf(self.ck, b"")
        return nc.CipherState(k1), nc.CipherState(k2)


def _enc_resp(stream_id: int, status: int, headers: list[tuple[str, str]], body: bytes, end_body: bool = True) -> bytes:
    ar = bytearray(nc._pb_varint(1, status))
    for hk, hv in headers:
        ar += nc._pb_bytes(2, nc._pb_bytes(1, hk.encode()) + nc._pb_bytes(2, hv.encode()))
    if body:
        ar += nc._pb_bytes(3, body)
    if end_body:
        ar += nc._pb_varint(4, 1)
    return nc._pb_bytes(1, nc._pb_varint(1, stream_id) + nc._pb_bytes(3, bytes(ar)))


def _enc_chunk(stream_id: int, data: bytes, end_body: bool) -> bytes:
    bc = bytearray()
    if data:
        bc += nc._pb_bytes(1, data)
    if end_body:
        bc += nc._pb_varint(2, 1)
    return nc._pb_bytes(1, nc._pb_varint(1, stream_id) + nc._pb_bytes(4, bytes(bc)))


def _dec_req(svc_req: bytes) -> dict:
    sf = b""
    for fn, wt, v in nc._pb_parse(svc_req):
        if fn == 2 and wt == 2:
            sf = v
    sid = 0
    ar = b""
    rst = False
    for fn, wt, v in nc._pb_parse(sf):
        if fn == 1 and wt == 0:
            sid = v
        elif fn == 2 and wt == 2:
            ar = v
        elif fn == 5 and wt == 2:
            rst = True
    if rst:
        return {"stream_id": sid, "kind": "reset"}
    verb = path = ""
    body = b""
    for fn, wt, v in nc._pb_parse(ar):
        if fn == 1 and wt == 2:
            verb = v.decode("utf-8", "replace")
        elif fn == 2 and wt == 2:
            path = v.decode("utf-8", "replace")
        elif fn == 4 and wt == 2:
            body = v
    return {"stream_id": sid, "kind": "request", "verb": verb, "path": path, "body": body}


# ---------------------------------------------------------------------------
# Requirement #1: Zero Hedge / Zero Retry / Zero Rotation even when Admin enables all!
# ---------------------------------------------------------------------------
def test_req1_hostile_admin_settings_never_hedge_retry_or_rotate_flowkit_requests():
    state = {"mode": "busy_503", "chat_stream_posts": 0, "vm_ids_seen": [], "mp4": _make_mp4()}
    ws_port_box: list[int] = []
    ws_ready = threading.Event()
    ws_stop: dict = {}

    async def ws_handler(websocket):
        path_qs = getattr(websocket, "path", "") or getattr(getattr(websocket, "request", None), "path", "")
        hs = _NoiseResponder()
        m1 = await websocket.recv()
        if isinstance(m1, str):
            m1 = m1.encode("latin-1")
        await websocket.send(hs.handshake(m1))
        m3 = await websocket.recv()
        if isinstance(m3, str):
            m3 = m3.encode("latin-1")
        recv_cs, send_cs = hs.finish(m3)
        assemblies = {}

        async def send_svc(raw_svc: bytes):
            for fr in nc.encode_transport_frames(raw_svc):
                await websocket.send(send_cs.encrypt_with_ad(b"", fr))

        try:
            async for raw in websocket:
                if isinstance(raw, str):
                    raw = raw.encode("latin-1")
                pt = recv_cs.decrypt_with_ad(b"", raw)
                cid = cidx = 0
                ctot = 1
                pl = b""
                for fn, wt, v in nc._pb_parse(pt):
                    if fn == 1 and wt == 0:
                        cid = v
                    elif fn == 2 and wt == 0:
                        cidx = v
                    elif fn == 3 and wt == 0:
                        ctot = v
                    elif fn == 4 and wt == 2:
                        pl = v
                if ctot > 1:
                    ent = assemblies.setdefault(cid, {})
                    ent[cidx] = pl
                    if len(ent) < ctot:
                        continue
                    full = b"".join(ent[i] for i in range(ctot))
                    del assemblies[cid]
                else:
                    full = pl
                req = _dec_req(full)
                if req["kind"] == "reset":
                    continue
                sid, path, body = req["stream_id"], req["path"], req["body"]
                if path == "/chat/stream":
                    state["chat_stream_posts"] += 1
                    state["vm_ids_seen"].append(path_qs)
                    if state["mode"] == "drop_after_send":
                        await websocket.close()
                        return
                    jb = json.loads(body.decode("utf-8"))
                    ack = json.dumps({"session_id": jb.get("session_id", "s1")}).encode()
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], ack, True))
                elif path == "/chat/subscribe":
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/x-ndjson")], b"", False))
                    if state["mode"] == "busy_503":
                        txt = "视频生成服务暂时过载（503），没有产出视频文件。"
                    elif state["mode"] == "policy_refusal":
                        txt = "这个内容违反了内容安全政策，无法生成视频。"
                    elif state["mode"] == "weekly_168h":
                        txt = "Hệ thống tạo video đã hết giới hạn trong 7 ngày gần nhất."
                    else:
                        ev = {
                            "event": "delta.presentation",
                            "payload": {"data": {"videos": [{"path": "sandbox://workspace/imagine_media/ok.mp4", "mime": "video/mp4"}]}},
                        }
                        await send_svc(_enc_chunk(sid, (json.dumps(ev) + "\n").encode(), False))
                        continue
                    for e in (
                        {"event": "delta.message_done", "payload": {"message_id": "m1", "display_text": txt}},
                        {"event": "task.status", "payload": {"status": "completed", "agent_id": "root", "root_agent_id": "root", "active_subagent_count": 0}},
                    ):
                        await send_svc(_enc_chunk(sid, (json.dumps(e, ensure_ascii=False) + "\n").encode(), False))
                elif path.startswith("/fs/raw/"):
                    await send_svc(_enc_resp(sid, 200, [("content-type", "video/mp4")], state["mp4"], True))
                elif path == "/health":
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], b'{"active_turn_count":0,"root_turn_active":false,"runtime_work":{"active_count":0,"items":[]}}', True))
                elif path.startswith("/chat/history"):
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], b'{"result":{"chat_events":[]}}', True))
                else:
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], b'{"ok":true}', True))
        except Exception:
            pass

    def _run_ws():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def _srv():
            fut = loop.create_future()
            ws_stop["loop"], ws_stop["fut"] = loop, fut
            async with websockets.serve(ws_handler, "127.0.0.1", 0) as s:
                ws_port_box.append(s.sockets[0].getsockname()[1])
                ws_ready.set()
                await fut

        loop.run_until_complete(_srv())
        loop.close()

    threading.Thread(target=_run_ws, daemon=True).start()
    assert ws_ready.wait(10.0)
    ws_port = ws_port_box[0]

    orig_http = eng_mod._muse_http_request
    orig_ws = nc.websocket.create_connection
    orig_delay = app_mod.BUSY_RETRY_DELAY
    orig_min_rem = app_mod.BUSY_RETRY_MIN_REMAINING

    class _FakeHTTP:
        def __init__(self, code, body):
            self.status_code = code
            self._body = body
            self.text = json.dumps(body)
            self.headers = {}
            self.cookies = []

        def json(self):
            return self._body

    def _fake_http(method, url, **kw):
        ck_hdr = (kw.get("headers") or {}).get("Cookie", "")
        vm_tag = ck_hdr.split("hatch_sess=")[-1].split(";")[0] if "hatch_sess=" in ck_hdr else "vm_x"
        if "/api/session" in url:
            return _FakeHTTP(200, {"status": "assigned", "vm_id": f"vm_{vm_tag}", "vm_state": "RUNNING", "endpoint_url": f"wss://vm_{vm_tag}.metaaivm.com/"})
        if "/api/hatch/token" in url:
            return _FakeHTTP(200, {"token": f"tk_{vm_tag}", "notary_token": "nt"})
        return _FakeHTTP(404, {})

    eng_mod._muse_http_request = _fake_http
    nc.websocket.create_connection = lambda url, **kw: orig_ws(
        url.replace("wss://hatch.metaaivm.com/v1/noise", f"ws://127.0.0.1:{ws_port}/v1/noise"), **kw
    )
    app_mod.BUSY_RETRY_DELAY = 0.05
    app_mod.BUSY_RETRY_MIN_REMAINING = 0.0

    rust_bin = _resolve_rust_worker_bin()
    if not rust_bin.is_file():
        import pytest
        pytest.skip(f"Compiled muse-noise-worker binary not found at {rust_bin}; build rust-worker or set MUSE2API_RUST_WORKER_BIN")
    rust_port = _free_port()
    os.environ["MUSE2API_RUST_WORKER"] = "1"
    os.environ["MUSE2API_NOISE_WS_URL"] = f"ws://127.0.0.1:{ws_port}/v1/noise"
    app_mod.CFG.transport = "noise"
    app_mod.CFG.rust_worker_port = rust_port
    app_mod.CFG.rust_worker_bin = str(rust_bin)

    app_mod.store.clear_tasks(0)
    for old_a in list(app_mod.store.accounts):
        if old_a.get("id"):
            app_mod.store.delete_account(old_a["id"])
    now = int(time.time())
    accs = []
    for lbl in ("acc-A", "acc-B", "acc-C"):
        a = app_mod.store.add_account({"hatch_sess": lbl}, label=lbl)
        app_mod.store.mark(a["id"], True, "OK")
        app_mod.store.update_account(a["id"], synced_at=now)
        accs.append(app_mod.store.get_account(a["id"]))

    png_uri = _make_png_uri()
    headers = {"Authorization": f"Bearer {app_mod.CFG.api_key}"}

    assert rust_bridge.start(app_mod.CFG) is True
    try:
        async def _verify_pipeline(use_rust: bool):
            os.environ["MUSE2API_RUST_WORKER"] = "1" if use_rust else "0"
            nc.invalidate_token_cache(None)
            nc.close_warm_connections()
            for a in accs:
                app_mod.store.clear_video_limit(a["id"])
                rust_bridge.evict_account(a["id"])

            transport = httpx.ASGITransport(app=app_mod.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://audit") as client:
                # Explicitly enable ALL hostile Admin settings identified on screenshot!
                r_rt = await client.put(
                    "/admin/runtime-settings",
                    headers=headers,
                    json={
                        "video_hedge": True,
                        "busy_retries": 3,
                        "max_tasks": 500,
                        "mcp_enabled": True,
                        "max_concurrency": 8,
                    },
                )
                assert r_rt.status_code == 200
                assert app_mod.VIDEO_HEDGE is True and app_mod.BUSY_RETRIES == 3

                async def _submit_and_wait(body: dict, idem: str) -> dict:
                    with app_mod._OVERLOAD_LOCK:
                        app_mod._last_overload = app_mod.time.monotonic()
                    state["chat_stream_posts"] = 0
                    state["vm_ids_seen"].clear()
                    r = await client.post("/v1/videos", headers={**headers, "Idempotency-Key": idem}, json=body)
                    assert r.status_code == 200, r.text
                    tid = r.json()["id"]
                    for _ in range(120):
                        d = (await client.get(f"/v1/videos/{tid}", headers=headers)).json()
                        if d["status"] in ("completed", "failed"):
                            return d
                        await asyncio.sleep(0.05)
                    raise AssertionError(f"Task {tid} timed out in test")

                tag = "rust" if use_rust else "py"

                # 1) Pinned `account_id` (without one_send field) during active 503 overload + 503 reply
                state["mode"] = "busy_503"
                d1 = await _submit_and_wait(
                    {"prompt": "503 pinned test", "image": png_uri, "account_id": accs[0]["id"], "duration": 5},
                    f"p2d-{tag}-503-pinned",
                )
                assert d1["status"] == "failed" and d1["error_code"] == "SERVICE_BUSY" and d1["sent"] is True
                assert state["chat_stream_posts"] == 1, f"Expected strictly 1 send on 503 pinned, got {state['chat_stream_posts']}"

                # 2) `one_send=True` WITHOUT `account_id` during active 503 overload + 503 reply
                state["mode"] = "busy_503"
                d2 = await _submit_and_wait(
                    {"prompt": "503 one_send unpinned", "image": png_uri, "one_send": True, "duration": 5},
                    f"p2d-{tag}-503-onesend",
                )
                assert d2["status"] == "failed" and d2["error_code"] == "SERVICE_BUSY" and d2["sent"] is True
                assert state["chat_stream_posts"] == 1, f"Expected 0 hedge & 0 retry on one_send=True, got {state['chat_stream_posts']}"

                # 3) `one_send=True` WITHOUT `account_id` on policy refusal (upstream normally rotates 1x on policy!)
                state["mode"] = "policy_refusal"
                d3 = await _submit_and_wait(
                    {"prompt": "policy one_send", "image": png_uri, "one_send": True, "duration": 5},
                    f"p2d-{tag}-policy-onesend",
                )
                assert d3["status"] == "failed" and d3["error_code"] == "REFUSAL_POLICY" and d3["sent"] is True
                assert state["chat_stream_posts"] == 1

                # 4) Pinned `account_id` on 168h weekly limit -> 1 send, 0 failover to acc-B/acc-C
                state["mode"] = "weekly_168h"
                d4 = await _submit_and_wait(
                    {"prompt": "weekly pinned", "image": png_uri, "account_id": accs[0]["id"], "duration": 5},
                    f"p2d-{tag}-wk-pinned",
                )
                assert d4["status"] == "failed" and d4["error_code"] == "WEEKLY_VIDEO_LIMIT"
                assert state["chat_stream_posts"] == 1
                app_mod.store.clear_video_limit(accs[0]["id"])

                # 5) Pinned `account_id` on post-send socket drop -> 1 send, UNKNOWN_AFTER_SEND
                state["mode"] = "drop_after_send"
                d5 = await _submit_and_wait(
                    {"prompt": "drop pinned", "image": png_uri, "account_id": accs[1]["id"], "duration": 5},
                    f"p2d-{tag}-drop-pinned",
                )
                assert d5["status"] == "failed" and d5["error_code"] == "UNKNOWN_AFTER_SEND" and d5["sent"] is True
                assert state["chat_stream_posts"] == 1

        # Verify BOTH Async Rust pipeline AND Sync Python Noise pipeline!
        asyncio.run(_verify_pipeline(use_rust=True))
        asyncio.run(_verify_pipeline(use_rust=False))
    finally:
        rust_bridge.stop()
        os.environ.pop("MUSE2API_NOISE_WS_URL", None)
        os.environ["MUSE2API_RUST_WORKER"] = "0"
        eng_mod._muse_http_request = orig_http
        nc.websocket.create_connection = orig_ws
        app_mod.BUSY_RETRY_DELAY = orig_delay
        app_mod.BUSY_RETRY_MIN_REMAINING = orig_min_rem
        nc.close_warm_connections()
        if "loop" in ws_stop:
            ws_stop["loop"].call_soon_threadsafe(ws_stop["fut"].set_result, True)


# ---------------------------------------------------------------------------
# Requirement #2: `max_tasks = 500` Stress Test with 3,200 Tasks + Restart
# ---------------------------------------------------------------------------
def test_req2_max_tasks_500_with_3200_tasks_preserves_all_flowkit_lookup_unknown_and_7d_history(tmp_path):
    t_home = tmp_path / "max500_home"
    t_home.mkdir(parents=True, exist_ok=True)
    cfg = Config(base_dir=str(t_home), max_tasks=500)
    cfg.ensure_dirs()

    st = Store(cfg)
    now = int(time.time())
    fk_records: list[tuple[str, str, str]] = []  # (raw_idem, key_hash, tid)
    try:
        acc = st.add_account({"hatch_sess": "s_hist_1"}, label="hist-acc-1")
        aid = acc["id"]
        st.mark(aid, True, "OK")

        # 1. Create 2,400 FlowKit / reconciliation-critical tasks while max_tasks == 500!
        for i in range(2400):
            raw_idem = f"flowkit-muse-2400-{i:04d}"
            kh = hashlib.sha256(raw_idem.encode()).hexdigest()
            rh = hashlib.sha256(f"req-{i}".encode()).hexdigest()
            ts = now - 5 * 86400 + i * 60
            t = st.create_task(
                "video",
                f"flowkit prompt {i}",
                account_id=aid,
                account=aid,
                one_send=True,
                sent=False,
                duration=10,
                video_request_key=kh,
                video_request_hash=rh,
            )
            tid = t["id"]
            if i < 1800:
                st.update_task(tid, status="completed", progress=100, sent=True, duration=10, created_at=ts, updated_at=ts + 45)
            elif i < 2100:
                st.update_task(tid, status="failed", sent=True, error_code="UNKNOWN_AFTER_SEND", error="connection dropped", created_at=ts, updated_at=ts + 30)
            elif i < 2250:
                st.update_task(tid, status="failed", sent=None, error_code="INTERRUPTED", error="Interrupted by server restart", created_at=ts, updated_at=ts + 15)
            else:
                st.update_task(tid, status="failed", sent=True, error_code="TIMEOUT", error="Generation timed out", created_at=ts, updated_at=ts + 600)
            fk_records.append((raw_idem, kh, tid))

        # 2. Flood 800 newer ephemeral non-FlowKit tasks (no video_request_key, no one_send, no account_id)
        ephemeral_ids = []
        for j in range(800):
            te = st.create_task("image", f"ephemeral studio image {j}")
            st.update_task(te["id"], status="completed", progress=100)
            ephemeral_ids.append(te["id"])

        st.flush(checkpoint=True)
    finally:
        st.close()

    # 3. Reload Store with max_tasks=500 (Store.__init__ runs _prune_tasks(force=True) + seed_video_history_from_tasks!)
    st2 = Store(cfg)
    try:
        # Ephemeral non-FlowKit tasks WERE pruned down to <= 500
        surviving_ephemeral = sum(1 for eid in ephemeral_ids if st2.get_task(eid) is not None)
        assert surviving_ephemeral <= 500, f"Expected ephemeral tasks capped at 500, got {surviving_ephemeral}"

        # ALL 2,400 FlowKit tasks (completed, UNKNOWN_AFTER_SEND, INTERRUPTED, TIMEOUT) MUST survive 100%!
        for idx_check, (raw_idem, kh, tid) in enumerate(fk_records):
            loaded_t = st2.get_task(tid)
            assert loaded_t is not None, f"FlowKit task #{idx_check} ({tid}) was lost under max_tasks=500!"
            by_key = st2.find_task_by_video_key(kh)
            assert by_key is not None and by_key["id"] == tid, f"Idempotency-Key index lost for #{idx_check}"

        # Batch lookup across all 2,400 keys in chunks of 200 (matching /admin/tasks/lookup max_length=200)
        total_looked_up = 0
        for start in range(0, len(fk_records), 200):
            batch_hashes = [kh for _, kh, _ in fk_records[start:start + 200]]
            found = st2.lookup_video_tasks(batch_hashes)
            assert len(found) == len(batch_hashes)
            total_looked_up += len(found)
        assert total_looked_up == 2400

        # Verify 7-day second-based video history was preserved on reload!
        listed_acc = next(a for a in st2.list_accounts() if a["id"] == aid)
        assert listed_acc["video_7d_sec"] > 0 and listed_acc["video_7d_count"] > 0
    finally:
        st2.close()


def test_req2b_overflow_12500_flowkit_tasks_never_evicts_unresolved_unknown_interrupted_timeout_or_causes_duplicate_send(tmp_path):
    """Overflow >10,000 FlowKit tasks (12,920 total) with max_tasks=500:
    - 300 OLDEST unresolved UNKNOWN_AFTER_SEND / INTERRUPTED / TIMEOUT tasks survive 100%
      (never displaced by 12,000 newer completed FlowKit tasks).
    - Replaying Idempotency-Key for old unresolved tasks returns existing task_id (0 duplicate send).
    - 20 active queued/processing tasks survive 100%.
    - 12,000 completed FlowKit tasks prune cleanly to newest 10,000 (oldest 2,000 resolved dropped).
    - 600 ephemeral non-FlowKit tasks cap at <=500.
    """
    t_home = tmp_path / "overflow12k_home"
    t_home.mkdir(parents=True, exist_ok=True)
    cfg = Config(base_dir=str(t_home), max_tasks=500)
    cfg.ensure_dirs()

    st = Store(cfg)
    now = int(time.time())
    unresolved_recs: list[tuple[str, str, str, str]] = []  # (raw_idem, key_hash, tid, expected_code)
    completed_recs: list[tuple[str, str, str]] = []
    active_ids: list[str] = []
    ephemeral_ids: list[str] = []
    t_seed0 = time.perf_counter()
    try:
        acc = st.add_account({"hatch_sess": "s_ovf_1"}, label="ovf-acc-1")
        aid = acc["id"]
        st.mark(aid, True, "OK")

        # 1. Seed 300 OLDEST unresolved tasks first (t = now - 10d)
        for i in range(300):
            raw_idem = f"fk-ovf-unresolved-{i:04d}"
            kh = hashlib.sha256(raw_idem.encode()).hexdigest()
            prompt_txt = f"unresolved clip {i}"
            req_hash = hashlib.sha256(
                json.dumps(
                    app_mod.VideoRequest(prompt=prompt_txt, account_id=aid, duration=5).model_dump(),
                    sort_keys=True, ensure_ascii=False, default=str,
                ).encode()
            ).hexdigest()
            ts = now - 10 * 86400 + i
            t = {
                "id": f"task_unres_{i:04d}",
                "object": "task",
                "kind": "video",
                "prompt": prompt_txt,
                "status": "failed",
                "created_at": ts,
                "updated_at": ts + 10,
                "account_id": aid,
                "account": aid,
                "one_send": True,
                "video_request_key": kh,
                "video_request_hash": req_hash,
                "result": None,
                "error": "unresolved fault",
            }
            if i < 100:
                code, sent_val = "UNKNOWN_AFTER_SEND", True
            elif i < 200:
                code, sent_val = "INTERRUPTED", None
            else:
                code, sent_val = "TIMEOUT", True
            t["error_code"] = code
            t["sent"] = sent_val
            if i >= 280:
                t["scheduled_task"] = True
            st.tasks[t["id"]] = t
            unresolved_recs.append((raw_idem, kh, t["id"], code))

        # 2. Seed 20 active queued/processing tasks
        for a_idx in range(20):
            tid = f"task_active_{a_idx:02d}"
            kh = hashlib.sha256(f"fk-ovf-active-{a_idx:02d}".encode()).hexdigest()
            st.tasks[tid] = {
                "id": tid,
                "object": "task",
                "kind": "video",
                "prompt": f"active clip {a_idx}",
                "status": "queued" if a_idx < 10 else "processing",
                "created_at": now - 120 + a_idx,
                "updated_at": now - 60 + a_idx,
                "account_id": aid,
                "one_send": True,
                "sent": False if a_idx < 10 else None,
                "video_request_key": kh,
                "video_request_hash": f"ha_{a_idx}",
                "result": None,
                "error": None,
            }
            active_ids.append(tid)

        # 3. Seed 12,000 NEWER resolved `completed` FlowKit tasks (pushing past 10,000 floor!)
        for j in range(12_000):
            raw_idem = f"fk-ovf-done-{j:05d}"
            kh = hashlib.sha256(raw_idem.encode()).hexdigest()
            tid = f"task_done_{j:05d}"
            ts = now - 5 * 86400 + j * 30
            st.tasks[tid] = {
                "id": tid,
                "object": "task",
                "kind": "video",
                "prompt": f"done clip {j}",
                "status": "completed",
                "created_at": ts,
                "updated_at": ts + 20,
                "account_id": aid,
                "account": aid,
                "one_send": True,
                "sent": True,
                "duration": 5,
                "video_request_key": kh,
                "video_request_hash": f"hd_{j}",
                "result": {"filename": "ok.mp4", "bytes": 100, "kind": "video"},
                "error": None,
            }
            completed_recs.append((raw_idem, kh, tid))

        # 4. Seed 600 ephemeral non-FlowKit tasks (no video_request_key / one_send / account_id)
        for e_idx in range(600):
            tid = f"task_eph_{e_idx:04d}"
            ts = now - 1000 + e_idx
            st.tasks[tid] = {
                "id": tid,
                "object": "task",
                "kind": "image",
                "prompt": f"ephemeral {e_idx}",
                "status": "completed",
                "created_at": ts,
                "updated_at": ts + 5,
                "result": None,
                "error": None,
            }
            ephemeral_ids.append(tid)

        st._rebuild_task_index()
        st._has_flowkit_protected = True
        st._db_upsert_tasks(st.tasks.values())

        # Trigger live steady-state create_task prune + explicit force prune
        st._compat_prune_skip_until = 0
        dropped_live = st._prune_tasks(force=False)
        assert len(dropped_live) == 2100, f"Expected 2000 oldest completed + 100 oldest ephemeral dropped, got {len(dropped_live)}"
        st._mark_tasks_deleted_locked(dropped_live)
        st.flush(checkpoint=True)
    finally:
        st.close()

    # 5. Reload Store from SQLite (runs _prune_tasks(force=True) on restart!)
    st2 = Store(cfg)
    elapsed_s = time.perf_counter() - t_seed0
    try:
        assert elapsed_s < 15.0, f"12,920-task prune & reload too slow: {elapsed_s:.2f}s"

        # A) ALL 300 OLDEST unresolved UNKNOWN / INTERRUPTED / TIMEOUT tasks MUST survive 100%!
        for raw_idem, kh, tid, expected_code in unresolved_recs:
            t_obj = st2.get_task(tid)
            assert t_obj is not None, f"Unresolved task {tid} ({expected_code}) was evicted!"
            assert t_obj["error_code"] == expected_code
            by_k = st2.find_task_by_video_key(kh)
            assert by_k is not None and by_k["id"] == tid
        for start in range(0, 300, 150):
            chunk_hashes = [kh for _, kh, _, _ in unresolved_recs[start:start + 150]]
            found = st2.lookup_video_tasks(chunk_hashes)
            assert len(found) == len(chunk_hashes)

        # B) ALL 20 active queued/processing tasks MUST survive 100%!
        assert all(st2.get_task(tid) is not None for tid in active_ids)

        # C) Newest 10,000 completed FlowKit tasks survive; oldest 2,000 completed dropped cleanly
        surviving_done = [tid for _, _, tid in completed_recs if st2.get_task(tid) is not None]
        assert len(surviving_done) == 10_000
        assert st2.get_task(completed_recs[0][2]) is None
        assert st2.get_task(completed_recs[1999][2]) is None
        assert st2.get_task(completed_recs[2000][2]) is not None
        assert st2.get_task(completed_recs[-1][2]) is not None
        assert st2.find_task_by_video_key(completed_recs[2000][1])["id"] == completed_recs[2000][2]
        assert st2.find_task_by_video_key(completed_recs[-1][1])["id"] == completed_recs[-1][2]

        # D) Ephemeral tasks capped at 500
        surviving_eph = sum(1 for eid in ephemeral_ids if st2.get_task(eid) is not None)
        assert surviving_eph == 500

        # E) End-to-end HTTP replay & GET reconciliation against reloaded Store:
        # Replaying Idempotency-Key for OLDEST UNKNOWN_AFTER_SEND, INTERRUPTED, TIMEOUT triggers 0 sends!
        orig_store = app_mod.store
        orig_pool_store = app_mod.ACCOUNT_POOL.store
        app_mod.store = st2
        app_mod.ACCOUNT_POOL.store = st2
        gen_invoked = [0]

        def _forbid_send(*a, **kw):
            gen_invoked[0] += 1
            raise AssertionError("Duplicate send MUST NOT happen on Idempotency-Key replay of unresolved task!")

        try:
            async def _check_http_reconcile_and_dedup():
                headers = {"Authorization": f"Bearer {app_mod.CFG.api_key}"}
                transport = httpx.ASGITransport(app=app_mod.app)
                async with httpx.AsyncClient(transport=transport, base_url="http://ovf12k") as c:
                    for sample_idx in (0, 100, 200, 299):
                        raw_idem, kh, tid, expected_code = unresolved_recs[sample_idx]
                        r_get = await c.get(f"/v1/videos/{tid}", headers=headers)
                        assert r_get.status_code == 200
                        assert r_get.json()["error_code"] == expected_code

                        r_replay = await c.post(
                            "/v1/videos",
                            headers={**headers, "Idempotency-Key": raw_idem},
                            json={"prompt": f"unresolved clip {sample_idx}", "account_id": aid, "duration": 5},
                        )
                        assert r_replay.status_code == 200
                        assert r_replay.json()["id"] == tid

                        r_lu = await c.post(
                            "/admin/tasks/lookup",
                            headers=headers,
                            json={"video_request_keys": [kh]},
                        )
                        assert r_lu.status_code == 200
                        assert r_lu.json()["found"][kh]["id"] == tid
                        assert r_lu.json()["found"][kh]["error_code"] == expected_code

            from unittest.mock import patch
            with patch.object(app_mod, "_run_generation", side_effect=_forbid_send), \
                 patch.object(app_mod, "_arun_generation", side_effect=_forbid_send):
                asyncio.run(_check_http_reconcile_and_dedup())
            assert gen_invoked[0] == 0
        finally:
            app_mod.store = orig_store
            app_mod.ACCOUNT_POOL.store = orig_pool_store
    finally:
        st2.close()


# ---------------------------------------------------------------------------
# Requirement #3: Hardened FlowKit Production Profile (`MUSE2API_FLOWKIT_PROFILE=1`)
# ---------------------------------------------------------------------------
def test_req3_flowkit_production_profile_disables_hedge_mcp_tunnel_cli_setup_and_online_upgrade(tmp_path):
    prof_home = tmp_path / "fk_prof_home"
    prof_home.mkdir(parents=True, exist_ok=True)

    probe_code = """
import asyncio, json, os, sys
import httpx

from muse2api import app as app_mod

async def _probe():
    headers = {"Authorization": f"Bearer {app_mod.CFG.api_key}"}
    transport = httpx.ASGITransport(app=app_mod.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18611") as c:
        rt = (await c.get("/admin/runtime-settings", headers=headers)).json()
        rt_s = rt.get("settings") or rt
        r_mcp = await c.post("/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        r_tun_get = await c.get("/admin/tunnel", headers=headers)
        r_tun_start = await c.post("/admin/tunnel/start", headers=headers, json={"mode": "quick"})
        r_tun_cf = await c.post("/admin/tunnel/cf-login", headers=headers)
        r_cli_get = await c.get("/admin/cli-tools", headers=headers)
        r_cli_apply = await c.post("/admin/cli-tools/claude/apply", headers=headers, json={"model": "muse-spark"})
        r_upg = await c.post("/admin/update/upgrade", headers=headers, json={"restart": False})
        return {
            "runtime_settings": rt_s,
            "mcp_status": r_mcp.status_code,
            "tunnel_get_status": r_tun_get.status_code,
            "tunnel_start_status": r_tun_start.status_code,
            "tunnel_cf_login_status": r_tun_cf.status_code,
            "cli_local_supported": r_cli_get.json().get("local_supported"),
            "cli_apply_status": r_cli_apply.status_code,
            "upgrade_status": r_upg.status_code,
            "managed_deployment": app_mod.MANAGED_DEPLOYMENT,
        }

try:
    res = asyncio.run(_probe())
finally:
    app_mod.store.close()
print("PROF_JSON:" + json.dumps(res))
"""
    clean_env = {
        k: v for k, v in os.environ.items()
        if not k.startswith("MUSE2API_")
    }
    clean_env.update({
        "MUSE2API_HOME": str(prof_home),
        "MUSE2API_PROFILE_ROOT": str(prof_home / "profiles"),
        "MUSE2API_KEY": "m2a_prod_profile_test_key",
        "MUSE2API_FLOWKIT_PROFILE": "1",
        "MUSE2API_RUST_WORKER": "0",
        "PYTHONPATH": f"{ROOT / 'src'}{os.pathsep}{ROOT}",
        "PYTHONUTF8": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    proc = subprocess.run(
        [sys.executable, "-B", "-c", probe_code],
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    line = next(l[len("PROF_JSON:"):] for l in proc.stdout.splitlines() if l.startswith("PROF_JSON:"))
    res = json.loads(line)
    rt = res["runtime_settings"]

    assert rt["video_hedge"] is False
    assert rt["mcp_enabled"] is False
    assert rt["tool_protocol"] is False
    assert rt["rtk_compress_enabled"] is False
    assert rt["thread_cache_enabled"] is False
    assert rt["keepalive_disabled_accounts"] is False
    assert rt["estimate_usage"] is False
    assert rt["max_tasks"] == 5000
    assert rt["max_concurrency"] == 16

    assert res["mcp_status"] == 404
    assert res["tunnel_get_status"] == 200
    assert res["tunnel_start_status"] == 403
    assert res["tunnel_cf_login_status"] == 403
    assert res["cli_local_supported"] is False
    assert res["cli_apply_status"] == 403
    assert res["upgrade_status"] == 409
    assert res["managed_deployment"] is True


# ---------------------------------------------------------------------------
# Requirement #5: 4-Stage Bidirectional Upgrade & Rollback Drill (v2.0.3 <-> v2.2.1)
# ---------------------------------------------------------------------------
def test_req5_bidirectional_upgrade_and_rollback_v203_to_v221_to_v203_to_v221(tmp_path):
    if V203_COMPAT_ROOT is None or not V203_COMPAT_ROOT.is_dir():
        import pytest
        pytest.skip("Set MUSE2API_V203_COMPAT_ROOT to run cross-version v2.0.3 <-> v2.2.1 rollback drill")
    shared_home = tmp_path / "drill_home"
    shared_home.mkdir(parents=True, exist_ok=True)
    state_file = tmp_path / "drill_state.json"

    def _run_stage(ws_root: Path, is_v221: bool, stage_script: str) -> dict:
        env = {k: v for k, v in os.environ.items() if not k.startswith("MUSE2API_")}
        py_path = f"{ws_root / 'src'}{os.pathsep}{ws_root}" if is_v221 else str(ws_root)
        env.update({
            "MUSE2API_HOME": str(shared_home),
            "MUSE2API_PROFILE_ROOT": str(shared_home / "profiles"),
            "MUSE2API_KEY": "m2a_drill_secret_key",
            "MUSE2API_RUST_WORKER": "0",
            "MUSE2API_AUTO_UPDATE": "0",
            "MUSE2API_FLOWKIT_PROFILE": "1",
            "PYTHONPATH": py_path,
            "PYTHONUTF8": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        r = subprocess.run(
            [sys.executable, "-B", "-c", stage_script, str(state_file)],
            cwd=str(ws_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert r.returncode == 0, f"Stage failed (v221={is_v221}):\nSTDOUT:\n{r.stdout}\nSTDERR:\n{r.stderr}"
        line = next(l[len("STAGE_OK:"):] for l in r.stdout.splitlines() if l.startswith("STAGE_OK:"))
        return json.loads(line)

    # STAGE 1: Seed realistic 245-account + 120-task Production baseline on `v2.0.3-compat`
    stage1_code = """
import hashlib, json, os, sys, time
import app as app_mod

now = int(time.time())
weekly_ids, disabled_ids, healthy_ids = [], [], []
for i in range(245):
    a = app_mod.store.add_account({"hatch_sess": f"s203_{i:03d}", "__Host-hatch_one_tap": f"ot_{i:03d}"}, label=f"prod-{i:03d}")
    aid = a["id"]
    app_mod.store.mark(aid, True, "OK")
    if i < 3:
        app_mod.store.update_account(aid, enabled=False)
        disabled_ids.append(aid)
    elif i < 85:
        app_mod.store.record_video_limit(aid, "WEEKLY_VIDEO_LIMIT", now + 7 * 86400 - i * 60, scheduled_task=(i % 5 == 0))
        weekly_ids.append(aid)
    else:
        app_mod.store.record_video_success(aid)
        healthy_ids.append(aid)

os.makedirs(app_mod.CFG.media_dir, exist_ok=True)
mp4_p = os.path.join(app_mod.CFG.media_dir, "v203_hist.mp4")
with open(mp4_p, "wb") as f:
    f.write(b"\\x00\\x00\\x00\\x10ftypisom\\x00\\x00\\x00\\x00mdat")

s1_tasks = {}
for j in range(120):
    kh = hashlib.sha256(f"s1-idem-{j:03d}".encode()).hexdigest()
    t = app_mod.store.create_task(
        "video", f"s1 clip {j}", account_id=healthy_ids[j % len(healthy_ids)],
        one_send=True, sent=True, video_request_key=kh, video_request_hash=f"h1_{j}"
    )
    if j < 100:
        app_mod.store.update_task(t["id"], status="completed", progress=100, sent=True, result={"filename": "v203_hist.mp4", "bytes": 24, "kind": "video"})
    else:
        app_mod.store.update_task(t["id"], status="failed", sent=True, error_code="UNKNOWN_AFTER_SEND", error="socket drop")
    s1_tasks[kh] = t["id"]

app_mod.store.close()
meta = {"now": now, "weekly_ids": weekly_ids, "disabled_ids": disabled_ids, "healthy_ids": healthy_ids, "s1_tasks": s1_tasks}
with open(sys.argv[1], "w", encoding="utf-8") as mf:
    json.dump(meta, mf)
print("STAGE_OK:" + json.dumps({"accounts": 245, "tasks": len(s1_tasks)}))
"""
    s1 = _run_stage(V203_COMPAT_ROOT, False, stage1_code)
    assert s1 == {"accounts": 245, "tasks": 120}

    # STAGE 2: Upgrade in-place to `v2.2.1-compat` -> verify 100% Stage 1 data + generate NEW accounts, cooldowns, video_events, video_enabled=False, and tasks!
    stage2_code = """
import hashlib, json, sys, time
from muse2api import app as app_mod

meta = json.load(open(sys.argv[1], encoding="utf-8"))
assert len(app_mod.store.accounts) == 245
listed = {a["id"]: a for a in app_mod.store.list_accounts()}
for wid in meta["weekly_ids"]:
    assert listed[wid]["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
    assert listed[wid]["video_limit_until"] > int(time.time()) + 6 * 86400
for did in meta["disabled_ids"]:
    assert listed[did]["enabled"] is False
found_s1 = app_mod.store.lookup_video_tasks(list(meta["s1_tasks"].keys()))
assert len(found_s1) == 120

# Create NEW data while running on v2.2.1-compat!
now2 = int(time.time())
a_new1 = app_mod.store.add_account({"hatch_sess": "s221_new_1"}, label="v221-new-246")
a_new2 = app_mod.store.add_account({"hatch_sess": "s221_new_2"}, label="v221-new-247")
app_mod.store.mark(a_new1["id"], True, "OK")
app_mod.store.mark(a_new2["id"], True, "OK")
app_mod.store.record_video_success(a_new1["id"], duration_sec=15)
app_mod.store.update_account(a_new2["id"], enabled=True, video_enabled=False)

# Record new 24h & 1h cooldowns on two Stage 1 healthy accounts
cd24_id = meta["healthy_ids"][0]
cd1_id = meta["healthy_ids"][1]
app_mod.store.record_video_limit(cd24_id, "LIMIT_REACHED", now2 + 86400)
app_mod.store.record_video_limit(cd1_id, "HOURLY_VIDEO_LIMIT", now2 + 3600)

s2_tasks = {}
for k in range(30):
    kh = hashlib.sha256(f"s2-v221-idem-{k:02d}".encode()).hexdigest()
    t = app_mod.store.create_task(
        "video", f"s2 v221 clip {k}", account_id=a_new1["id"],
        one_send=True, sent=False, duration=15, video_request_key=kh, video_request_hash=f"h2_{k}"
    )
    if k < 20:
        app_mod.store.update_task(t["id"], status="completed", progress=100, sent=True, duration=15)
    elif k < 25:
        app_mod.store.update_task(t["id"], status="failed", sent=True, error_code="UNKNOWN_AFTER_SEND", error="post-send drop")
    else:
        # New P0 sent=None INTERRUPTED state introduced in v2.2.1 Phase 2C!
        app_mod.store.update_task(t["id"], status="failed", sent=None, error_code="INTERRUPTED", error="Interrupted mid-dispatch")
    s2_tasks[kh] = t["id"]

app_mod.store.flush(checkpoint=True)
app_mod.store.close()
meta.update({"a_new1": a_new1["id"], "a_new2": a_new2["id"], "cd24_id": cd24_id, "cd1_id": cd1_id, "s2_tasks": s2_tasks})
json.dump(meta, open(sys.argv[1], "w", encoding="utf-8"))
print("STAGE_OK:" + json.dumps({"accounts": 247, "s2_tasks": len(s2_tasks)}))
"""
    s2 = _run_stage(ROOT, True, stage2_code)
    assert s2 == {"accounts": 247, "s2_tasks": 30}

    # STAGE 3: Live-DB Rollback to `v2.0.3-compat` -> verify ZERO loss of Stage 2 new accounts, cooldowns & tasks, and create Stage 3 tasks!
    stage3_code = """
import hashlib, json, sys, time
import app as app_mod

meta = json.load(open(sys.argv[1], encoding="utf-8"))
assert len(app_mod.store.accounts) == 247, f"Expected 247 accounts on rollback, got {len(app_mod.store.accounts)}"

listed = {a["id"]: a for a in app_mod.store.list_accounts()}
assert listed[meta["a_new1"]]["label"] == "v221-new-246"
assert listed[meta["a_new2"]]["label"] == "v221-new-247"
assert listed[meta["cd24_id"]]["video_limit_kind"] == "LIMIT_REACHED"
assert listed[meta["cd1_id"]]["video_limit_kind"] == "HOURLY_VIDEO_LIMIT"
for wid in meta["weekly_ids"]:
    assert listed[wid]["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"

# Both Stage 1 (120) and Stage 2 (30) Idempotency-Key tasks MUST be lookup-able in rolled-back v2.0.3!
found_s1 = app_mod.store.lookup_video_tasks(list(meta["s1_tasks"].keys()))
found_s2 = app_mod.store.lookup_video_tasks(list(meta["s2_tasks"].keys()))
assert len(found_s1) == 120 and len(found_s2) == 30

# Mutate a_new2 note in v2.0.3 and create 10 new Stage 3 tasks during rollback!
app_mod.store.mark(meta["a_new2"], True, "Touched during v2.0.3 rollback")
s3_tasks = {}
for m in range(10):
    kh = hashlib.sha256(f"s3-rollback-idem-{m:02d}".encode()).hexdigest()
    t = app_mod.store.create_task(
        "video", f"s3 rollback clip {m}", account_id=meta["a_new1"],
        one_send=True, sent=True, video_request_key=kh, video_request_hash=f"h3_{m}"
    )
    app_mod.store.update_task(t["id"], status="completed", progress=100, sent=True)
    s3_tasks[kh] = t["id"]

app_mod.store.close()
meta["s3_tasks"] = s3_tasks
json.dump(meta, open(sys.argv[1], "w", encoding="utf-8"))
print("STAGE_OK:" + json.dumps({"accounts": 247, "total_tasks": len(app_mod.store.tasks)}))
"""
    s3 = _run_stage(V203_COMPAT_ROOT, False, stage3_code)
    assert s3 == {"accounts": 247, "total_tasks": 160}

    # STAGE 4: Re-Upgrade back to `v2.2.1-compat` -> verify ALL 247 accounts, ALL 160 tasks (S1+S2+S3), `video_events` (15s), and `video_enabled=False` survived round-trip!
    stage4_code = """
import json, sys
from muse2api import app as app_mod

meta = json.load(open(sys.argv[1], encoding="utf-8"))
assert len(app_mod.store.accounts) == 247
assert len(app_mod.store.tasks) == 160

listed = {a["id"]: a for a in app_mod.store.list_accounts()}
assert listed[meta["a_new2"]]["video_enabled"] is False, "video_enabled=False must survive v2.0.3 round-trip!"
assert listed[meta["a_new1"]]["video_7d_sec"] >= 15, f"Expected >=15s 7d video history on a_new1, got {listed[meta['a_new1']]}"

all_keys = list(meta["s1_tasks"]) + list(meta["s2_tasks"]) + list(meta["s3_tasks"])
assert len(app_mod.store.lookup_video_tasks(all_keys)) == 160

app_mod.store.close()
print("STAGE_OK:" + json.dumps({"accounts": 247, "tasks": 160, "video_enabled_preserved": True}))
"""
    s4 = _run_stage(ROOT, True, stage4_code)
    assert s4 == {"accounts": 247, "tasks": 160, "video_enabled_preserved": True}
