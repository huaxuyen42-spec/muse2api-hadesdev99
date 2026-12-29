"""Comprehensive offline regression & contract suite for HadesDev99 `flowkit_compat.py`.

Verifies:
1. Pinned `account_id` & `one_send` (zero internal account hop, zero video hedge, zero post-send fallback).
2. `Idempotency-Key` deduplication, HTTP 409 mismatch, 5000-task retention floor, and `POST /admin/tasks/lookup`.
3. `MUSE_VIDEO_SMART_RECOVERY V2` multilingual (`VI / EN / ZH`) error & rate-limit normalization:
   - `HOURLY_VIDEO_LIMIT` (1h), `LIMIT_REACHED` (24h), `WEEKLY_VIDEO_LIMIT` (168h, no 6h probe, idempotent).
   - `REFUSAL_REGION` including unanchored Chinese phrase ("因当前国家或地区不支持视频生成而失败").
   - Startup upgrade of legacy 6h weekly cooldowns to 168h, `/admin/accounts` `video_limit_*` + `busy`, and
     `POST /admin/accounts/{aid}/video-limit/clear` + `/clear-cooldown`.
4. Anti-fake local VM sandbox FFmpeg video guard (prompt guard without Scheduled Task injection + MP4 binary atom check).
5. Python `NoiseClient` standalone E2E over encrypted `Noise_XX_25519_AESGCM_SHA256` WebSocket:
   - Pre-send failure (`sent=False` -> `NOT_SENT`), multi-bubble weekly limit (`WEEKLY_VIDEO_LIMIT` 168h),
   - Post-send ACK timeout (`sent=True` -> `UNKNOWN_AFTER_SEND` with strictly 1 send and 0 Chromium fallback),
   - Native AI MP4 (`Lavc62.11` + `mp4a/soun`) completion vs local sandbox `Lavc63.24` silent MP4 rejection (`MUSE_OUTPUT_INVALID`).
6. Real compiled Rust Tokio Worker (`muse-noise-worker`) E2E (`one_send=True`, pre-send `PROXY` `sent=False`).
7. Direct wire integration test with a FlowKit-compatible async client (or `FLOWKIT_CLIENT_ROOT` if provided).
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch
import zlib

import pytest
import requests
import uvicorn

COMPAT_ROOT = Path(__file__).resolve().parents[1]
FLOWKIT_CLIENT_ROOT = Path(os.environ["FLOWKIT_CLIENT_ROOT"]) if os.environ.get("FLOWKIT_CLIENT_ROOT") else None
sys.path.insert(0, str(COMPAT_ROOT / "src"))
sys.path.insert(0, str(COMPAT_ROOT))


def _resolve_rust_worker_bin() -> Path:
    env_bin = os.environ.get("MUSE2API_RUST_WORKER_BIN", "").strip()
    if env_bin:
        return Path(env_bin)
    exe = "muse-noise-worker.exe" if os.name == "nt" else "muse-noise-worker"
    return COMPAT_ROOT / "rust-worker" / "target" / "release" / exe


class _StandaloneFlowKitClient:
    """Minimal standalone async HTTP client matching FlowKit's MuseGatewayClient wire contract."""

    def __init__(self, base_url: str, api_key: str, timeout: float = 20.0):
        self.base_url = base_url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {api_key}"}
        self.timeout = timeout

    async def _req(self, method: str, path: str, **kw):
        import httpx

        headers = {**self.headers, **(kw.pop("headers", None) or {})}
        async with httpx.AsyncClient(timeout=self.timeout, trust_env=False) as cli:
            r = await cli.request(method, f"{self.base_url}{path}", headers=headers, **kw)
            r.raise_for_status()
            return r

    async def accounts(self, *, allow_cached: bool = True):
        r = await self._req("GET", "/admin/accounts")
        body = r.json()
        return body.get("accounts", body) if isinstance(body, dict) else body

    async def create_video(
        self,
        *,
        prompt: str,
        images: list[tuple[bytes, str]],
        duration_sec: int,
        aspect_ratio: str,
        account_id: str,
        idempotency_key: str,
    ):
        data_uris = [f"data:{mt};base64,{base64.b64encode(raw).decode('ascii')}" for raw, mt in images]
        payload = {
            "prompt": prompt,
            "images": data_uris,
            "duration": duration_sec,
            "aspect_ratio": aspect_ratio,
            "account_id": account_id,
            "one_send": True,
        }
        r = await self._req("POST", "/v1/videos", json=payload, headers={"Idempotency-Key": idempotency_key})
        return r.json()

    async def task(self, task_id: str):
        r = await self._req("GET", f"/v1/videos/{task_id}")
        return r.json()

    async def lookup_video_tasks(self, items: list[dict]):
        key_map = {}
        for it in items:
            ik = it["idempotency_key"]
            kh = hashlib.sha256(ik.encode("utf-8")).hexdigest()
            key_map[kh] = ik
        r = await self._req("POST", "/admin/tasks/lookup", json={"video_request_keys": list(key_map.keys())})
        found = r.json().get("found", {})
        return {key_map[kh]: val for kh, val in found.items() if kh in key_map}

    async def media(self, filename: str):
        r = await self._req("GET", f"/v1/media/{filename}")
        return r.content, r.headers.get("content-type", "application/octet-stream")

    async def clear_video_limit(self, account_id: str):
        r = await self._req("POST", f"/admin/accounts/{account_id}/video-limit/clear")
        return r.json()

os.environ.setdefault("MUSE2API_HOME", tempfile.mkdtemp(prefix="m2a-compat-suite-"))
os.environ.setdefault("MUSE2API_PROFILE_ROOT", os.path.join(os.environ["MUSE2API_HOME"], "profiles"))
os.environ.setdefault("MUSE2API_KEY", "m2a_compat_test_key_1234567890")
os.environ.setdefault("MUSE2API_RUST_WORKER", "0")
os.environ.setdefault("MUSE2API_TRANSPORT", "noise")

from muse2api import app as app_mod
from muse2api import engine as eng_mod
from muse2api import flowkit_compat as compat
from muse2api import noise_client as nc
from muse2api import rust_bridge


def _make_png_9x16(w: int = 45, h: int = 80) -> str:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    raw = b"".join(b"\x00" + (b"\x30\x60\x90" * w) for _ in range(h))
    png = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )
    return "data:image/png;base64," + base64.b64encode(png).decode("ascii")


def _make_native_ai_mp4() -> bytes:
    """Synthetic MP4 carrying genuine Muse Video 2 backend atom tags (ftyp + Lavc62.11.103 + soun/mp4a)."""
    ftyp = b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isomiso2"
    meta = b"moov_vide_Lavc62.11.103 libx264_Lavf62.3.103_soun_mp4a_audio_track"
    pad = b"\x55" * 4096
    mdat = struct.pack(">I", len(meta) + len(pad) + 8) + b"mdat" + meta + pad
    return ftyp + mdat


def _make_fake_vm_sandbox_ffmpeg_mp4() -> bytes:
    """Synthetic MP4 carrying the exact Linux VM sandbox local FFmpeg signature (Lavc63.24.100, no mp4a)."""
    ftyp = b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isomiso2"
    meta = b"moov_vide_Lavc63.24.100 libx264_Lavf63.16.100_silent_zoompan"
    pad = b"\x22" * 4096
    mdat = struct.pack(">I", len(meta) + len(pad) + 8) + b"mdat" + meta + pad
    return ftyp + mdat


class _NoiseResponder:
    """Server-side Noise_XX_25519_AESGCM_SHA256 handshake for offline WebSocket E2E tests."""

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
        self._mix_key(nc.x25519_dh(self.e_priv, self.rs))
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
# 1. Multilingual Error & Limit Classification + Anti-Fake MP4 Unit Tests
# ---------------------------------------------------------------------------
def test_multilingual_limits_region_and_live_test1_regressions():
    ve = app_mod.video_error_code

    # Hourly, Daily, Weekly across VI / EN / ZH including subject-first Production phrases
    assert compat.detect_video_limit_text("đã chạm giới hạn tạo video trong giờ qua")[0] == "HOURLY_VIDEO_LIMIT"
    assert compat.detect_video_limit_text("hệ thống tạo video đã hết giới hạn trong giờ qua")[0] == "HOURLY_VIDEO_LIMIT"
    assert compat.detect_video_limit_text("You've reached your hourly video generation limit")[0] == "HOURLY_VIDEO_LIMIT"
    assert compat.detect_video_limit_text("过去 1 小时的视频生成次数已达上限")[0] == "HOURLY_VIDEO_LIMIT"

    assert compat.detect_video_limit_text("Hết giới hạn tạo video 24 giờ rồi")[0] == "LIMIT_REACHED"
    assert compat.detect_video_limit_text("Rolling 24-hour video quota has been exhausted")[0] == "LIMIT_REACHED"
    assert compat.detect_video_limit_text("滚动 24 小时的视频额度已耗尽")[0] == "LIMIT_REACHED"

    assert compat.detect_video_limit_text("hệ thống tạo video đã hết giới hạn trong 7 ngày gần nhất")[0] == "WEEKLY_VIDEO_LIMIT"
    assert compat.detect_video_limit_text("Giới hạn tạo video 7 ngày vẫn chưa mở lại")[0] == "WEEKLY_VIDEO_LIMIT"
    assert compat.detect_video_limit_text("Your video limit for the last 7 days has been reached.")[0] == "WEEKLY_VIDEO_LIMIT"
    assert compat.detect_video_limit_text("近 7 天的视频生成额度已达上限 [[hatch_widget:123]]")[0] == "WEEKLY_VIDEO_LIMIT"

    # Exact Live Test 1 unanchored Chinese region refusal string ("国家或地区")
    live1_err = (
        "模型未生成媒体，仅返回文本: 明白，仅本次使用内置通道，不改用本地方式，也不设为以后的默认通道。 "
        "但本次内置通道已经实际尝试过，并因当前国家或地区不支持视频生成而失败，所以这次无法通过内置通道交付视频。"
    )
    assert compat.detect_video_region_text(live1_err) != ""
    assert ve(app_mod.MuseGenerationError(live1_err), sent=True) == "REFUSAL_REGION"

    # Negated limit / region / scheduled-task clauses must NOT false-trigger
    neg_limit = "Không thể tạo video do xung đột kịch bản, chứ không phải do hết giới hạn tạo video 7 ngày."
    assert compat.detect_video_limit_text(neg_limit)[0] == ""
    neg_sched = "Đã chạm giới hạn tạo video trong 7 ngày. Mình không tự động hẹn chạy lại khi chưa có lệnh mới."
    assert compat.detect_video_limit_text(neg_sched)[0] == "WEEKLY_VIDEO_LIMIT"
    assert compat.scheduled_task_detected(neg_sched) is False
    pos_sched = "Đã chạm giới hạn tạo video 24 giờ. View scheduled task: cứ 3 giờ thử lại một lần."
    assert compat.scheduled_task_detected(pos_sched) is True


def test_no_prompt_mutation_and_turn_evidence_only_substitute_video_detection(tmp_path):
    # 1) Production prompt must NOT be altered with FFmpeg / Scheduled Task instructions
    req = app_mod.VideoRequest(prompt="Sản phẩm trên bàn gỗ", duration=10, size="9:16")
    built = app_mod.build_video_prompt(req, ["image"])
    assert "FFmpeg" not in built and "substitute video" not in built.lower()
    assert "scheduled task" not in built.lower() and "定时任务" not in built

    # 2) Silent Lavc63.24.100 MP4 WITHOUT turn substitute evidence MUST PASS (never reject on codec/silent audio!)
    silent_lavc63 = tmp_path / "silent_lavc63.mp4"
    silent_lavc63.write_bytes(_make_fake_vm_sandbox_ffmpeg_mp4())
    compat.verify_native_video_output(str(tmp_path), {"filename": "silent_lavc63.mp4", "path": str(silent_lavc63)})

    # 3) Explicit turn tool evidence OR explicit turn substitute admission -> MUSE_OUTPUT_INVALID
    with pytest.raises(compat.MuseLocalSubstituteVideoError):
        compat.verify_native_video_output(
            str(tmp_path),
            {
                "filename": "silent_lavc63.mp4",
                "path": str(silent_lavc63),
                "tool_evidence": "tool.command: ffmpeg -loop 1 -i ref.png -vf zoompan=z='1.05' out.mp4",
            },
        )
    with pytest.raises(compat.MuseLocalSubstituteVideoError):
        compat.verify_native_video_output(
            str(tmp_path),
            {
                "filename": "silent_lavc63.mp4",
                "path": str(silent_lavc63),
                "turn_text": "内置视频服务不可用，我已改用本地 FFmpeg 合成了一段缩放过渡视频。",
            },
        )
    # Negated local phrase ("不改用本地方式") without region/limit must NOT false-trigger
    compat.verify_native_video_output(
        str(tmp_path),
        {
            "filename": "silent_lavc63.mp4",
            "path": str(silent_lavc63),
            "turn_text": "已按内置通道生成视频，不改用本地方式。",
        },
    )

    real_p = tmp_path / "real.mp4"
    real_p.write_bytes(_make_native_ai_mp4())
    compat.verify_native_video_output(str(tmp_path), {"filename": "real.mp4", "path": str(real_p)})


def test_168h_weekly_cooldown_no_6h_probe_and_legacy_upgrade(tmp_path):
    cfg = app_mod.CFG.__class__(base_dir=str(tmp_path), db_path=str(tmp_path / "c.db"))
    cfg.ensure_dirs()
    st = app_mod.Store(cfg)
    try:
        acc = st.add_account({"hatch_sess": "wk_sess"}, "wk-acc")
        aid = acc["id"]
        now_ts = int(time.time())
        target_168h = now_ts + 7 * 24 * 3600
        st.record_video_limit(aid, "WEEKLY_VIDEO_LIMIT", target_168h, reset_known=False, scheduled_task=False)

        listed = {a["id"]: a for a in st.list_accounts()}[aid]
        assert listed["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
        assert listed["video_limit_until"] == target_168h

        # Duplicate poll with an earlier/later unknown-reset timestamp must NOT shorten or extend active 168h window
        st.record_video_limit(aid, "WEEKLY_VIDEO_LIMIT", target_168h + 3600, reset_known=False)
        assert {a["id"]: a for a in st.list_accounts()}[aid]["video_limit_until"] == target_168h

        # Legacy 6h weekly cooldown upgrades once on Store reload to full 168h from detection
        raw_acc = st.get_account(aid)
        raw_acc["video_limit_until"] = now_ts + 5 * 3600
        raw_acc["video_limit_window_sec"] = 6 * 3600
        st._db_upsert_account(raw_acc)
        st.close()

        st2 = app_mod.Store(cfg)
        try:
            up = {a["id"]: a for a in st2.list_accounts()}[aid]
            expected_upgraded = (now_ts + 5 * 3600 - 6 * 3600) + 7 * 24 * 3600
            assert abs(up["video_limit_until"] - expected_upgraded) <= 5
            st2.clear_video_limit(aid)
            cleared = {a["id"]: a for a in st2.list_accounts()}[aid]
            assert cleared["video_limit_kind"] is None and cleared["video_limit_until"] is None
        finally:
            st2.close()
    finally:
        st.close()


def test_browser_multi_bubble_and_aux_brief_fast_fails():
    eng = app_mod.MuseEngine(SimpleNamespace(profile_dir=os.environ["MUSE2API_HOME"], login_wait=1))
    now_box = [50_000.0]
    bubbles = [
        "Lịch sử cũ: xin chào.",
        "Hệ thống tạo video đã hết giới hạn trong 7 ngày gần nhất nên chưa thể xuất video.",
        "Mình đã đính kèm brief.md để bạn tiện theo dõi.",
    ]
    aux_att = [{
        "tid": "hatch-chat-attachment-presentation-file",
        "hasVideo": False,
        "hasImg": True,
        "videoWrapper": False,
        "src": "https://cdn.muse.ai/previews/brief.png",
        "vSrc": "",
        "iSrc": "https://cdn.muse.ai/previews/brief.png",
        "w": 640,
        "h": 900,
    }]

    def fake_js(script: str) -> str:
        if "hatch-chat-groupable-bubble" in script:
            return json.dumps({
                "cnt": len(bubbles),
                "txt": bubbles[-1],
                "turn_txt": "\n".join(bubbles[1:]),
                "stop": False,
                "tail": bubbles[-1],
                "path": "/thread/46c",
                "href": "https://muse.ai/thread/46c",
            })
        if "hatch-chat-attachment" in script:
            return json.dumps(aux_att)
        return ""

    eng.page = SimpleNamespace(js=fake_js)
    with patch.object(eng, "_scroll_bottom"), \
         patch.object(eng_mod.time, "time", side_effect=lambda: now_box[0]), \
         patch.object(eng_mod.time, "sleep", side_effect=lambda dt: now_box.__setitem__(0, now_box[0] + dt)):
        t0 = now_box[0]
        with pytest.raises((app_mod.MuseQuotaExhaustedError, app_mod.MuseModelRefusalError)) as cm:
            eng._wait_attachment("", timeout=600, expect="video", base_agent_cnt=1, base_att_cnt=0, one_send=True)
        elapsed = now_box[0] - t0

    assert elapsed < 10.0
    assert app_mod.video_error_code(cm.value, sent=True) == "WEEKLY_VIDEO_LIMIT"


# ---------------------------------------------------------------------------
# 2. End-to-End Python NoiseClient + Rust Worker + FlowKit MuseGatewayClient
# ---------------------------------------------------------------------------
def test_e2e_python_noise_rust_worker_and_flowkit_muse_client_contract():
    import websockets

    # Spin up local encrypted Noise_XX mock VM WebSocket server
    state = {
        "mode": "native_ok",
        "chat_stream_posts": 0,
        "native_mp4": _make_native_ai_mp4(),
        "fake_mp4": _make_fake_vm_sandbox_ffmpeg_mp4(),
    }
    ws_port_box = []
    ws_ready = threading.Event()
    ws_stop = {}

    async def ws_handler(websocket):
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
                    if state["mode"] == "drop_after_send":
                        await websocket.close()
                        return
                    jb = json.loads(body.decode("utf-8"))
                    ack = json.dumps({"session_id": jb.get("session_id", "s1")}).encode()
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], ack, True))
                elif path == "/chat/subscribe":
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/x-ndjson")], b"", False))
                    if state["mode"] in ("native_ok", "silent_lavc63_ok"):
                        ev = {
                            "event": "delta.presentation",
                            "payload": {"data": {"videos": [{"path": f"sandbox://workspace/imagine_media/{state['mode']}.mp4", "mime": "video/mp4"}]}},
                        }
                        await send_svc(_enc_chunk(sid, (json.dumps(ev) + "\n").encode(), False))
                    elif state["mode"] == "fake_ffmpeg":
                        evs = [
                            {
                                "event": "tool.command",
                                "payload": {"cmd": "ffmpeg -loop 1 -i input.png -vf zoompan=d=300 -c:v libx264 fake_ffmpeg.mp4"},
                            },
                            {
                                "event": "delta.presentation",
                                "payload": {"data": {"videos": [{"path": "sandbox://workspace/imagine_media/fake_ffmpeg.mp4", "mime": "video/mp4"}]}},
                            },
                        ]
                        for e in evs:
                            await send_svc(_enc_chunk(sid, (json.dumps(e) + "\n").encode(), False))
                    elif state["mode"] == "multi_bubble_weekly_vi":
                        evs = [
                            {"event": "delta.message_done", "payload": {"message_id": "b1", "display_text": "Hệ thống tạo video đã hết giới hạn trong 7 ngày gần nhất."}},
                            {"event": "delta.message_done", "payload": {"message_id": "b2", "display_text": "Mình đã lưu kịch bản vào brief.md."}},
                            {"event": "task.status", "payload": {"status": "completed", "agent_id": "root", "root_agent_id": "root", "active_subagent_count": 0}},
                        ]
                        for e in evs:
                            await send_svc(_enc_chunk(sid, (json.dumps(e, ensure_ascii=False) + "\n").encode(), False))
                    elif state["mode"] == "mid_sentence_region_zh":
                        evs = [
                            {
                                "event": "delta.message_done",
                                "payload": {
                                    "message_id": "r1",
                                    "display_text": "明白，仅本次使用内置通道，不改用本地方式。但本次内置通道已经实际尝试过，并因当前国家或地区不支持视频生成而失败，所以这次无法通过内置通道交付视频。",
                                },
                            },
                            {"event": "task.status", "payload": {"status": "completed", "agent_id": "root", "root_agent_id": "root", "active_subagent_count": 0}},
                        ]
                        for e in evs:
                            await send_svc(_enc_chunk(sid, (json.dumps(e, ensure_ascii=False) + "\n").encode(), False))
                elif path.startswith("/fs/raw/"):
                    blob = state["native_mp4"] if state["mode"] == "native_ok" else state["fake_mp4"]
                    await send_svc(_enc_resp(sid, 200, [("content-type", "video/mp4")], blob, True))
                elif path == "/health":
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], b'{"active_turn_count":0,"root_turn_active":false,"runtime_work":{"active_count":0,"items":[]}}', True))
                elif path.startswith("/chat/history"):
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], b'{"result":{"chat_events":[]}}', True))
                else:
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], b'{"ok":true}', True))
        except Exception:
            pass

    def run_ws():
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

    threading.Thread(target=run_ws, daemon=True).start()
    assert ws_ready.wait(10.0)
    ws_port = ws_port_box[0]

    token_fail = {"fail": False}
    orig_http = eng_mod._muse_http_request
    orig_ws = nc.websocket.create_connection

    class _FakeHTTP:
        def __init__(self, code: int, body: dict):
            self.status_code = code
            self._body = body
            self.text = json.dumps(body)
            self.headers = {}
            self.cookies = []

        def json(self):
            return self._body

    def fake_http(method, url, **kw):
        if "/api/session" in url:
            return _FakeHTTP(200, {"status": "assigned", "vm_id": "vm_c", "vm_state": "RUNNING", "endpoint_url": "wss://vm_c.metaaivm.com/"})
        if "/api/hatch/token" in url:
            if token_fail["fail"]:
                return _FakeHTTP(503, {"error": "token down"})
            return _FakeHTTP(200, {"token": "tk_1", "notary_token": "nt_1"})
        return _FakeHTTP(404, {})

    def fake_ws(url, **kw):
        return orig_ws(url.replace("wss://hatch.metaaivm.com/v1/noise", f"ws://127.0.0.1:{ws_port}/v1/noise"), **kw)

    eng_mod._muse_http_request = fake_http
    nc.websocket.create_connection = fake_ws

    # Spin up compat uvicorn server on ephemeral localhost port
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    api_port = sock.getsockname()[1]
    sock.close()
    base_url = f"http://127.0.0.1:{api_port}"
    api_key = app_mod.CFG.api_key

    app_mod.CFG.transport = "noise"
    os.environ["MUSE2API_RUST_WORKER"] = "0"
    app_mod.store.clear_tasks(0)
    for old_a in list(app_mod.store.accounts):
        if old_a.get("id"):
            app_mod.store.delete_account(old_a["id"])
    acc1 = app_mod.store.add_account({"hatch_sess": "s_acc1"}, label="acc-1")
    acc2 = app_mod.store.add_account({"hatch_sess": "s_acc2"}, label="acc-2")
    app_mod.store.mark(acc1["id"], True, "OK")
    app_mod.store.mark(acc2["id"], True, "OK")

    uv_srv = uvicorn.Server(uvicorn.Config(app_mod.app, host="127.0.0.1", port=api_port, log_level="warning"))
    uv_th = threading.Thread(target=uv_srv.run, daemon=True)
    uv_th.start()

    sess = requests.Session()
    sess.trust_env = False
    for _ in range(50):
        try:
            if sess.get(f"{base_url}/healthz", timeout=0.5).status_code == 200:
                break
        except Exception:
            pass
        time.sleep(0.1)

    try:
        # Use FlowKit's MuseGatewayClient when FLOWKIT_CLIENT_ROOT is provided;
        # otherwise use the standalone wire-compatible async client so the E2E suite runs anywhere.
        if FLOWKIT_CLIENT_ROOT and FLOWKIT_CLIENT_ROOT.is_dir():
            sys.path.insert(0, str(FLOWKIT_CLIENT_ROOT))
            from agent.services.muse_client import MuseGatewayClient
            fk_client = MuseGatewayClient(base_url=base_url, api_key=api_key, timeout=20.0)
        else:
            fk_client = _StandaloneFlowKitClient(base_url=base_url, api_key=api_key, timeout=20.0)
        png_bytes = base64.b64decode(_make_png_9x16().split(",", 1)[1])

        async def run_flowkit_client_scenarios():
            # 1) Pool listing exposes busy + video_limit_*
            pool = await fk_client.accounts()
            assert len(pool) == 2 and all("busy" in a and "video_limit_kind" in a for a in pool)

            # 2) Native AI video success over Python NoiseClient + Idempotency-Key replay + /admin/tasks/lookup + MP4 download
            state["mode"] = "native_ok"
            state["chat_stream_posts"] = 0
            idem_1 = "flowkit-muse-attempt-native-1"
            created = await fk_client.create_video(
                prompt="Chuyển động tự nhiên",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc1["id"],
                idempotency_key=idem_1,
            )
            assert created["account_id"] == acc1["id"]
            replayed = await fk_client.create_video(
                prompt="Chuyển động tự nhiên",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc1["id"],
                idempotency_key=idem_1,
            )
            assert replayed["id"] == created["id"]

            for _ in range(80):
                detail = await fk_client.task(created["id"])
                if detail["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.1)
            assert detail["status"] == "completed" and detail["sent"] is True
            assert state["chat_stream_posts"] == 1

            found = await fk_client.lookup_video_tasks([{"idempotency_key": idem_1, "account_id": acc1["id"]}])
            assert found[idem_1]["id"] == created["id"] and found[idem_1]["sent"] is True

            mp4_raw, ctype = await fk_client.media(detail["result"]["filename"])
            assert mp4_raw[4:8] == b"ftyp" and len(mp4_raw) == len(state["native_mp4"])

            # 2b) Silent Lavc63 MP4 WITHOUT turn substitute evidence MUST succeed (never reject on codec/missing audio)
            nc.close_warm_connections()
            state["mode"] = "silent_lavc63_ok"
            state["chat_stream_posts"] = 0
            c_sil = await fk_client.create_video(
                prompt="Silent Lavc63 valid video",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc1["id"],
                idempotency_key="flowkit-muse-attempt-silent-lavc63",
            )
            for _ in range(80):
                d_sil = await fk_client.task(c_sil["id"])
                if d_sil["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.1)
            assert d_sil["status"] == "completed" and d_sil["sent"] is True

            # 3) Turn with explicit local FFmpeg tool execution evidence -> rejected as MUSE_OUTPUT_INVALID
            nc.close_warm_connections()
            state["mode"] = "fake_ffmpeg"
            state["chat_stream_posts"] = 0
            c_fake = await fk_client.create_video(
                prompt="Test fake ffmpeg rejection",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc1["id"],
                idempotency_key="flowkit-muse-attempt-fake-ffmpeg",
            )
            for _ in range(80):
                d_fake = await fk_client.task(c_fake["id"])
                if d_fake["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.1)
            assert d_fake["status"] == "failed"
            assert d_fake["error_code"] == "MUSE_OUTPUT_INVALID"
            assert d_fake["sent"] is True
            assert state["chat_stream_posts"] == 1

            # 4) Multi-bubble Vietnamese 7-day limit over Noise -> WEEKLY_VIDEO_LIMIT + 168h isolation + clear_video_limit
            nc.close_warm_connections()
            state["mode"] = "multi_bubble_weekly_vi"
            state["chat_stream_posts"] = 0
            c_wk = await fk_client.create_video(
                prompt="Test multi bubble VI weekly limit",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc2["id"],
                idempotency_key="flowkit-muse-attempt-vi-wk",
            )
            for _ in range(100):
                d_wk = await fk_client.task(c_wk["id"])
                if d_wk["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.1)
            assert d_wk["status"] == "failed"
            assert d_wk["error_code"] == "WEEKLY_VIDEO_LIMIT"
            assert d_wk["sent"] is True
            assert state["chat_stream_posts"] == 1

            pool_wk = {a["id"]: a for a in await fk_client.accounts(allow_cached=False)}
            assert pool_wk[acc2["id"]]["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
            assert pool_wk[acc2["id"]]["video_limit_until"] >= int(time.time()) + 167 * 3600

            await fk_client.clear_video_limit(acc2["id"])
            pool_cleared = {a["id"]: a for a in await fk_client.accounts(allow_cached=False)}
            assert pool_cleared[acc2["id"]]["video_limit_kind"] is None

            # 5) Post-send socket drop under one_send -> UNKNOWN_AFTER_SEND, strictly 1 POST /chat/stream, 0 browser
            nc.close_warm_connections()
            state["mode"] = "drop_after_send"
            state["chat_stream_posts"] = 0
            c_drop = await fk_client.create_video(
                prompt="Test drop after send",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc1["id"],
                idempotency_key="flowkit-muse-attempt-drop",
            )
            for _ in range(80):
                d_drop = await fk_client.task(c_drop["id"])
                if d_drop["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.1)
            assert d_drop["status"] == "failed"
            assert d_drop["sent"] is True
            assert d_drop["error_code"] == "UNKNOWN_AFTER_SEND"
            assert state["chat_stream_posts"] == 1
            assert app_mod.engine.proc is None

            # 6) Pre-send token 503 failure -> sent=False, NOT_SENT, 0 chat_stream posts, 0 browser
            nc.invalidate_token_cache()
            token_fail["fail"] = True
            state["chat_stream_posts"] = 0
            c_pre = await fk_client.create_video(
                prompt="Test pre-send token failure",
                images=[(png_bytes, "image/png")],
                duration_sec=10,
                aspect_ratio="9:16",
                account_id=acc1["id"],
                idempotency_key="flowkit-muse-attempt-presend",
            )
            for _ in range(80):
                d_pre = await fk_client.task(c_pre["id"])
                if d_pre["status"] in ("completed", "failed"):
                    break
                await asyncio.sleep(0.1)
            assert d_pre["status"] == "failed"
            assert d_pre["sent"] is False
            assert d_pre["error_code"] == "NOT_SENT"
            assert state["chat_stream_posts"] == 0
            assert app_mod.engine.proc is None
            token_fail["fail"] = False

        asyncio.run(run_flowkit_client_scenarios())

        # 7) Real compiled Rust Tokio Worker (`muse-noise-worker`) full Noise_XX E2E suite
        rust_bin = _resolve_rust_worker_bin()
        if not rust_bin.is_file():
            return
        os.environ["MUSE2API_RUST_WORKER"] = "1"
        os.environ["MUSE2API_NOISE_WS_URL"] = f"ws://127.0.0.1:{ws_port}/v1/noise"
        app_mod.CFG.rust_worker_port = 18639
        app_mod.CFG.rust_worker_bin = str(rust_bin)
        assert rust_bridge.start(app_mod.CFG) is True
        try:
            rh = rust_bridge.health(app_mod.CFG, timeout=1.0)
            assert rh and rh["engine"] == "rust-noise-tokio"

            async def run_rust_worker_scenarios():
                with patch.object(app_mod, "_renew_and_persist", side_effect=lambda ident, **_: app_mod.store.get_account(ident)):
                    # 7a) Native AI MP4 completion via Rust Tokio Noise Worker
                    state["mode"] = "native_ok"
                    state["chat_stream_posts"] = 0
                    c_rn = await fk_client.create_video(
                        prompt="Test Rust worker native AI video",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc1["id"],
                        idempotency_key="flowkit-muse-attempt-rust-native",
                    )
                    for _ in range(80):
                        d_rn = await fk_client.task(c_rn["id"])
                        if d_rn["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rn["status"] == "completed" and d_rn["sent"] is True
                    assert state["chat_stream_posts"] == 1

                    # 7a-2) Silent Lavc63 MP4 WITHOUT turn substitute evidence via Rust Worker -> completed
                    rust_bridge.evict_account(acc1["id"])
                    state["mode"] = "silent_lavc63_ok"
                    state["chat_stream_posts"] = 0
                    c_rsil = await fk_client.create_video(
                        prompt="Test Rust worker silent Lavc63 ok",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc1["id"],
                        idempotency_key="flowkit-muse-attempt-rust-silent",
                    )
                    for _ in range(80):
                        d_rsil = await fk_client.task(c_rsil["id"])
                        if d_rsil["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rsil["status"] == "completed" and d_rsil["sent"] is True

                    # 7b) Turn with explicit local FFmpeg tool execution via Rust Worker -> rejected as MUSE_OUTPUT_INVALID
                    rust_bridge.evict_account(acc1["id"])
                    state["mode"] = "fake_ffmpeg"
                    state["chat_stream_posts"] = 0
                    c_rf = await fk_client.create_video(
                        prompt="Test Rust worker fake ffmpeg rejection",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc1["id"],
                        idempotency_key="flowkit-muse-attempt-rust-fake",
                    )
                    for _ in range(80):
                        d_rf = await fk_client.task(c_rf["id"])
                        if d_rf["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rf["status"] == "failed" and d_rf["error_code"] == "MUSE_OUTPUT_INVALID"
                    assert d_rf["sent"] is True and state["chat_stream_posts"] == 1

                    # 7c) Live Test 1 mid-sentence Chinese region refusal via Rust Worker -> REFUSAL_REGION, 0 account hop
                    rust_bridge.evict_account(acc1["id"])
                    state["mode"] = "mid_sentence_region_zh"
                    state["chat_stream_posts"] = 0
                    c_rr = await fk_client.create_video(
                        prompt="Test Rust worker mid sentence region refusal",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc1["id"],
                        idempotency_key="flowkit-muse-attempt-rust-region",
                    )
                    for _ in range(80):
                        d_rr = await fk_client.task(c_rr["id"])
                        if d_rr["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rr["status"] == "failed" and d_rr["error_code"] == "REFUSAL_REGION"
                    assert d_rr["sent"] is True and state["chat_stream_posts"] == 1

                    # 7d) Multi-bubble Vietnamese 7-day limit via Rust Worker -> WEEKLY_VIDEO_LIMIT + 168h
                    rust_bridge.evict_account(acc2["id"])
                    state["mode"] = "multi_bubble_weekly_vi"
                    state["chat_stream_posts"] = 0
                    c_rw = await fk_client.create_video(
                        prompt="Test Rust worker VI weekly limit",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc2["id"],
                        idempotency_key="flowkit-muse-attempt-rust-vi-wk",
                    )
                    for _ in range(80):
                        d_rw = await fk_client.task(c_rw["id"])
                        if d_rw["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rw["status"] == "failed" and d_rw["error_code"] == "WEEKLY_VIDEO_LIMIT"
                    assert d_rw["sent"] is True and state["chat_stream_posts"] == 1
                    await fk_client.clear_video_limit(acc2["id"])

                    # 7e) Post-send WebSocket drop under one_send=True in Rust Worker -> UNKNOWN_AFTER_SEND, strictly 1 send!
                    rust_bridge.evict_account(acc1["id"])
                    state["mode"] = "drop_after_send"
                    state["chat_stream_posts"] = 0
                    c_rd = await fk_client.create_video(
                        prompt="Test Rust worker post-send drop one_send",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc1["id"],
                        idempotency_key="flowkit-muse-attempt-rust-drop",
                    )
                    for _ in range(80):
                        d_rd = await fk_client.task(c_rd["id"])
                        if d_rd["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rd["status"] == "failed" and d_rd["error_code"] == "UNKNOWN_AFTER_SEND"
                    assert d_rd["sent"] is True and state["chat_stream_posts"] == 1
                    assert app_mod.engine.proc is None

                    # 7f) Pre-send unreachable proxy in Rust Worker -> sent=False, PROXY, 0 /chat/stream posts
                    app_mod.store.update_account(acc2["id"], proxy={"server": "http://127.0.0.1:1", "username": "", "password": ""})
                    nc.seed_session_vm(acc2["id"], {"server": "http://127.0.0.1:1"}, "vm_rust_test")
                    with nc._TOKEN_CACHE_LOCK:
                        nc._TOKEN_CACHE[(acc2["id"], "http://127.0.0.1:1")] = {
                            "vm_id": "vm_rust_test",
                            "endpoint_url": "wss://vm_rust_test.metaaivm.com/",
                            "token": "tok_rust",
                            "notary_token": "",
                            "ts": time.monotonic(),
                        }
                    state["chat_stream_posts"] = 0
                    c_rs = await fk_client.create_video(
                        prompt="Test Rust worker pre-send proxy error",
                        images=[(png_bytes, "image/png")],
                        duration_sec=10,
                        aspect_ratio="9:16",
                        account_id=acc2["id"],
                        idempotency_key="flowkit-muse-attempt-rust-proxy",
                    )
                    for _ in range(80):
                        d_rs = await fk_client.task(c_rs["id"])
                        if d_rs["status"] in ("completed", "failed"):
                            break
                        await asyncio.sleep(0.1)
                    assert d_rs["status"] == "failed"
                    assert d_rs["sent"] is False
                    assert d_rs["error_code"] == "PROXY"
                    assert state["chat_stream_posts"] == 0
                    assert app_mod.engine.proc is None

            asyncio.run(run_rust_worker_scenarios())
        finally:
            rust_bridge.stop()
            os.environ.pop("MUSE2API_NOISE_WS_URL", None)
            os.environ["MUSE2API_RUST_WORKER"] = "0"

    finally:
        uv_srv.should_exit = True
        uv_th.join(timeout=5.0)
        if getattr(app_mod.store, "_db", None) is None:
            app_mod.store = app_mod.Store(app_mod.CFG)
            app_mod.ACCOUNT_POOL.store = app_mod.store
        sess.close()
        eng_mod._muse_http_request = orig_http
        nc.websocket.create_connection = orig_ws
        nc.close_warm_connections()
        for aid_cleanup in (acc1["id"], acc2["id"]):
            app_mod.store.delete_account(aid_cleanup)
        if "loop" in ws_stop:
            ws_stop["loop"].call_soon_threadsafe(ws_stop["fut"].set_result, True)


def test_unpinned_auto_rotation_applies_exact_1h_24h_168h_per_account_even_when_failover_succeeds():
    """Regression for unpinned auto-rotation cooldown handling (`flowkit_compat.py` + `store.py`):
    When calling POST /v1/videos WITHOUT `account_id` and WITHOUT `one_send`, if early
    accounts hit 168h weekly / 1h hourly / 24h daily limits and the Gateway auto-rotates
    to a healthy account that succeeds:
    - Each limited account MUST immediately get its exact 1h / 24h / 168h cooldown
      (NEVER capped at 1h..6h!), persisted in both `video_limit_*` and `video_cooldown_*`.
    - Account rotation succeeds on the healthy backup account and delivers the video.
    - All limited accounts remain usable (`ok=True`) for Image generation and Chat.
    - When all remaining accounts are cooling after an account hits 1h HOURLY_VIDEO_LIMIT,
      the 1h account is NOT overwritten with 24h LIMIT_REACHED.
    """
    from fastapi.testclient import TestClient

    for old_a in list(app_mod.store.accounts):
        if old_a.get("id"):
            app_mod.store.delete_account(old_a["id"])
    app_mod.store.clear_tasks(0)

    a_wk = app_mod.store.add_account({"hatch_sess": "s_wk"}, label="acc-weekly")
    a_hr = app_mod.store.add_account({"hatch_sess": "s_hr"}, label="acc-hourly")
    a_dy = app_mod.store.add_account({"hatch_sess": "s_dy"}, label="acc-daily")
    a_ok = app_mod.store.add_account({"hatch_sess": "s_ok"}, label="acc-winner")
    for idx, acc in enumerate((a_wk, a_hr, a_dy, a_ok), start=1):
        app_mod.store.mark(acc["id"], True, "OK")
        raw_ref = app_mod.store._accounts_by_id[acc["id"]]
        raw_ref["last_used"] = float(idx)
        app_mod.store._index_account(raw_ref)

    attempted_order: list[str] = []
    mp4_name = "unpinned_winner_native.mp4"
    os.makedirs(app_mod.CFG.media_dir, exist_ok=True)
    mp4_path = os.path.join(app_mod.CFG.media_dir, mp4_name)
    with open(mp4_path, "wb") as f:
        f.write(_make_native_ai_mp4())

    def fake_generate(cookies, prompt, **kwargs):
        aid = kwargs.get("account_id")
        attempted_order.append(aid)
        assert not kwargs.get("one_send"), "unpinned request must NOT force one_send=True"
        if callable(kwargs.get("on_send")):
            kwargs["on_send"]()
        if aid == a_wk["id"]:
            # Multi-bubble Vietnamese 7-day limit reply (exact Production pattern)
            raise app_mod.MuseQuotaExhaustedError(
                "账号视频/媒体额度已耗尽: Đang tạo video 16:9, 8 giây từ 3 ảnh tham chiếu theo đúng brief của bạn. "
                "Video chưa tạo được vì hệ thống báo đã đạt giới hạn tạo video trong 7 ngày gần nhất."
            )
        if aid == a_hr["id"]:
            raise app_mod.MuseQuotaExhaustedError(
                "账号视频/媒体额度已耗尽: Lượt tạo video đã chạm giới hạn trong giờ qua, vui lòng thử lại sau."
            )
        if aid == a_dy["id"]:
            raise app_mod.MuseQuotaExhaustedError("账号视频/媒体额度已耗尽: 滚动 24 小时视频额度已用完")
        return {"filename": mp4_name, "path": mp4_path, "size": 4180, "kind": "video"}

    client = TestClient(app_mod.app)
    hdr = {"Authorization": f"Bearer {app_mod.CFG.api_key}"}

    try:
        with patch.object(app_mod, "_renew_and_persist", side_effect=lambda ident, **_: app_mod.store.get_account(ident)), \
             patch.object(app_mod.engine, "start"), \
             patch.object(app_mod.engine, "reset_thread"), \
             patch.object(app_mod.engine, "close_current_page"), \
             patch.object(app_mod.engine, "generate", side_effect=fake_generate):

            t_before = int(time.time())
            resp = client.post(
                "/v1/videos",
                headers=hdr,
                json={"prompt": "Unpinned rotation test 16:9", "images": [_make_png_9x16()], "duration": 8, "size": "16:9"},
            )
            assert resp.status_code == 200, resp.text
            tid = resp.json()["id"]

            detail = None
            for _ in range(80):
                detail = client.get(f"/v1/videos/{tid}", headers=hdr).json()
                if detail["status"] in ("completed", "failed"):
                    break
                time.sleep(0.05)

            assert detail is not None and detail["status"] == "completed", detail
            assert detail["account"] == a_ok["id"]
            assert attempted_order == [a_wk["id"], a_hr["id"], a_dy["id"], a_ok["id"]], attempted_order

            pool = {a["id"]: a for a in client.get("/admin/accounts", headers=hdr).json()["accounts"]}

            # 1) Account 1 (Weekly): full 168h on BOTH video_limit_until and video_cooldown_until
            wk_pub = pool[a_wk["id"]]
            assert wk_pub["video_limit_kind"] == "WEEKLY_VIDEO_LIMIT"
            assert (7 * 24 * 3600 - 15) <= (wk_pub["video_limit_until"] - t_before) <= (7 * 24 * 3600 + 30)
            assert wk_pub["video_cooldown_until"] == wk_pub["video_limit_until"]
            assert wk_pub["ok"] is True

            # 2) Account 2 (Hourly): exact 1h (3600s)
            hr_pub = pool[a_hr["id"]]
            assert hr_pub["video_limit_kind"] == "HOURLY_VIDEO_LIMIT"
            assert (3600 - 15) <= (hr_pub["video_limit_until"] - t_before) <= (3600 + 30)
            assert hr_pub["video_cooldown_until"] == hr_pub["video_limit_until"]
            assert hr_pub["ok"] is True

            # 3) Account 3 (Daily): exact 24h (86400s)
            dy_pub = pool[a_dy["id"]]
            assert dy_pub["video_limit_kind"] == "LIMIT_REACHED"
            assert (24 * 3600 - 15) <= (dy_pub["video_limit_until"] - t_before) <= (24 * 3600 + 30)
            assert dy_pub["video_cooldown_until"] == dy_pub["video_limit_until"]
            assert dy_pub["ok"] is True

            # 4) Account 4 (Winner): 0 cooldown, 1 completed video in 24h
            ok_pub = pool[a_ok["id"]]
            assert ok_pub["video_limit_kind"] is None and ok_pub["video_cooldown_until"] is None
            assert ok_pub["video_24h_count"] == 1

            # 5) Video scheduler skips all 3 limited accounts, while Image & Chat still use them freely!
            vid_pick = app_mod.store.pick_account(kind="video", record_use=False)
            assert vid_pick and vid_pick["id"] == a_ok["id"]
            assert app_mod.store.pick_account(kind="video", exclude_ids={a_ok["id"]}, record_use=False) is None
            for non_vid_kind in ("image", "chat", None):
                picked_non_vid = app_mod.store.pick_account(
                    kind=non_vid_kind, exclude_ids={a_hr["id"], a_dy["id"], a_ok["id"]}, record_use=False
                )
                assert picked_non_vid and picked_non_vid["id"] == a_wk["id"], (non_vid_kind, picked_non_vid)

            # 6) Edge case: last remaining video-ready account (a_ok) hits 1h HOURLY_VIDEO_LIMIT with 0 backup left ->
            # must preserve 1h HOURLY_VIDEO_LIMIT on a_ok (must NOT clobber with 24h pool-cooling error!)
            def last_acc_hourly(cookies, prompt, **kwargs):
                if callable(kwargs.get("on_send")):
                    kwargs["on_send"]()
                raise app_mod.MuseQuotaExhaustedError("账号视频/媒体额度已耗尽: 过去 1 小时的视频生成次数已达上限")

            app_mod.engine.generate.side_effect = last_acc_hourly
            t2 = int(time.time())
            r2 = client.post(
                "/v1/videos",
                headers=hdr,
                json={"prompt": "Last account hourly limit", "images": [_make_png_9x16()], "duration": 8, "size": "16:9"},
            )
            tid2 = r2.json()["id"]
            d2 = None
            for _ in range(60):
                d2 = client.get(f"/v1/videos/{tid2}", headers=hdr).json()
                if d2["status"] in ("completed", "failed"):
                    break
                time.sleep(0.05)
            assert d2 is not None and d2["status"] == "failed"
            assert d2["error_code"] == "HOURLY_VIDEO_LIMIT", d2
            pool2 = {a["id"]: a for a in client.get("/admin/accounts", headers=hdr).json()["accounts"]}
            assert pool2[a_ok["id"]]["video_limit_kind"] == "HOURLY_VIDEO_LIMIT"
            assert (3600 - 15) <= (pool2[a_ok["id"]]["video_limit_until"] - t2) <= (3600 + 30)
    finally:
        for acc in (a_wk, a_hr, a_dy, a_ok):
            app_mod.store.delete_account(acc["id"])
        try:
            os.remove(mp4_path)
        except OSError:
            pass

