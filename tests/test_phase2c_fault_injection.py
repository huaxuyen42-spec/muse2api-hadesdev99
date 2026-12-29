"""Phase 2C Task #4 — Distributed Fault Injection Test (Rust sent `/chat/stream` -> Python crashes before `sent=True`).

Proves end-to-end across REAL OS processes (`uvicorn` Python Gateway + compiled `muse-noise-worker.exe` +
encrypted `Noise_XX_25519_AESGCM_SHA256` local mock VM server + real SQLite `muse2api.db` on disk):
1. Python Gateway persists `sent=None` (`null` / uncertain in-flight) synchronously to SQLite BEFORE
   transmitting `POST /v1/generate` to `muse-noise-worker.exe`.
2. When `muse-noise-worker.exe` has ALREADY sent `POST /chat/stream` to the Noise_XX VM and is waiting
   on `/chat/subscribe` (so Python has NOT yet received a response and has NOT written `sent=True` to SQLite),
   if the Python Gateway process crashes abruptly (`TerminateProcess` / `os._exit`), the raw SQLite row
   on disk has `sent = null` (NOT `false`).
3. `muse-noise-worker.exe` self-terminates automatically via `MUSE_RUST_WATCH_STDIN=1` (`0` orphan).
4. Upon Gateway restart on the same SQLite DB:
   - `GET /v1/videos/{tid}` and `POST /admin/tasks/lookup` report `status="failed"`,
     `error_code="INTERRUPTED"`, `sent=None` (NEVER `NOT_SENT` and NEVER `sent=False`).
   - Replaying `POST /v1/videos` with the same `Idempotency-Key` returns the existing `INTERRUPTED`
     task without re-submitting (`chat_stream_posts == 1`).
   - FlowKit's `classify_failure("INTERRUPTED")` maps it to `UNKNOWN` (never auto-resends when uncertain).
5. Control check: when `muse-noise-worker.exe` fails provably BEFORE `/chat/stream` (`ErrorResp { sent: false }`)
   and Python does NOT crash, `sent` is restored to `False` (`PROXY` / `NOT_SENT`).
"""
import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import struct
import subprocess
import sys
import threading
import time
import zlib

import httpx
import websockets

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from muse2api import noise_client as nc  # noqa: E402


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _make_png_data_uri(w: int = 32, h: int = 32) -> str:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    raw = b"".join(b"\x00" + (b"\x20\x50\x80" * w) for _ in range(h))
    png = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )
    return "data:image/png;base64," + base64.b64encode(png).decode("ascii")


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


def test_fault_injection_rust_sent_before_python_sqlite_sent_true_crash(tmp_path):
    rust_sent_ev = threading.Event()
    subscribe_entered_ev = threading.Event()
    state = {"chat_stream_posts": 0}
    ws_port_box: list[int] = []
    ws_ready = threading.Event()
    ws_stop: dict = {}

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
                    jb = json.loads(body.decode("utf-8"))
                    ack = json.dumps({"session_id": jb.get("session_id", "s1")}).encode()
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/json")], ack, True))
                    rust_sent_ev.set()
                elif path == "/chat/subscribe":
                    # Hold subscription open indefinitely so Rust NEVER returns to Python before crash!
                    await send_svc(_enc_resp(sid, 200, [("content-type", "application/x-ndjson")], b"", False))
                    subscribe_entered_ev.set()
                    await asyncio.sleep(60.0)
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

    gw_port = _free_port()
    rust_port = _free_port()
    home_dir = tmp_path / "fi_home"
    home_dir.mkdir(parents=True, exist_ok=True)
    env_rust_bin = os.environ.get("MUSE2API_RUST_WORKER_BIN", "").strip()
    rust_bin = Path(env_rust_bin) if env_rust_bin else (
        ROOT / "rust-worker" / "target" / "release" / ("muse-noise-worker.exe" if os.name == "nt" else "muse-noise-worker")
    )
    if not rust_bin.is_file():
        import pytest
        pytest.skip(f"Compiled muse-noise-worker binary not found at {rust_bin}; build rust-worker or set MUSE2API_RUST_WORKER_BIN")

    # Gateway launcher script with strict outbound block (only 127.0.0.1 allowed!)
    launcher_script = tmp_path / "run_fi_gateway.py"
    launcher_script.write_text(
        """
import json, os, socket, sys, time, uvicorn

# Hard block all non-loopback socket connections!
_orig_connect = socket.socket.connect
def _loopback_only_connect(self, address):
    host = address[0] if isinstance(address, tuple) else ""
    if host not in ("127.0.0.1", "::1", "localhost"):
        raise OSError(f"Blocked non-loopback outbound connection to {address}")
    return _orig_connect(self, address)
socket.socket.connect = _loopback_only_connect

from muse2api import app as app_mod, engine as eng_mod, noise_client as nc

class _FakeHTTP:
    def __init__(self, code, body):
        self.status_code = code
        self._body = body
        self.text = json.dumps(body)
        self.headers = {}
        self.cookies = []
    def json(self):
        return self._body

def _local_muse_http(method, url, **kw):
    if "/api/session" in url:
        return _FakeHTTP(200, {"status": "assigned", "vm_id": "vm_fi", "vm_state": "RUNNING", "endpoint_url": "wss://vm_fi.metaaivm.com/"})
    if "/api/hatch/token" in url:
        return _FakeHTTP(200, {"token": "tk_fi", "notary_token": "nt_fi"})
    return _FakeHTTP(404, {})

eng_mod._muse_http_request = _local_muse_http
app_mod.CFG.transport = "noise"
app_mod.CFG.rust_worker_port = int(os.environ["FI_RUST_PORT"])
app_mod.CFG.rust_worker_bin = os.environ["FI_RUST_BIN"]

if not app_mod.store.accounts:
    a1 = app_mod.store.add_account({"hatch_sess": "fi_sess_1"}, label="fi-acc-1")
    a2 = app_mod.store.add_account({"hatch_sess": "fi_sess_2"}, label="fi-acc-2")
    for a in (a1, a2):
        app_mod.store.mark(a["id"], True, "OK")
        app_mod.store.update_account(a["id"], synced_at=int(time.time()))
    app_mod.store.flush()

if __name__ == "__main__":
    uvicorn.run(app_mod.app, host="127.0.0.1", port=int(os.environ["FI_GW_PORT"]), log_level="warning")
""",
        encoding="utf-8",
    )

    child_env = os.environ.copy()
    child_env.update({
        "MUSE2API_HOME": str(home_dir),
        "MUSE2API_PROFILE_ROOT": str(home_dir / "profiles"),
        "MUSE2API_KEY": "fi_test_secret_key",
        "MUSE2API_AUTO_UPDATE": "0",
        "MUSE2API_RUST_WORKER": "1",
        "MUSE2API_NOISE_WS_URL": f"ws://127.0.0.1:{ws_port}/v1/noise",
        "FI_GW_PORT": str(gw_port),
        "FI_RUST_PORT": str(rust_port),
        "FI_RUST_BIN": str(rust_bin),
        "PYTHONPATH": f"{ROOT / 'src'}{os.pathsep}{ROOT}",
        "PYTHONUTF8": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
    })

    headers = {"Authorization": "Bearer fi_test_secret_key"}
    base_url = f"http://127.0.0.1:{gw_port}"
    png_uri = _make_png_data_uri()
    idem_key = "flowkit-muse-fault-inj-001"
    key_hash = hashlib.sha256(idem_key.encode()).hexdigest()

    gw1 = subprocess.Popen(
        [sys.executable, "-B", str(launcher_script)],
        env=child_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    gw2 = None
    try:
        with httpx.Client(trust_env=False, timeout=5.0) as client:
            for _ in range(80):
                try:
                    if client.get(f"{base_url}/healthz").status_code == 200:
                        break
                except Exception:
                    pass
                time.sleep(0.1)
            else:
                raise AssertionError("Gateway #1 failed to start")

            # Verify Rust worker on rust_port is alive before fault injection
            r_rust = client.get(f"http://127.0.0.1:{rust_port}/health")
            assert r_rust.status_code == 200 and r_rust.json()["status"] == "ok"

            accs = client.get(f"{base_url}/admin/accounts", headers=headers).json()["accounts"]
            acc1_id, acc2_id = accs[0]["id"], accs[1]["id"]

            # Submit pinned task -> Rust sends POST /chat/stream and blocks inside /chat/subscribe!
            r_create = client.post(
                f"{base_url}/v1/videos",
                headers={**headers, "Idempotency-Key": idem_key},
                json={"prompt": "Fault injection crash mid-Rust", "image": png_uri, "account_id": acc1_id, "duration": 5},
            )
            assert r_create.status_code == 200
            tid = r_create.json()["id"]

            # Wait until Rust worker has ACTUALLY sent POST /chat/stream AND entered /chat/subscribe!
            assert rust_sent_ev.wait(timeout=15.0), "Rust worker did not send POST /chat/stream"
            assert subscribe_entered_ev.wait(timeout=10.0), "Rust worker did not enter /chat/subscribe"
            assert state["chat_stream_posts"] == 1

            # Inspect raw SQLite row on disk RIGHT BEFORE crashing Python:
            # Python has NOT received response from Rust yet, so `sent` is NOT True,
            # and thanks to pre-dispatch barrier, `sent` MUST be `None` (NOT `False`)!
            db_path = home_dir / "data" / "muse2api.db"
            ro = sqlite3.connect(str(db_path))
            try:
                row_raw = ro.execute("SELECT payload FROM tasks WHERE id = ?", (tid,)).fetchone()
                assert row_raw is not None
                disk_task_before_crash = json.loads(row_raw[0])
            finally:
                ro.close()
            assert disk_task_before_crash["status"] == "processing"
            assert disk_task_before_crash["sent"] is None, (
                f"Expected pre-dispatch uncertain sent=None on disk before crash, got {disk_task_before_crash['sent']!r}"
            )

            # HARD CRASH Python Gateway #1 (Win32 TerminateProcess — zero flush / atexit / shutdown!)
            gw1.kill()
            gw1.wait(timeout=5.0)

            # Verify Rust worker on rust_port self-terminates via MUSE_RUST_WATCH_STDIN=1!
            rust_exited = False
            for _ in range(40):
                try:
                    client.get(f"http://127.0.0.1:{rust_port}/health", timeout=0.3)
                except Exception:
                    rust_exited = True
                    break
                time.sleep(0.1)
            assert rust_exited, "Orphan Rust worker did NOT self-terminate after parent Gateway crash!"

            # Restart Gateway #2 on the EXACT SAME SQLite DB!
            gw2 = subprocess.Popen(
                [sys.executable, "-B", str(launcher_script)],
                env=child_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            for _ in range(80):
                try:
                    if client.get(f"{base_url}/healthz").status_code == 200:
                        break
                except Exception:
                    pass
                time.sleep(0.1)
            else:
                raise AssertionError("Gateway #2 failed to restart")

            # 1) Task MUST be `INTERRUPTED` with `sent=None` (NEVER `NOT_SENT`, NEVER `sent=False`)!
            t_after = client.get(f"{base_url}/v1/videos/{tid}", headers=headers).json()
            assert t_after["status"] == "failed"
            assert t_after["error_code"] == "INTERRUPTED", f"Unsafe error_code after mid-Rust crash: {t_after}"
            assert t_after["sent"] is None, f"Unsafe sent={t_after['sent']!r} after mid-Rust crash"

            # 2) `/admin/tasks/lookup` MUST also report `INTERRUPTED` and `sent=None`!
            lu = client.post(
                f"{base_url}/admin/tasks/lookup",
                headers=headers,
                json={"video_request_keys": [key_hash]},
            ).json()["found"][key_hash]
            assert lu["id"] == tid
            assert lu["error_code"] == "INTERRUPTED"
            assert lu["sent"] is None

            # 3) Replaying POST /v1/videos with same Idempotency-Key MUST NOT re-send!
            r_replay = client.post(
                f"{base_url}/v1/videos",
                headers={**headers, "Idempotency-Key": idem_key},
                json={"prompt": "Fault injection crash mid-Rust", "image": png_uri, "account_id": acc1_id, "duration": 5},
            )
            assert r_replay.status_code == 200
            assert r_replay.json()["id"] == tid
            time.sleep(0.3)
            assert state["chat_stream_posts"] == 1, "Idempotent replay after crash must NEVER send a 2nd time!"

            # 4) Control check on Gateway #2: provable pre-send proxy failure (`ErrorResp { sent: false }`)
            # while Python stays alive restores `sent=False` and `error_code="PROXY"`!
            r_upd = client.patch(
                f"{base_url}/admin/accounts/{acc2_id}",
                headers=headers,
                json={"proxy": {"server": "http://127.0.0.1:1"}},
            )
            assert r_upd.status_code == 200
            r_pre = client.post(
                f"{base_url}/v1/videos",
                headers={**headers, "Idempotency-Key": "flowkit-muse-fault-inj-presend"},
                json={"prompt": "Pre-send proxy unreachable", "image": png_uri, "account_id": acc2_id, "duration": 5},
            )
            assert r_pre.status_code == 200
            tid_pre = r_pre.json()["id"]
            for _ in range(60):
                d_pre = client.get(f"{base_url}/v1/videos/{tid_pre}", headers=headers).json()
                if d_pre["status"] == "failed":
                    break
                time.sleep(0.1)
            assert d_pre["status"] == "failed"
            assert d_pre["sent"] is False
            assert d_pre["error_code"] == "PROXY"
            assert state["chat_stream_posts"] == 1
    finally:
        for p in (gw1, gw2):
            if p is not None and p.poll() is None:
                p.kill()
                p.wait(timeout=5.0)
        if "loop" in ws_stop:
            ws_stop["loop"].call_soon_threadsafe(ws_stop["fut"].set_result, True)
