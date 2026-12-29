"""Regression tests for Option A (`MUSE_NOISE_VM_STARTUP_WAIT` <= 10s shared cap,
post-send reconnect `UNKNOWN_AFTER_SEND` classification, and Chinese Scheduled Task / 7-day limit regexes)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

HOME = tempfile.TemporaryDirectory(prefix="m2a-opt-a-test-", ignore_cleanup_errors=True)
os.environ.update(
    MUSE2API_HOME=HOME.name,
    MUSE2API_PROFILE_ROOT=HOME.name,
    MUSE2API_KEY="opt-a-test-key",
    MUSE2API_AUTO_UPDATE="0",
)

from muse2api import engine as eng_mod  # noqa: E402
from muse2api.engine import MuseAuthError, MuseEngine, MuseGenerationError, MuseServiceBusyError  # noqa: E402
from muse2api import flowkit_compat as fc  # noqa: E402
from muse2api import noise_client as nc  # noqa: E402
import websocket  # noqa: E402


class _FakeAppMod:
    MuseAuthError = MuseAuthError
    MuseProxyError = eng_mod.MuseProxyError
    MuseServiceBusyError = MuseServiceBusyError
    MuseQuotaExhaustedError = eng_mod.MuseQuotaExhaustedError
    MuseModelRefusalError = eng_mod.MuseModelRefusalError
    engine = MuseEngine


class TestNoiseStartupWaitAndZhRegex(unittest.TestCase):
    def _make_client(self) -> nc.NoiseClient:
        eng = MagicMock()
        client = nc.NoiseClient(eng, cookies=[{"name": "hatch_sess", "value": "tok"}], account_id="acc_test_01")
        return client

    def test_shared_startup_wait_budget_Recovers_cold_vm_502_and_caps_at_10s(self):
        client = self._make_client()
        slept: list[float] = []
        ws_calls = [0]

        def fake_open_ws(_creds):
            ws_calls[0] += 1
            if ws_calls[0] <= 2:
                raise nc.NoiseFallbackError("ws handshake failed: Handshake status 502 Bad Gateway")
            client.ws = MagicMock()

        with patch.object(client, "_fetch_credentials", return_value={"vm_id": "vm_1", "token": "t"}), \
             patch.object(client, "_open_ws", side_effect=fake_open_ws), \
             patch("muse2api.noise_client._checkout_warm_conn", return_value=None), \
             patch("muse2api.noise_client.time.sleep", side_effect=slept.append):
            vm = client.connect(reuse_pool=False)

        self.assertEqual(vm, "vm_1")
        self.assertEqual(ws_calls[0], 3)
        self.assertAlmostEqual(sum(slept), 4.0, places=2)  # 1.5s + 2.5s = 4.0s used, 6.0s remaining

        # Now `POST /chat/stream` under `one_send=True` receives two explicit HTTP 502 `startup_not_ready`
        # responses and then 200 OK -> must reuse the EXACT same `session_id` and stay <= 10.0s total wait!
        sent_payloads: list[dict] = []
        responses = [
            [{"stream_id": 1, "kind": "response", "response": {
                "status": 502,
                "body": b'{"ok":false,"error":{"code":"startup_not_ready","message":"upstream service is still starting"}}',
                "end_body": True,
            }}],
            [{"stream_id": 3, "kind": "response", "response": {
                "status": 502,
                "body": b'{"ok":false,"error":{"code":"startup_not_ready","message":"upstream service is still starting"}}',
                "end_body": True,
            }}],
            [{"stream_id": 5, "kind": "response", "response": {
                "status": 200,
                "body": b'{"session_id":"sid-fixed-001"}\n',
                "end_body": True,
            }}],
        ]
        stream_ids = iter([1, 3, 5])
        frame_queue: list[dict] = []
        on_send_calls = [0]

        def fake_send_req(method, path, body=b""):
            self.assertEqual((method, path), ("POST", "/chat/stream"))
            sent_payloads.append(json.loads(body.decode("utf-8")))
            sid = next(stream_ids)
            frame_queue.extend(responses.pop(0))
            return sid

        client._reused_conn = False
        with patch.object(client, "_send_req", side_effect=fake_send_req), \
             patch.object(client, "_recv_frame", side_effect=lambda timeout=1.0: frame_queue.pop(0)), \
             patch("muse2api.noise_client.time.sleep", side_effect=slept.append):
            ack_sid = client._post_chat_stream(
                [{"type": "text", "text": "hello"}],
                "sid-fixed-001",
                timeout=20.0,
                one_send=True,
                on_send=lambda: on_send_calls.__setitem__(0, on_send_calls[0] + 1),
            )

        self.assertEqual(ack_sid, "sid-fixed-001")
        self.assertEqual([p["session_id"] for p in sent_payloads], ["sid-fixed-001"] * 3)
        self.assertEqual(on_send_calls[0], 1, "on_send fires once only after accepted 200/201/202")
        self.assertLessEqual(sum(slept), 10.0, "Total wait across pre-send WS 502 + startup_not_ready <= 10.0s")

    def test_persistent_dead_vm_terminates_at_10s_cap_and_one_send_never_retries_ambiguous_ack_loss(self):
        client = self._make_client()
        slept: list[float] = []
        with patch.object(client, "_fetch_credentials", return_value={"vm_id": "vm_dead", "token": "t"}), \
             patch.object(client, "_open_ws", side_effect=nc.NoiseFallbackError("ws handshake failed: 502 Bad Gateway")), \
             patch("muse2api.noise_client.invalidate_token_cache"), \
             patch("muse2api.noise_client.time.sleep", side_effect=slept.append):
            with self.assertRaises(nc.NoiseFallbackError):
                client.connect(reuse_pool=False)
        self.assertAlmostEqual(sum(slept), 10.0, places=2)

        # Under `one_send=True`, socket drop / ACK loss AFTER writing `/chat/stream` MUST NEVER retry!
        client2 = self._make_client()
        client2._reused_conn = False
        send_calls = [0]
        on_send_calls = [0]

        def send_once(method, path, body=b""):
            send_calls[0] += 1
            return 1

        with patch.object(client2, "_send_req", side_effect=send_once), \
             patch.object(client2, "_recv_frame", side_effect=websocket.WebSocketConnectionClosedException("closed")):
            with self.assertRaises(MuseGenerationError) as ctx:
                client2._post_chat_stream(
                    [{"type": "text", "text": "clip"}],
                    "sid-one-send",
                    timeout=15.0,
                    one_send=True,
                    on_send=lambda: on_send_calls.__setitem__(0, on_send_calls[0] + 1),
                )
        self.assertEqual(send_calls[0], 1, "one_send=True must NEVER retry POST /chat/stream on EOF/drop")
        self.assertEqual(on_send_calls[0], 1)
        self.assertTrue(getattr(ctx.exception, "flowkit_sent", False))

    def test_post_send_ws_reconnect_502_maps_to_unknown_after_send_and_zh_regexes_match_scheduled_variants(self):
        err_fn = fc.make_video_error_code_fn(_FakeAppMod)
        reconn_exc = MuseGenerationError("Noise 重连失败: ws handshake failed: HTTP error: 502 Bad Gateway")
        self.assertEqual(err_fn(reconn_exc, sent=True), "UNKNOWN_AFTER_SEND")
        self.assertEqual(err_fn(reconn_exc, sent=False), "NOT_SENT")

        # Real clean 503 prose still maps to SERVICE_BUSY
        clean_503 = MuseServiceBusyError("Muse 媒体服务暂时不可用（上游过载/503），本次未生成媒体")
        self.assertEqual(err_fn(clean_503, sent=True), "SERVICE_BUSY")

        # All 4 Chinese Scheduled Task phrasing variants MUST match
        for txt in (
            "我已安排约 17:25 UTC 用同一组 2 张参考图和原 brief 自动重试。",
            "我已安排约 9 分钟后自动用同一 brief 重试一次。",
            "我已经把完整 brief 存好，并安排了约 6 分钟后自动按原规格重试一次。",
            "视频通道暂时繁忙（503），并安排了约 8 分钟后自动按原规格重试一次。",
        ):
            self.assertTrue(fc.scheduled_task_detected(txt), txt)

        # Past in-turn retry that already failed and explicit Chinese negations MUST NOT match
        self.assertFalse(
            fc.scheduled_task_detected(
                "刚才生成通道繁忙、没出片，我已经用同一组图片和原 brief 自动重试了；第二次重试还是生成通道繁忙，暂时没出片。"
            )
        )
        self.assertFalse(fc.scheduled_task_detected("本次没有安排自动重试，也不会创建定时任务。"))

        # Both Chinese 7-day phrasing variants MUST detect WEEKLY_VIDEO_LIMIT
        for w_txt in (
            "账号视频/媒体额度已耗尽: Muse 内置视频通道提示近 7 天的生成额度已用完。",
            "账号视频/媒体额度已耗尽: Muse 内置通道提示近 7 天的视频生成额度已用尽。",
        ):
            kind, _ = fc.detect_video_limit_text(w_txt)
            self.assertEqual(kind, "WEEKLY_VIDEO_LIMIT", w_txt)


if __name__ == "__main__":
    unittest.main()
