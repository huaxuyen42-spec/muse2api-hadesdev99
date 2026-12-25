"""FlowKit Multi-Provider compatibility layer for HadesDev99 muse2api (v2.0.3+).

 Keeps upstream files 99.9% untouched so future upstream rebases stay conflict-free,
 while providing 100% wire & business-rule compatibility with FlowKit Production Studio:
 - Pinned `account_id` + `one_send` (zero internal account hop, zero video hedge, zero post-send fallback).
 - Atomic `Idempotency-Key` deduplication on `POST /v1/videos` + `POST /admin/tasks/lookup`.
 - Durable `sent` boolean across Rust Tokio Noise Worker, Python NoiseClient, Browser, and restarts.
 - Multilingual `VI / EN / ZH` error & video-limit normalization (`HOURLY_VIDEO_LIMIT` 1h,
   `LIMIT_REACHED` 24h, `WEEKLY_VIDEO_LIMIT` 168h without 6h probing, `REFUSAL_REGION`,
   `REFUSAL_POLICY`, `SERVICE_BUSY`, `QUOTA_EXHAUSTED`, `AUTH`, `PROXY`, `NOT_SENT`,
   `TIMEOUT`, `UNKNOWN_AFTER_SEND`, `INTERRUPTED`, `MUSE_OUTPUT_INVALID`).
 - Two-layer guard (prompt + MP4 binary atom inspection) rejecting fake local VM sandbox
   FFmpeg zoom/pan substitute videos discovered during Phase 1C Live Test 1.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import inspect
import json
import logging
import os
import re
import threading
import time
import unicodedata
import uuid

from fastapi import Depends, Header, HTTPException
from pydantic import BaseModel, Field

log = logging.getLogger("muse2api.flowkit_compat")

WEEKLY_VIDEO_COOLDOWN_SEC = 7 * 24 * 3600
WEEKLY_VIDEO_PROBE_SEC = WEEKLY_VIDEO_COOLDOWN_SEC
DAILY_VIDEO_COOLDOWN_SEC = 24 * 3600
HOURLY_VIDEO_COOLDOWN_SEC = 3600
VIDEO_LIMIT_CODES = ("WEEKLY_VIDEO_LIMIT", "LIMIT_REACHED", "HOURLY_VIDEO_LIMIT")

from engine import MuseQuotaExhaustedError


class MuseVideoLimitError(MuseQuotaExhaustedError):
    def __init__(self, message: str, *, limit_kind: str = "WEEKLY_VIDEO_LIMIT", scheduled_task: bool = False):
        super().__init__(message)
        self.limit_kind = limit_kind
        self.scheduled_task = scheduled_task


class MuseLocalSubstituteVideoError(RuntimeError):
    """Raised when Muse's VM sandbox delivered a local FFmpeg static animation instead of native AI video."""


# ---------------------------------------------------------------------------
# 1. Multilingual (VI / EN / ZH) Limit, Region, Refusal & Scheduled-Task Regexes
# ---------------------------------------------------------------------------
_VIDEO_RESET_RE = re.compile(
    r"(?:\bresets? at\s*:?\s*|\bđặt lại lúc\s*:?\s*|重置时间\s*[:：]?\s*)"
    r"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2}))"
    r"(?![\w:+-])",
    re.I,
)

_NEGATED_VIDEO_REGION_RE = re.compile(
    r"(?:"
    r"\b(?:không\s+phải|chứ\s+không\s+phải|khác(?:\s+với)?)\s+"
    r"(?:(?:do|lỗi|vì|bởi|mã\s+lỗi)\s+){0,2}[^.,;—–!?\n]{0,60}?(?:quốc\s+gia|khu\s+vực)"
    r"|\bnot\s+(?:(?:due\s+to|because\s+of)\s+[^.,;—–!?\n]{0,45}?\b(?:country|region)\b|"
    r"(?:a|an|the)\s+(?:country(?:\s*(?:/|or)\s*region)?|region)\s+(?:issue|error|restriction|limit|block))"
    r"|(?:不是|并非|不同于)(?:因为)?[^，,。；;!?\n]{0,30}?(?:国家\s*(?:/|或|与|及)?\s*地区|国家|地区)(?:限制|不支持|不可用|问题)"
    r")",
    re.I,
)

_VIDEO_REGION_VI_RE = re.compile(
    r"(?P<reason>(?:tính\s+năng\s+)?(?:(?:tạo|sinh|dựng)\s+video|video\s+generation)\s+"
    r"(?:hiện\s+)?(?:tạm\s+thời\s+)?(?:vẫn\s+)?"
    r"(?:chưa\s+|không\s+)(?:khả\s+dụng|(?:được\s+)?hỗ\s+trợ|mở)\s+"
    r"(?:(?:cho|với|đối\s+với)\s+tài\s+khoản(?:\s+này)?\s+)?"
    r"(?:ở|tại|cho|với|trong)\s+"
    r"(?:quốc\s+gia\s*/\s*khu\s+vực|quốc\s+gia(?:\s+(?:hoặc|hay)\s+khu\s+vực)?|khu\s+vực)"
    r"(?:\s+(?:hiện\s+tại|này|đó|của\s+(?:tài\s+khoản(?:\s+hiện\s+tại|\s+này)?|bạn|anh\s*/?\s*chị|mình)))?)",
    re.I,
)

_VIDEO_REGION_EN_RE = re.compile(
    r"(?P<reason>(?:video\s+generation|generating\s+videos?|creating\s+videos?|(?:that|this)\s+(?:video|feature)|it)\s+"
    r"(?:is\s+not|isn['’ʼ]?t|not|currently\s+not)\s+(?:currently\s+)?(?:available|supported)\s+"
    r"(?:for\s+(?:your|this)\s+account\s+)?in\s+(?:your|this|the\s+current)\s+"
    r"(?:country(?:\s*(?:/|or)\s*region)?|region)\b"
    r"|\bnot\s+(?:available|supported)\s+in\s+your\s+(?:country(?:\s*(?:/|or)\s*region)?|region)\b)",
    re.I,
)

_VIDEO_REGION_ZH_RE = re.compile(
    r"(?P<reason>(?:当前|您(?:当前)?|所在|该|本|此)(?:账号)?(?:所在)?(?:的)?(?:国家\s*(?:/|或|与|及)?\s*地区|国家|地区)"
    r"[^。！？!?\n]{0,18}?(?:暂不|不|未|无法)(?:支持|可用|开放|提供)[^。！？!?\n]{0,16}?(?:视频(?:生成)?|影片)?"
    r"|(?:视频|影片)(?:生成|服务|功能)?(?:在)?[^。！？!?\n]{0,16}?(?:国家\s*(?:/|或|与|及)?\s*地区|国家|地区)"
    r"[^。！？!?\n]{0,12}?(?:暂不|不|未|无法)(?:支持|可用|开放|提供))",
    re.I,
)

_NEGATED_VIDEO_LIMIT_RE = re.compile(
    r"(?:"
    r"\b(?:không\s+phải|chứ\s+không\s+phải|khác(?:\s+với)?)\s+"
    r"(?:(?:do|lỗi|vì|bởi|mã\s+lỗi)\s+){0,2}"
    r"(?:(?:hệ\s+thống\s+(?:tạo|sinh|dựng)\s+video\s+)?(?:đã\s+)?(?:chạm|đạt|hết|vượt)\s+)?"
    r"(?:giới\s+hạn|hạn\s+mức)\s+"
    r"[^.!?\n]{0,85}?(?:7\s*ngày|bảy\s*ngày|tuần|24\s*giờ|24h|ngày|(?:1\s*)?giờ)"
    r"|\bnot\s+(?:due\s+to|because\s+of|a|an|the)\s+[^.,;—–!?\n]{0,55}?"
    r"(?:weekly|7[- ]day|daily|24[- ]?h(?:our)?|hourly|1[- ]?h(?:our)?|(?:past|last)\s+hour)\s+"
    r"(?:video\s+)?(?:generation\s+)?(?:limit|quota)"
    r"|(?:不是|并非|不同于)(?:因为)?[^，,。；;!?\n]{0,30}?"
    r"(?:每周|每週|本周|本週|7\s*天|七天|每日|24\s*小时|每小时|每小時|(?:过去|最近|近)?\s*(?:1|一)\s*(?:个)?小时|1\s*小时|一小时)"
    r"(?:的)?(?:视频|影片)?(?:生成)?(?:次数|额度|限额|上限|配额)"
    r")",
    re.I,
)

_VI_WEEKLY_WINDOW = (
    r"(?:(?:trong\s+)?(?:7\s*ngày|bảy\s*ngày)(?:\s+(?:gần\s+nhất|gần\s+đây|qua|vừa\s+qua))?"
    r"|hàng\s+tuần|hằng\s+tuần|mỗi\s+tuần|tuần\s+này|tuần)"
)
_VI_DAILY_WINDOW = (
    r"(?:(?:trong\s+)?(?:24\s*giờ|24h)(?:\s+(?:gần\s+nhất|gần\s+đây|qua|vừa\s+qua))?"
    r"|hằng\s+ngày|hàng\s+ngày|mỗi\s+ngày|trong\s+ngày|hôm\s+nay|ngày)"
)
_VI_HOURLY_WINDOW = (
    r"(?:(?:trong\s+)?(?<!24\s)(?<!24)(?:1\s*giờ|một\s+giờ|60\s*phút)(?:\s+(?:gần\s+nhất|gần\s+đây|qua|vừa\s+qua))?"
    r"|trong\s+giờ\s+(?:qua|vừa\s+qua|gần\s+nhất|này)|hàng\s+giờ|hằng\s+giờ|mỗi\s+giờ)"
)
_VI_VIDEO_SUBJ = (
    r"(?:(?:hệ\s+thống|tính\s+năng|dịch\s+vụ|công\s+cụ|lượt|yêu\s+cầu)\s+)?"
    r"(?:(?:tạo|sinh|dựng)\s+video|video)\s+"
    r"(?:hiện\s+|vừa\s+)?(?:đã\s+|đang\s+|vẫn\s+(?:đã\s+|đang\s+)?)?"
    r"(?:chạm|đạt|hết|vượt|đầy|bị(?:\s+chặn(?:\s+(?:bởi|do))?)?)\s+"
    r"(?:(?:đến|mức|ngưỡng)\s+)?(?:giới\s+hạn|hạn\s+mức)(?:\s+(?:(?:tạo|sinh|dựng)\s+)?video)?"
)

_WEEKLY_VIDEO_LIMIT_RE = re.compile(
    r"(?:"
    r"(?:you['’ʼ]?ve|you\s+have)\s+reached\s+your\s+weekly\s+video\s+generation\s+limit"
    r"|\b(?:reached|hit|exceeded)\s+(?:(?:your|the|its)\s+)?(?:weekly|7[- ]day)\s+video\s+(?:generation\s+)?(?:limit|quota)\b"
    r"|\b(?:weekly|7[- ]day)\s+video\s+(?:generation\s+)?(?:limit|quota)\s+(?:has\s+been\s+|is\s+)?(?:reached|exceeded|exhausted|used\s+up|full)\b"
    r"|\b(?:(?:your|the|its)\s+)?(?:video\s+(?:generation\s+)?(?:system\s+)?)?(?:limit|quota)\s+for\s+the\s+(?:last|past)\s+(?:7\s+days|week)\s+(?:has\s+been\s+|is\s+)?(?:reached|exceeded|exhausted|used\s+up|full)\b"
    r"|\bvideo\s+generation\s+(?:system\s+)?(?:is\s+|has\s+)?(?:blocked|paused|limited|reached|exceeded)\s+(?:by|due\s+to|its)?\s*(?:(?:your|the)\s+)?(?:weekly|7[- ]day|(?:last|past)\s+7\s+days)\s+(?:video\s+)?(?:limit|quota)\b"
    rf"|\b(?:chạm|đạt|hết|vượt|đầy|(?:(?:đang|vẫn(?:\s+đang)?|tạm|bị)\s+)?chặn(?:\s+(?:theo|bởi|do|vì))?|bị)\s+(?:(?:đến|mức|ngưỡng)\s+)?(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+{_VI_WEEKLY_WINDOW}\b"
    rf"|\b{_VI_VIDEO_SUBJ}\s+{_VI_WEEKLY_WINDOW}\b"
    rf"|\b(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+{_VI_WEEKLY_WINDOW}\s+(?:(?:vẫn\s+)?(?:đã|đang|còn|vẫn)\s+(?:hết|đạt|chạm|đầy|bị\s+chặn)|(?:vẫn\s+)?chưa\s+(?:được\s+)?mở(?:\s+lại)?)\b"
    r"|(?:每周|每週|本周|本週|(?:过去|最近|近)\s*7\s*天|7\s*天|七天)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)(?:次数|额度|限额|上限|配额){1,2}[^。！？!?\n]{0,16}(?:已达|已用完|已用尽|耗尽|达到上限|用完|用尽|已满|受限|拦截|限制|阻止|挡住|卡住)"
    r"|被\s*(?:过去|最近|近)?\s*(?:每周|每週|本周|本週|7\s*天|七天)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)(?:次数|额度|限额|上限|配额){1,2}[^。！？!?\n]{0,12}(?:拦截|限制|阻止|挡住|卡住|拒绝)"
    r"|(?:已达|达到|触达|超出|仍是|还是|依然是|仍处于|处于|卡在)[^。！？!?\n]{0,12}(?:每周|每週|本周|本週|(?:过去|最近|近)\s*7\s*天|7\s*天|七天)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)(?:次数|额度|限额|上限|配额)+"
    r"|(?:视频|影片)(?:生成)?(?:系统|服务|功能)?(?:次数|额度|限额|配额)?\s*(?:已达|达到|触达|超出|已到|已用完|已用尽|耗尽|用尽)\s*(?:过去|最近|近)?\s*(?:7\s*天|七天|每周|每週|本周|本週)(?:的)?(?:(?:视频|影片)(?:生成)?)?(?:上限|限额|额度|次数)"
    r")",
    re.I,
)

_DAILY_VIDEO_LIMIT_RE = re.compile(
    r"(?:"
    rf"\b(?:hết|đạt|chạm|vượt|đầy|(?:(?:đang|vẫn(?:\s+đang)?|tạm|bị)\s+)?chặn(?:\s+(?:theo|bởi|do|vì))?)\s+(?:(?:đến|mức|ngưỡng)\s+)?(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+{_VI_DAILY_WINDOW}\b"
    rf"|\b{_VI_VIDEO_SUBJ}\s+{_VI_DAILY_WINDOW}\b"
    rf"|\b(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+{_VI_DAILY_WINDOW}\s+(?:(?:vẫn\s+)?chưa\s+(?:được\s+)?mở(?:\s+lại)?|(?:vẫn\s+)?(?:đã|đang|còn)\s+(?:hết|đạt|chạm|đầy|bị\s+chặn))\b"
    r"|\bdaily\s+(?:video\s+(?:generation\s+)?|budget\s+)?(?:limit|quota)\s+(?:has\s+been\s+|is\s+)?(?:reached|exhausted|exceeded)\b"
    r"|\b(?:reached|hit|exceeded)\s+(?:(?:your|the|its)\s+)?(?:daily|rolling\s+24[- ]?h(?:our)?|24[- ]?h(?:our)?)\s+(?:video\s+(?:generation\s+)?|budget\s+)?(?:limit|quota)\b"
    r"|\bvideo\s+generation\s+(?:failed\s+due\s+to|blocked\s+by)\s+(?:the\s+)?(?:daily|24[- ]?h(?:our)?)\s+(?:budget\s+|video\s+)?(?:limit|quota)\b"
    r"|\b(?:rolling\s+)?24[- ]?h(?:our)?\s+video\s+(?:generation\s+)?(?:limit|quota)\s+(?:has\s+been\s+|is\s+)?(?:reached|exhausted|exceeded)\b"
    r"|\bblocked\s+video\s+generation\s+pending\s+24[- ]?hour\s+limit\s+reset\b"
    r"|\bhave\s+reached\s+your\s+daily\s+video\s+limit\b"
    r"|(?:滚动\s*24\s*小时|每日|每天|今日|今天|24\s*小时)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)?(?:次数|额度|限额|上限|配额)[^。！？!?\n]{0,18}(?:已达|已用完|已用尽|耗尽|达到上限|用完|用尽|已满|不足)"
    r"|(?:仍是|还是|依然是|仍处于|处于)[^。！？!?\n]{0,12}(?:滚动\s*24\s*小时|每日|每天|今日|今天|24\s*小时)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)(?:次数|额度|限额|上限|配额)+"
    r")",
    re.I,
)

_HOURLY_VIDEO_LIMIT_RE = re.compile(
    r"(?:"
    rf"\b(?:hết|đạt|chạm|vượt|đầy|(?:(?:đang|vẫn(?:\s+đang)?|tạm|bị)\s+)?chặn(?:\s+(?:theo|bởi|do|vì))?)\s+(?:(?:đến|mức|ngưỡng)\s+)?(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+{_VI_HOURLY_WINDOW}\b"
    rf"|\b{_VI_VIDEO_SUBJ}\s+{_VI_HOURLY_WINDOW}\b"
    rf"|\b(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+{_VI_HOURLY_WINDOW}\s+(?:(?:vẫn\s+)?chưa\s+(?:được\s+)?mở(?:\s+lại)?|(?:vẫn\s+)?(?:đã|đang|còn)\s+(?:hết|đạt|chạm|đầy|bị\s+chặn))\b"
    r"|(?:you['’ʼ]?ve|you\s+have)\s+reached\s+your\s+hourly\s+video\s+(?:generation\s+)?limit\b"
    r"|\b(?:reached|hit|exceeded)\s+(?:(?:your|the|its)\s+)?(?:hourly|rolling\s+1[- ]?h(?:our)?|1[- ]?h(?:our)?|60[- ]?minute)\s+video\s+(?:generation\s+)?(?:limit|quota)\b"
    r"|\b(?:hourly|1[- ]?h(?:our)?|60[- ]?minute)\s+video\s+(?:generation\s+)?(?:limit|quota)\s+(?:has\s+been\s+|is\s+)?(?:reached|exceeded|exhausted|used\s+up|full)\b"
    r"|\b(?:(?:your|the|its)\s+)?(?:video\s+(?:generation\s+)?(?:system\s+)?)?(?:limit|quota)\s+for\s+the\s+(?:last|past)\s+(?:1\s+)?hour\s+(?:has\s+been\s+|is\s+)?(?:reached|exceeded|exhausted|used\s+up|full)\b"
    r"|\bvideo\s+(?:generation\s+)?(?:system\s+)?(?:has\s+)?(?:reached|hit|exceeded)\s+(?:its|the|your)\s+(?:video\s+)?(?:limit|quota)\s+(?:for|in)\s+the\s+(?:last|past)\s+(?:1\s+)?hour\b"
    r"|(?:每小时|每小時|(?:过去|最近|近)\s*(?:1|一)\s*(?:个)?小时|1\s*小时|一小时|60\s*分钟)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)(?:次数|额度|限额|上限|配额){1,2}[^。！？!?\n]{0,16}(?:已达|已用完|已用尽|耗尽|达到上限|用完|用尽|已满|受限|拦截|限制|阻止)"
    r"|(?:已达|达到|触达|超出|仍是|还是|依然是|仍处于|处于)[^。！？!?\n]{0,12}(?:每小时|每小時|(?:过去|最近|近)\s*(?:1|一)\s*(?:个)?小时|1\s*小时|一小时|60\s*分钟)(?:的)?(?:(?:视频|影片)(?:生成)?|生成)(?:次数|额度|限额|上限|配额)+"
    r")",
    re.I,
)

_SCHEDULED_TASK_RE = re.compile(
    r"(?:"
    r"\bview\s+scheduled\s+task\b"
    r"|\bscheduled\s+task\b[\s\S]{0,160}\b(?:video|limit|giới\s+hạn|chạy\s+lại|tạo\s+lại)\b"
    r"|\bhẹn\s+(?:tự\s+)?chạy\s+lại\b"
    r"|\bcứ\s+3\s*giờ\s+thử\s+(?:lại\s+)?một\s+lần\b"
    r"|\bevery\s+3\s*hours?\b"
    r"|定时任务|(?:每日)?自动重试队列"
    r"|额度恢复后(?:(?:会|将)\s*(?:直接|自动)\s*按|(?:再|自动)\s*(?:重新)?(?:生成|重试))"
    r"|(?:(?:我|系统)\s*)?(?:已|已经|并|且|同时|另外)\s*(?:为您|帮你|替你)?\s*(?:排期|计划|设定|设置|安排)(?:了|好)?\s*(?:约|大约|大概|在)?\s*[^。！？!?\n]{0,40}?自动[^。！？!?\n]{0,28}?(?:重试|重新生成|续生成|生成)"
    r"|(?:并|且|同时)\s*安排(?:了|好)?\s*(?:约|大约|大概|在)?\s*[^。！？!?\n]{0,40}?(?:自动|按原(?:规格|brief|要求))[^。！？!?\n]{0,28}?(?:重试|重新生成|续生成|生成)"
    r")",
    re.I,
)

_POLICY_REFUSAL_TEXT_RE = re.compile(
    r"(?:"
    r"\bviolat(?:e|es|ed|ing)\s+(?:our\s+|content\s+|safety\s+)?polic(?:y|ies)\b"
    r"|\bcontent\s+(?:policy|guidelines|length\s+limit)\b"
    r"|\bsafety\s+(?:policy|guidelines|filter)\b"
    r"|\bchính\s+sách\s+(?:nội\s+dung|an\s+toàn)\b"
    r"|\bvi\s+phạm\s+(?:chính\s+sách|tiêu\s+chuẩn|quy\s+định)\b"
    r"|违规|违反(?:了)?(?:内容|安全)?(?:政策|规定|准则)|安全策略|内容政策"
    r"|发现一处冲突[^。！？\n]{0,40}(?:先暂停|无法生成)"
    r")",
    re.I,
)


def _clean_text(text: str | None, limit: int = 4000) -> str:
    clean = unicodedata.normalize("NFC", str(text or ""))
    clean = re.sub(r"\[\[hatch_widget:[^\]]*\]\]", " ", clean)
    clean = re.sub(r"\[\[hatch_widge.*$", " ", clean)
    clean = re.sub(r"\s+", " ", clean).strip()
    return clean[:limit]


def scheduled_task_detected(text: str | None) -> bool:
    clean = unicodedata.normalize("NFC", str(text or ""))
    clean = re.sub(
        r"(?:\bkhông\s+(?:tự(?:\s+động)?\s+)?(?:tạo\s+lịch\s+|hẹn(?:\s+tự(?:\s+động)?)?\s+(?:chạy|tạo|thử)\s+lại|tạo\s+scheduled\s+task)[^.!?\n]*"
        r"|\bno\s+scheduled\s+task[^.!?\n]*"
        r"|(?:未|没有|不再|不|不会|我没有)(?:自动)?(?:创建定时任务|安排(?:稍后|自动)?重试|排期重试|自动排队或重试)[^。！？\n]*)",
        "",
        clean,
        flags=re.I,
    )
    return bool(clean and _SCHEDULED_TASK_RE.search(clean))


def detect_video_region_text(text: str | None) -> str:
    clean = _clean_text(text)
    if not clean:
        return ""
    for prefix in ("模型未生成媒体，仅返回文本: ", "账号视频/媒体额度已耗尽: "):
        if clean.startswith(prefix):
            clean = clean[len(prefix):].strip()
    body = _NEGATED_VIDEO_REGION_RE.sub(" ", clean)
    for rx in (_VIDEO_REGION_VI_RE, _VIDEO_REGION_EN_RE, _VIDEO_REGION_ZH_RE):
        m = rx.search(body)
        if m:
            return m["reason"]
    return ""


def detect_video_limit_text(text: str | None) -> tuple[str, str]:
    clean = _clean_text(text)
    if not clean:
        return "", ""
    body = clean
    for prefix in ("模型未生成媒体，仅返回文本: ", "账号视频/媒体额度已耗尽: "):
        if body.startswith(prefix):
            body = body[len(prefix):].strip()
    probe = _NEGATED_VIDEO_LIMIT_RE.sub(" ", body)
    if _WEEKLY_VIDEO_LIMIT_RE.search(probe):
        return "WEEKLY_VIDEO_LIMIT", body[:360]
    if _DAILY_VIDEO_LIMIT_RE.search(probe):
        return "LIMIT_REACHED", body[:360]
    if _HOURLY_VIDEO_LIMIT_RE.search(probe):
        return "HOURLY_VIDEO_LIMIT", body[:360]
    if scheduled_task_detected(probe) and re.search(
        r"(?:khi\s+(?:hết\s+)?(?:giới\s+hạn|hạn\s+mức)\s+(?:tạo\s+)?video\s*(?:mở\s+lại)?|when\s+(?:the\s+)?video\s+(?:generation\s+)?limit\s+resets?)",
        probe,
        re.I,
    ):
        return "LIMIT_REACHED", body[:360]
    return "", ""


def video_limit_reset_at(text: str | None) -> str | None:
    match = _VIDEO_RESET_RE.search(unicodedata.normalize("NFC", str(text or "")))
    if not match:
        return None
    try:
        instant = datetime.fromisoformat(match[1].replace("z", "Z").replace("Z", "+00:00"))
        return instant.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except (ValueError, OverflowError):
        return None


_NEGATED_SUBSTITUTE_VIDEO_RE = re.compile(
    r"(?:"
    r"(?:不|未|没有|并未|绝不|严禁)\s*(?:改用|使用|采用|通过|用)?\s*(?:本地(?:方式|合成|脚本|渲染|制作)?|ffmpeg|python\s*脚本|静态图)"
    r"|\b(?:do\s+not|don['’ʼ]?t|did\s+not|didn['’ʼ]?t|never|without)\s+(?:use|using|create|creating|synthesize|render)\s+[^.,;!?\n]{0,40}?\b(?:local|ffmpeg|substitute|fallback)\b"
    r"|\b(?:không|chưa|đừng)\s+(?:dùng|sử\s+dụng|dựng\s+tạm|tạo\s+thay\s+thế)[^.,;!?\n]{0,40}?\b(?:ffmpeg|cục\s+bộ|script)\b"
    r")",
    re.I,
)

_SUBSTITUTE_VIDEO_TEXT_RE = re.compile(
    r"(?:"
    r"(?:改用|采用|使用|通过|用)\s*(?:本地\s*(?:ffmpeg\s*)?(?:方式|脚本|合成|渲染|制作|工具)?|ffmpeg|python\s*脚本)[^。！？!?\n]{0,36}?(?:合成|生成|渲染|制作|压制|输出|做)(?:了|出)?[^。！？!?\n]{0,20}?(?:视频|短片|动画|mp4)"
    r"|本地\s*(?:ffmpeg\s*)?(?:合成|渲染|压制|制作)(?:了|出)?(?:一段|这个|该|替代|过渡)?(?:视频|短片)"
    r"|(?:静态图(?:片)?|单张图)[^。！？!?\n]{0,24}?(?:缩放平移|zoom\s*/?\s*pan|幻灯片)[^。！？!?\n]{0,24}?(?:合成|生成|制作|渲染)(?:了|出)?(?:一段|替代)?(?:视频|短片)"
    r"|\b(?:created|generated|rendered|synthesized|built|made)\s+(?:a\s+|this\s+|the\s+)?(?:substitute|fallback|placeholder|local\s+ffmpeg)\s+(?:video|clip|animation)\b"
    r"|\b(?:created|generated|rendered|synthesized|built)\s+(?:a\s+|this\s+|the\s+)?(?:video|clip|animation)\s+(?:locally\s+)?(?:using|with|via)\s+(?:local\s+)?(?:ffmpeg|moviepy|opencv|zoompan|python\s+script)\b"
    r"|\b(?:đã\s+)?(?:dựng|tạo|ghép|render|xuất)\s+(?:tạm|thay\s+thế)\s+(?:video|clip)\b"
    r"|\b(?:đã\s+)?(?:dựng|tạo|ghép|render|xuất)\s+(?:video|clip)\s+(?:tạm\s+|thay\s+thế\s+)?(?:bằng|qua|với)\s+(?:ffmpeg|moviepy|opencv|script\s+python|công\s+cụ\s+cục\s+bộ)\b"
    r")",
    re.I,
)


def detect_substitute_video_text(text: str | None) -> str:
    clean = _clean_text(text)
    if not clean:
        return ""
    probe = _NEGATED_SUBSTITUTE_VIDEO_RE.sub(" ", clean)
    m = _SUBSTITUTE_VIDEO_TEXT_RE.search(probe)
    return m.group(0)[:240] if m else ""


def verify_native_video_output(media_dir: str, res: dict | None, *, model_refusal_cls=RuntimeError) -> None:
    """Validate basic MP4 container integrity and reject substitute videos ONLY when
    the exact generation turn itself carries explicit turn-level evidence (tool execution
    or assistant admission/refusal). Never rejects based on codec or missing audio."""
    if not isinstance(res, dict) or os.environ.get("MUSE2API_ALLOW_SANDBOX_VIDEO") == "1":
        return
    filename = str(res.get("filename") or "").strip()
    fpath = res.get("path") or (os.path.join(media_dir, filename) if filename else "")
    if fpath and os.path.isfile(fpath):
        try:
            size = os.path.getsize(fpath)
            if size <= 0:
                raise MuseLocalSubstituteVideoError("Generated video file is empty (0 bytes)")
            with open(fpath, "rb") as f:
                head = f.read(16)
        except MuseLocalSubstituteVideoError:
            raise
        except OSError:
            head = b""
        if filename.lower().endswith(".mp4") and len(head) >= 12 and head[4:8] != b"ftyp":
            raise MuseLocalSubstituteVideoError("Generated .mp4 file is missing valid ISO BMFF ftyp header")

    turn_txt = str(res.get("turn_text") or "").strip()
    if turn_txt:
        lk, lr = detect_video_limit_text(turn_txt)
        if lk:
            raise MuseVideoLimitError(
                f"账号触达视频生成限额 ({lk}): {lr}",
                limit_kind=lk,
                scheduled_task=scheduled_task_detected(turn_txt),
            )
        reg = detect_video_region_text(turn_txt)
        if reg:
            raise model_refusal_cls(f"模型未生成媒体，仅返回文本: {reg}")
        sub_txt = detect_substitute_video_text(turn_txt)
        if sub_txt:
            raise MuseLocalSubstituteVideoError(
                f"Turn explicitly reported local substitute video synthesis: {sub_txt}"
            )

    tool_ev = str(res.get("tool_evidence") or "").strip()
    if tool_ev:
        raise MuseLocalSubstituteVideoError(
            f"Turn executed local video synthesis tool instead of native AI video model: {tool_ev[:240]}"
        )


_POST_SEND_DISCONNECT_RE = re.compile(
    r"(?:Noise\s*(?:重连失败|轮询断连)|ACK\s+lost\s+after\s+send|send\s+uncertain|\bws\s+handshake\s+(?:failed|timed\s+out)\b)",
    re.I,
)


def make_video_error_code_fn(app_mod):
    def video_error_code(exc: BaseException, sent: bool) -> str:
        """One stable FlowKit error_code per failure; post-send uncertainty never maps to NOT_SENT."""
        text = unicodedata.normalize("NFC", str(exc))
        if isinstance(exc, MuseLocalSubstituteVideoError):
            return "MUSE_OUTPUT_INVALID"
        if isinstance(exc, app_mod.MuseAuthError):
            return "AUTH"
        if not sent:
            return "PROXY" if isinstance(exc, app_mod.MuseProxyError) else "NOT_SENT"
        # Post-send transport/reconnect drop (`Noise 重连失败: ws handshake 502`, ACK lost) is
        # uncertain because the VM already accepted `/chat/stream` -> must reconcile as UNKNOWN_AFTER_SEND!
        if _POST_SEND_DISCONNECT_RE.search(text):
            return "UNKNOWN_AFTER_SEND"
        if isinstance(exc, app_mod.MuseServiceBusyError) or app_mod.engine._media_service_busy(text):
            return "SERVICE_BUSY"
        if isinstance(exc, MuseVideoLimitError):
            return exc.limit_kind if exc.limit_kind in VIDEO_LIMIT_CODES else "LIMIT_REACHED"
        limit_kind, _ = detect_video_limit_text(text)
        if limit_kind in VIDEO_LIMIT_CODES:
            return limit_kind
        if detect_video_region_text(text):
            return "REFUSAL_REGION"
        if "账号额度不足" in text or re.search(r"\bout\s+of\s+credits\b|积分不足|\btoken\s+limit\b", text, re.I):
            return "QUOTA_EXHAUSTED"
        if isinstance(exc, app_mod.MuseQuotaExhaustedError):
            return "LIMIT_REACHED"
        if isinstance(exc, app_mod.MuseModelRefusalError):
            return "REFUSAL_POLICY"
        if text.startswith("模型未生成媒体，仅返回文本:") and _POLICY_REFUSAL_TEXT_RE.search(text):
            return "REFUSAL_POLICY"
        if "等待生成超时" in text or "生成时限已到" in text:
            return "TIMEOUT"
        return "UNKNOWN_AFTER_SEND"

    return video_error_code


# ---------------------------------------------------------------------------
# 2. Windows Proactor IOCP AcceptEx Guard (MUSE_VIDEO_STABILITY_P0)
# ---------------------------------------------------------------------------
def install_windows_proactor_accept_guard(loop: asyncio.AbstractEventLoop | None = None) -> bool:
    if os.name != "nt":
        return False
    if loop is None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False
    proactor = getattr(loop, "_proactor", None)
    if proactor is None or getattr(proactor, "_muse_accept_guard_installed", False):
        return False
    orig_accept = getattr(proactor, "accept", None)
    if not callable(orig_accept):
        return False

    def _guarded_accept(listener):
        fut = orig_accept(listener)

        def _check_transient(f):
            if f.cancelled():
                return
            exc = f.exception()
            if isinstance(exc, OSError) and getattr(exc, "winerror", None) in (64, 995, 1236):
                log.warning("Ignored transient Windows AcceptEx reset (winerror=%s)", exc.winerror)

        fut.add_done_callback(_check_transient)
        return fut

    proactor.accept = _guarded_accept
    proactor._muse_accept_guard_installed = True
    return True


# ---------------------------------------------------------------------------
# 3. Store, Generation Pipeline & FastAPI Route Installation
# ---------------------------------------------------------------------------
class TaskLookupRequest(BaseModel):
    video_request_keys: list[str] = Field(default_factory=list, max_length=200)


def install(app_mod) -> None:
    if getattr(app_mod, "_FLOWKIT_COMPAT_INSTALLED", False):
        return
    app_mod._FLOWKIT_COMPAT_INSTALLED = True

    store_mod = inspect.getmodule(app_mod.Store)
    store_lock = getattr(store_mod, "_LOCK")
    is_pos = getattr(store_mod, "_is_pos")
    store = app_mod.store
    engine_cls = app_mod.MuseEngine
    eng_mod = inspect.getmodule(engine_cls)
    if eng_mod is not None:
        eng_mod.MuseVideoLimitError = MuseVideoLimitError

    # Attach multilingual helpers onto MuseEngine and extend _media_quota_exhausted / _media_refusal_text
    # so both NoiseClient and Browser _wait_attachment fast-fail on VI/EN/ZH limits & unanchored region refusals.
    orig_media_quota_exhausted = engine_cls._media_quota_exhausted
    orig_media_refusal_text = engine_cls._media_refusal_text
    orig_media_status_pending = engine_cls._media_status_pending

    def _compat_media_quota_exhausted(cls, text: str) -> bool:
        return bool(orig_media_quota_exhausted(text) or detect_video_limit_text(text)[0])

    def _compat_media_refusal_text(cls, text: str, expect: str) -> str:
        res = orig_media_refusal_text(text, expect)
        if res:
            return res
        if expect == "video":
            return detect_video_region_text(text)
        return ""

    def _compat_media_status_pending(cls, text: str) -> bool:
        if detect_video_limit_text(text)[0] or detect_video_region_text(text) or scheduled_task_detected(text):
            return False
        if re.search(r"\b(?:không\s+thể|chưa\s+thể|không\s+(?:tạo|sinh|dựng)\s+được|thất\s+bại)\b", str(text or ""), re.I):
            return False
        if orig_media_status_pending(text):
            return True
        return bool(
            re.search(
                r"(?:^|[.!\n])\s*(?:mình\s+)?(?:đã|đang)\s+(?:tạo|dựng|sinh|kết\s+xuất)\s+video\b",
                str(text or ""),
                re.I,
            )
        )

    engine_cls.detect_video_limit_text = classmethod(lambda cls, t: detect_video_limit_text(t))
    engine_cls.detect_video_region_text = classmethod(lambda cls, t: detect_video_region_text(t))
    engine_cls.scheduled_task_detected = classmethod(lambda cls, t: scheduled_task_detected(t))
    engine_cls._media_quota_exhausted = classmethod(_compat_media_quota_exhausted)
    engine_cls._media_refusal_text = classmethod(_compat_media_refusal_text)
    engine_cls._media_status_pending = classmethod(_compat_media_status_pending)

    video_error_code = make_video_error_code_fn(app_mod)
    app_mod.WEEKLY_VIDEO_COOLDOWN_SEC = WEEKLY_VIDEO_COOLDOWN_SEC
    app_mod.WEEKLY_VIDEO_PROBE_SEC = WEEKLY_VIDEO_PROBE_SEC
    app_mod.DAILY_VIDEO_COOLDOWN_SEC = DAILY_VIDEO_COOLDOWN_SEC
    app_mod.HOURLY_VIDEO_COOLDOWN_SEC = HOURLY_VIDEO_COOLDOWN_SEC
    app_mod.VIDEO_LIMIT_CODES = VIDEO_LIMIT_CODES
    app_mod.MuseVideoLimitError = MuseVideoLimitError
    app_mod.MuseLocalSubstituteVideoError = MuseLocalSubstituteVideoError
    app_mod.video_limit_reset_at = video_limit_reset_at
    app_mod.video_error_code = video_error_code
    app_mod.install_windows_proactor_accept_guard = install_windows_proactor_accept_guard

    # --- 3A. Store extensions (168h video_limit_*, O(1) video_request_key index, close) ---
    def _ensure_video_key_index(st) -> dict[str, str]:
        idx = getattr(st, "_video_key_index", None)
        if idx is None:
            idx = {}
            for tid, t in st.tasks.items():
                if isinstance(t, dict) and t.get("video_request_key"):
                    idx[t["video_request_key"]] = tid
            st._video_key_index = idx
        return idx

    def _upgrade_legacy_weekly_limits_on_store(st) -> None:
        with store_lock:
            now_init = int(time.time())
            changed_ids: set[str] = set()
            for a in st.accounts:
                v_until = int(a.get("video_limit_until") or 0)
                if (
                    a.get("video_limit_kind") == "WEEKLY_VIDEO_LIMIT"
                    and not a.get("video_limit_reset_known")
                    and int(a.get("video_limit_window_sec") or 0) < WEEKLY_VIDEO_COOLDOWN_SEC
                    and now_init < v_until <= now_init + 6 * 3600 + 300
                ):
                    detected_ts = v_until - 6 * 3600
                    a["video_limit_until"] = detected_ts + WEEKLY_VIDEO_COOLDOWN_SEC
                    a["video_limit_window_sec"] = WEEKLY_VIDEO_COOLDOWN_SEC
                    a["video_cooldown_until"] = max(int(a.get("video_cooldown_until") or 0), a["video_limit_until"])
                    a["video_cooldown_reason"] = "WEEKLY_VIDEO_LIMIT"
                    changed_ids.add(a["id"])
            if changed_ids:
                st._ensure_index()
                st._rebuild_account_index()
                st._db_upsert_accounts_batch(changed_ids)
                st._write_accounts_backup()

    orig_prune_tasks = app_mod.Store._prune_tasks
    orig_list_accounts = app_mod.Store.list_accounts
    orig_delete_task = app_mod.Store.delete_task
    orig_clear_tasks = app_mod.Store.clear_tasks
    orig_clear_video_cooldown = app_mod.Store.clear_video_cooldown

    def _compat_prune_tasks(self) -> list[str]:
        # Keep at least 5000 finished tasks when FlowKit idempotency keys are present
        # so multi-day batch reconciliation / late MP4 recovery never loses task records.
        has_idem = any(isinstance(t, dict) and t.get("video_request_key") for t in self.tasks.values())
        if has_idem and int(getattr(self.cfg, "max_tasks", 500) or 500) < 5000:
            old_max = self.cfg.max_tasks
            self.cfg.max_tasks = 5000
            try:
                dropped = orig_prune_tasks(self)
            finally:
                self.cfg.max_tasks = old_max
        else:
            dropped = orig_prune_tasks(self)
        if dropped:
            idx = _ensure_video_key_index(self)
            for tid in dropped:
                for k in [kh for kh, v in idx.items() if v == tid]:
                    idx.pop(k, None)
        return dropped

    def _compat_create_task(self, kind: str, prompt: str, **fields) -> dict:
        with store_lock:
            idx = _ensure_video_key_index(self)
            tid = "task_" + uuid.uuid4().hex[:20]
            now_ts = int(time.time())
            t = {
                "id": tid,
                "object": "task",
                "kind": kind,
                "prompt": prompt,
                "status": "queued",
                "created_at": now_ts,
                "updated_at": now_ts,
                "result": None,
                "error": None,
            }
            t.update(fields)
            self.tasks[tid] = t
            if t.get("video_request_key"):
                idx[t["video_request_key"]] = tid
            dropped = self._prune_tasks()
            if dropped:
                self._db_delete_tasks(dropped)
            self._db_upsert_task(t)
            self._last_task_disk_write = time.monotonic()
            return dict(t)

    def _compat_delete_task(self, tid: str) -> bool:
        with store_lock:
            old = self.tasks.get(tid)
            if isinstance(old, dict) and old.get("video_request_key"):
                _ensure_video_key_index(self).pop(old["video_request_key"], None)
            return orig_delete_task(self, tid)

    def _compat_clear_tasks(self, keep: int = 0) -> int:
        with store_lock:
            removed = orig_clear_tasks(self, keep)
            self._video_key_index = None
            _ensure_video_key_index(self)
            return removed

    def _compat_find_task_by_video_key(self, key_hash: str | None) -> dict | None:
        if not key_hash:
            return None
        with store_lock:
            idx = _ensure_video_key_index(self)
            tid = idx.get(key_hash)
            t = self.tasks.get(tid) if tid else None
            if isinstance(t, dict) and t.get("video_request_key") == key_hash:
                return dict(t)
            for cand in self.tasks.values():
                if isinstance(cand, dict) and cand.get("video_request_key") == key_hash:
                    idx[key_hash] = cand["id"]
                    return dict(cand)
            return None

    def _compat_lookup_video_tasks(self, key_hashes: list[str]) -> dict[str, dict]:
        with store_lock:
            idx = _ensure_video_key_index(self)
            found: dict[str, dict] = {}
            for kh in key_hashes:
                if not isinstance(kh, str) or not kh:
                    continue
                tid = idx.get(kh)
                t = self.tasks.get(tid) if tid else None
                if not isinstance(t, dict) or t.get("video_request_key") != kh:
                    continue
                found[kh] = {
                    "id": t["id"],
                    "kind": t.get("kind", "video"),
                    "status": t.get("status"),
                    "account_id": t.get("account_id") or t.get("account"),
                    "created_at": t.get("created_at"),
                    "updated_at": t.get("updated_at"),
                    "sent": bool(t.get("sent")),
                    "error_code": t.get("error_code"),
                    "scheduled_task": bool(t.get("scheduled_task")),
                    "video_limit_reset_at": t.get("video_limit_reset_at"),
                }
            return found

    def _compat_record_video_limit(
        self,
        aid: str,
        kind: str,
        until_ts: int,
        *,
        reset_known: bool = False,
        scheduled_task: bool = False,
    ) -> None:
        if not aid:
            return
        now_ts = int(time.time())
        with store_lock:
            self._ensure_index()
            a = self._accounts_by_id.get(aid)
            if not a:
                return
            prev_kind = a.get("video_limit_kind")
            prev_until = int(a.get("video_limit_until") or 0)
            if kind == "WEEKLY_VIDEO_LIMIT" and prev_kind == "WEEKLY_VIDEO_LIMIT" and prev_until > now_ts:
                target_until = max(prev_until, int(until_ts)) if reset_known else prev_until
            elif prev_kind == "WEEKLY_VIDEO_LIMIT" and prev_until > now_ts and kind != "WEEKLY_VIDEO_LIMIT":
                kind = "WEEKLY_VIDEO_LIMIT"
                target_until = prev_until
                reset_known = bool(a.get("video_limit_reset_known"))
            else:
                target_until = int(until_ts) if (reset_known or prev_until <= now_ts) else max(prev_until, int(until_ts))
            a["video_limit_kind"] = kind
            a["video_limit_until"] = target_until
            a["video_limit_window_sec"] = (
                max(int(a.get("video_limit_window_sec") or 0), max(0, target_until - now_ts))
                if kind == "WEEKLY_VIDEO_LIMIT"
                else max(0, target_until - now_ts)
            )
            a["video_limit_reset_known"] = bool(reset_known)
            a["video_scheduled_task"] = bool(scheduled_task or a.get("video_scheduled_task"))
            # Sync upstream heap cooldown to the full 1h/24h/168h target so unpinned calls also respect it
            a["video_cooldown_until"] = (
                target_until if reset_known else max(int(a.get("video_cooldown_until") or 0), target_until)
            )
            a["video_cooldown_reason"] = kind
            a["ok"] = True
            a["checked_at"] = now_ts
            wake_fmt = "%m-%d %H:%M" if (target_until - now_ts) > 86400 else "%H:%M"
            wake_str = time.strftime(wake_fmt, time.localtime(target_until))
            vts_cnt = len(self._prune_video_ts(a, now_ts))
            short_tag = (
                "近7天视频额度已达上限" if kind == "WEEKLY_VIDEO_LIMIT"
                else ("1h视频额度已达上限" if kind == "HOURLY_VIDEO_LIMIT" else "24h视频额度已达上限")
            )
            a["note"] = f"视频额度冷却至 {wake_str}（24h已出 {vts_cnt} 条）: {short_tag}"
            self._index_account(a, now=now_ts)
            self._db_upsert_account(a)
            self._write_accounts_backup()

    def _compat_clear_video_limit(self, aid: str) -> bool:
        if not aid:
            return False
        with store_lock:
            self._ensure_index()
            a = self._accounts_by_id.get(aid)
            if not a:
                return False
            for k in (
                "video_limit_kind",
                "video_limit_until",
                "video_limit_window_sec",
                "video_limit_reset_known",
                "video_scheduled_task",
            ):
                a.pop(k, None)
            orig_clear_video_cooldown(self, aid)
            self._write_accounts_backup()
            return True

    def _compat_list_accounts(self) -> list[dict]:
        with store_lock:
            now_ts = int(time.time())
            items = orig_list_accounts(self)
            by_id = {a.get("id"): a for a in self.accounts}
            for item in items:
                raw = by_id.get(item.get("id")) or {}
                v_until = raw.get("video_limit_until")
                if is_pos(v_until) and int(v_until) > now_ts:
                    item["video_limit_kind"] = raw.get("video_limit_kind") or "LIMIT_REACHED"
                    item["video_limit_until"] = int(v_until)
                    item["video_limit_reset_known"] = bool(raw.get("video_limit_reset_known"))
                    item["video_scheduled_task"] = bool(raw.get("video_scheduled_task"))
                else:
                    item["video_limit_kind"] = None
                    item["video_limit_until"] = None
                    item["video_limit_reset_known"] = False
                    item["video_scheduled_task"] = False
            return items

    def _compat_store_close(self) -> None:
        with store_lock:
            db = getattr(self, "_db", None)
            if db is not None:
                try:
                    self.flush(checkpoint=False)
                except Exception:
                    pass
                try:
                    db.close()
                except Exception:
                    pass
                self._db = None

    orig_store_init = app_mod.Store.__init__

    def _compat_store_init(self, cfg):
        orig_store_init(self, cfg)
        _ensure_video_key_index(self)
        _upgrade_legacy_weekly_limits_on_store(self)

    def _compat_persist_accounts_durable(self, _seq: int = 0) -> None:
        with store_lock:
            self._ensure_index()
            ids = {a["id"] for a in self.accounts if isinstance(a, dict) and a.get("id")}
            if ids:
                self._db_upsert_accounts_batch(ids)
            self._write_accounts_backup()

    app_mod.Store.__init__ = _compat_store_init
    app_mod.Store._acc_seq = property(lambda self: 0)
    app_mod.Store._persist_accounts_durable = _compat_persist_accounts_durable
    app_mod.Store._prune_tasks = _compat_prune_tasks
    app_mod.Store.create_task = _compat_create_task
    app_mod.Store.delete_task = _compat_delete_task
    app_mod.Store.clear_tasks = _compat_clear_tasks
    app_mod.Store.find_task_by_video_key = _compat_find_task_by_video_key
    app_mod.Store.lookup_video_tasks = _compat_lookup_video_tasks
    app_mod.Store.record_video_limit = _compat_record_video_limit
    app_mod.Store.clear_video_limit = _compat_clear_video_limit
    app_mod.Store.list_accounts = _compat_list_accounts
    app_mod.Store.close = _compat_store_close

    _ensure_video_key_index(store)
    _upgrade_legacy_weekly_limits_on_store(store)

    _POOL_COOLING_ERR_RE = re.compile(r"视频额度均在冷却中|暂无未冷却的可用视频账号")
    _CREDIT_EXHAUSTED_RE = re.compile(r"账号额度不足|\bout\s+of\s+credits\b|积分不足|\btoken\s+limit\b", re.I)

    def _record_account_video_limit_if_any(
        aid: str | None, exc: BaseException
    ) -> tuple[str | None, str | None, bool]:
        """Classify and immediately persist exact 1h / 24h / 168h video limit on `aid` for ANY request mode."""
        if not aid:
            return None, None, False
        err_text = unicodedata.normalize("NFC", str(exc or ""))
        if _POOL_COOLING_ERR_RE.search(err_text) or _CREDIT_EXHAUSTED_RE.search(err_text):
            return None, None, False

        code: str | None = None
        if isinstance(exc, MuseVideoLimitError) and exc.limit_kind in VIDEO_LIMIT_CODES:
            code = exc.limit_kind
        else:
            lk, _ = detect_video_limit_text(err_text)
            if lk in VIDEO_LIMIT_CODES:
                code = lk
            elif isinstance(exc, app_mod.MuseQuotaExhaustedError):
                code = "LIMIT_REACHED"
        if code not in VIDEO_LIMIT_CODES:
            return None, None, False

        reset_at = app_mod.video_limit_reset_at(err_text)
        until_ts = None
        if reset_at:
            try:
                until_ts = int(datetime.fromisoformat(reset_at.replace("Z", "+00:00")).timestamp())
            except ValueError:
                until_ts = None
        now_ts = int(time.time())
        if code == "WEEKLY_VIDEO_LIMIT":
            min_weekly = now_ts + WEEKLY_VIDEO_COOLDOWN_SEC
            target_ts = max(until_ts, min_weekly) if until_ts else min_weekly
        elif code == "HOURLY_VIDEO_LIMIT":
            target_ts = until_ts if (until_ts and until_ts > now_ts) else (now_ts + HOURLY_VIDEO_COOLDOWN_SEC)
        else:
            target_ts = until_ts if (until_ts and until_ts > now_ts) else (now_ts + DAILY_VIDEO_COOLDOWN_SEC)
        sched = bool(getattr(exc, "scheduled_task", False)) or scheduled_task_detected(err_text)
        app_mod.store.record_video_limit(
            aid,
            code,
            target_ts,
            reset_known=bool(until_ts),
            scheduled_task=sched,
        )
        return code, reset_at, sched

    orig_record_generation_failure = app_mod._record_generation_failure

    def _compat_record_generation_failure(cur_acc: dict, exc: Exception, kind: str = "video") -> Exception:
        if kind == "video" and isinstance(cur_acc, dict) and cur_acc.get("id"):
            applied_code, _, _ = _record_account_video_limit_if_any(cur_acc["id"], exc)
            if applied_code:
                try:
                    app_mod.engine.reset_thread()
                except Exception:
                    pass
                return exc
        return orig_record_generation_failure(cur_acc, exc, kind=kind)

    app_mod._record_generation_failure = _compat_record_generation_failure

    # --- 3B. Strict single-attempt generation wrapper (pinned account_id / one_send) ---
    def _compat_run_generation_locked(
        prompt: str,
        kind: str,
        timeout: int,
        account_id: str | None = None,
        on_progress=None,
        reference_image: str | None = None,
        reference_images: list[str] | None = None,
        deadline=None,
        on_acquired=None,
        on_account=None,
        on_queue=None,
        on_error=None,
        queued=0.0,
        queue_timeout=None,
        stop_event: threading.Event | None = None,
        strict_account: bool = False,
        on_send=None,
    ) -> tuple[dict, str | None]:
        def cancelled() -> bool:
            return stop_event is not None and stop_event.is_set()

        if queue_timeout is None:
            queue_timeout = app_mod.QUEUE_POLICY.settings()["queue_timeout"]

        def lease(**kwargs):
            nonlocal queued, deadline
            remaining = max(0.001, queue_timeout - queued) if queue_timeout else None
            t0 = app_mod.time.monotonic()
            try:
                return app_mod.ACCOUNT_POOL.acquire(timeout=remaining, **kwargs)
            finally:
                waited = app_mod.time.monotonic() - t0
                queued += waited
                if deadline is not None:
                    deadline += waited
                app_mod._generation_callback(on_queue, queued)

        tried_ids: set[str] = set()
        cur_acc = lease(account_id=account_id, preferred_id=None, rotate=True, kind=kind)
        if deadline is None:
            deadline = app_mod.time.monotonic() + max(1, timeout)
        last_exc = None
        try:
            if on_acquired:
                on_acquired()
            attempt_limit, busy_used, quota_used, attempt, first_busy = 2, 0, 0, -1, None
            while True:
                attempt += 1
                if strict_account and attempt >= 1:
                    # Pinned / one_send caller (FlowKit) owns retry & account rotation exclusively.
                    break
                busy = isinstance(last_exc, app_mod.MuseServiceBusyError)
                quota_hit = isinstance(last_exc, app_mod.MuseQuotaExhaustedError)
                if busy:
                    first_busy = first_busy or last_exc
                if busy and busy_used < app_mod.BUSY_RETRIES:
                    busy_used += 1
                    attempt_limit += 1
                if quota_hit and not account_id and quota_used < app_mod.QUOTA_RETRIES:
                    quota_used += 1
                    attempt_limit += 1
                if attempt >= attempt_limit:
                    break
                if cancelled():
                    raise app_mod.MuseCancelledError("另一路并行生成已先出片，本路已取消")
                if isinstance(last_exc, app_mod.MuseModelRefusalError) or app_mod.time.monotonic() >= deadline:
                    if last_exc is not None:
                        break
                    raise app_mod.MuseGenerationError("生成时限已到（不含排队时间），已停止等待")
                if quota_hit and deadline - app_mod.time.monotonic() < 60:
                    break
                if busy:
                    if deadline - app_mod.time.monotonic() < app_mod.BUSY_RETRY_DELAY + app_mod.BUSY_RETRY_MIN_REMAINING:
                        break
                    if stop_event is not None:
                        if stop_event.wait(app_mod.BUSY_RETRY_DELAY):
                            raise app_mod.MuseCancelledError("另一路并行生成已先出片，本路已取消")
                    else:
                        app_mod.time.sleep(app_mod.BUSY_RETRY_DELAY)
                if attempt > 0:
                    old_id = cur_acc["id"] if cur_acc else None
                    if old_id:
                        if not busy:
                            tried_ids.add(old_id)
                        app_mod.ACCOUNT_POOL.release(old_id)
                    cur_acc = None
                    try:
                        alt = lease(
                            rotate=True,
                            force_rotate=True,
                            kind=kind,
                            extra_exclude=None if busy else tried_ids,
                        )
                    except (app_mod.MuseAuthError, app_mod.MuseGenerationError) as lease_err:
                        raise (
                            last_exc
                            if isinstance(last_exc, (app_mod.MuseQuotaExhaustedError, MuseVideoLimitError))
                            else (lease_err if isinstance(lease_err, app_mod.MuseQuotaExhaustedError) else last_exc)
                        )
                    cur_acc = alt
                    if not alt or (old_id and alt["id"] == old_id and not busy):
                        break
                app_mod._generation_callback(on_account, cur_acc["id"], attempt + 1)
                try:
                    app_mod._bind_account_proxy(cur_acc)
                    refreshed = app_mod._renew_and_persist(cur_acc["id"], wake_vm=True, force=(attempt > 0))
                    if refreshed:
                        cur_acc = refreshed
                    if getattr(app_mod.CFG, "transport", "auto") == "browser":
                        app_mod.engine.start()
                    remaining = deadline - app_mod.time.monotonic()
                    if remaining <= 0:
                        raise app_mod.MuseGenerationError("生成准备超时（不含排队时间），尚未发送本次提示词")
                    refs = list(reference_images or [])
                    engine_kwargs: dict = {}
                    ref_single = reference_image
                    if len(refs) == 1 and not ref_single:
                        ref_single = refs[0]
                    elif len(refs) > 1:
                        engine_kwargs["reference_images"] = refs
                    if stop_event is not None:
                        engine_kwargs["stop_event"] = stop_event

                    gen_sig = inspect.signature(app_mod.engine.generate)
                    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in gen_sig.parameters.values())
                    if strict_account and ("one_send" in gen_sig.parameters or has_var_kw):
                        engine_kwargs["one_send"] = True
                    if on_send is not None and ("on_send" in gen_sig.parameters or has_var_kw):
                        engine_kwargs["on_send"] = on_send

                    res = app_mod.engine.generate(
                        cur_acc["cookies"],
                        prompt,
                        expect=kind,
                        timeout=remaining,
                        expires=cur_acc.get("cookies_exp"),
                        account_id=cur_acc["id"],
                        on_progress=on_progress,
                        reference_image=ref_single,
                        **engine_kwargs,
                    )
                    if kind == "video":
                        verify_native_video_output(
                            app_mod.CFG.media_dir, res, model_refusal_cls=app_mod.MuseModelRefusalError
                        )
                    app_mod.store.mark(cur_acc["id"], True, "")
                    if kind == "video":
                        app_mod.store.record_video_success(cur_acc["id"])
                    app_mod._sync_cookies(cur_acc["id"])
                    return res, cur_acc["id"]
                except Exception as exc:  # noqa: BLE001
                    if cancelled():
                        raise app_mod.MuseCancelledError("另一路并行生成已先出片，本路已取消") from exc
                    if isinstance(exc, app_mod.MuseServiceBusyError):
                        app_mod._note_overload()
                    applied_limit = None
                    if kind == "video" and cur_acc and cur_acc.get("id"):
                        applied_limit, _, _ = _record_account_video_limit_if_any(cur_acc["id"], exc)
                    if applied_limit:
                        # Exact 1h / 24h / 168h video limit persisted immediately on cur_acc
                        # for both pinned (strict_account) and unpinned/auto-rotated requests.
                        if not strict_account:
                            try:
                                app_mod.engine.reset_thread()
                            except Exception:
                                pass
                        last_exc = exc
                    elif strict_account and isinstance(
                        exc, (app_mod.MuseQuotaExhaustedError, MuseVideoLimitError, MuseLocalSubstituteVideoError)
                    ):
                        last_exc = exc
                    elif strict_account and isinstance(exc, app_mod.MuseGenerationError) and not isinstance(
                        exc, (app_mod.MuseProxyError, app_mod.MuseAuthError)
                    ):
                        # Avoid upstream's 20m..2h timeout account penalty under strict FlowKit control.
                        clean_err = app_mod.engine._clean_model_text(str(exc), 180)
                        app_mod.store.mark(cur_acc["id"], True, f"任务异常: {clean_err}")
                        last_exc = exc
                    else:
                        last_exc = app_mod._record_generation_failure(cur_acc, exc, kind=kind)
                if on_error:
                    on_error(str(last_exc))
            if first_busy is not None and not isinstance(
                last_exc, (app_mod.MuseServiceBusyError, app_mod.MuseModelRefusalError, app_mod.MuseAuthError)
            ):
                raise first_busy
            raise last_exc
        finally:
            if cur_acc:
                app_mod.ACCOUNT_POOL.release(cur_acc.get("id"))
            app_mod.engine.close_current_page()
            if hasattr(app_mod.engine, "stop_if_idle"):
                app_mod.engine.stop_if_idle()
            app_mod._clear_account_proxy()
            app_mod._trim_memory()

    def _compat_run_generation(
        prompt: str,
        kind: str,
        timeout: int,
        account_id: str | None = None,
        on_progress=None,
        reference_image: str | None = None,
        reference_images: list[str] | None = None,
        on_acquired=None,
        on_account=None,
        on_queue=None,
        on_error=None,
        strict_account: bool = False,
        on_send=None,
    ) -> tuple[dict, str | None]:
        if not app_mod.store.has_live_account():
            raise app_mod.MuseGenerationError("没有可用的生成账号，请检查账号池")
        queue_timeout = app_mod.QUEUE_POLICY.settings()["queue_timeout"]
        t0 = app_mod.time.monotonic()
        acquired = app_mod.GEN_LOCK.acquire(timeout=queue_timeout or None)
        queued = app_mod.time.monotonic() - t0
        app_mod._generation_callback(on_queue, queued)
        if not acquired:
            raise app_mod.MuseGenerationError("排队时限已到，尚未开始生成；请稍后重试或调整独立排队时限")
        if (
            kind == "video"
            and not account_id
            and not strict_account
            and app_mod.VIDEO_HEDGE
            and app_mod._overload_recent()
            and app_mod._idle_account_count("video") >= 2
            and app_mod.GEN_LOCK.acquire(blocking=False)
        ):
            return app_mod._run_generation_hedged(
                prompt,
                kind,
                timeout,
                on_progress,
                reference_image,
                reference_images,
                on_acquired,
                on_account,
                on_queue,
                on_error,
                queued,
                queue_timeout,
            )
        try:
            return app_mod._run_generation_locked(
                prompt,
                kind,
                timeout,
                account_id,
                on_progress,
                reference_image,
                reference_images,
                on_acquired=on_acquired,
                on_account=on_account,
                on_queue=on_queue,
                on_error=on_error,
                queued=queued,
                queue_timeout=queue_timeout,
                strict_account=strict_account,
                on_send=on_send,
            )
        finally:
            app_mod.GEN_LOCK.release()

    app_mod._run_generation_locked = _compat_run_generation_locked
    app_mod._run_generation = _compat_run_generation

    # --- 3C. Video admission, Idempotency-Key, /admin/accounts, /admin/tasks/lookup, /video-limit/clear ---
    video_task_lock = threading.Lock()
    admit_executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="m2a-admit")
    app_mod.VIDEO_TASK_LOCK = video_task_lock
    app_mod.ADMIT_EXECUTOR = admit_executor

    def _video_task_response(task: dict) -> dict:
        return {
            "id": task["id"],
            "task_id": task["id"],
            "object": "video.task",
            "status": task["status"],
            "progress": task.get("progress", 10),
            "created_at": task["created_at"],
            "account_id": task.get("account_id"),
        }

    def _admit_video_task_sync(req, key_hash: str | None, request_hash: str):
        if key_hash:
            with video_task_lock:
                existing = app_mod.store.find_task_by_video_key(key_hash)
                if existing:
                    if existing.get("video_request_hash") != request_hash:
                        raise HTTPException(409, "Idempotency-Key reused with different request")
                    return existing, None, None, False
        if req.account_id:
            pinned = app_mod.store.get_account(req.account_id)
            if not pinned or not pinned.get("enabled", True) or not pinned.get("cookies"):
                raise HTTPException(409, "account_id not found, disabled or without cookies")

        ref_images = app_mod._prepare_reference_images(app_mod._video_references(req))
        kinds = app_mod._reference_kinds(ref_images)
        if (req.video_mode or "").strip().lower() in ("edit", "restyle", "编辑"):
            ref_images, kinds = app_mod.videos_first(ref_images, kinds)
        prompt = app_mod.build_video_prompt(req, kinds)

        with video_task_lock:
            if key_hash:
                existing = app_mod.store.find_task_by_video_key(key_hash)
                if existing:
                    if existing.get("video_request_hash") != request_hash:
                        raise HTTPException(409, "Idempotency-Key reused with different request")
                    return existing, None, None, False
            task = app_mod.store.create_task(
                "video",
                req.prompt,
                api_prompt=prompt,
                queue_elapsed=0.0,
                progress=10,
                account_id=req.account_id,
                one_send=bool(req.account_id or req.one_send),
                sent=False,
                video_request_key=key_hash,
                video_request_hash=request_hash,
            )
        return dict(task), ref_images, prompt, True

    VideoRequestCls = app_mod.VideoRequest
    auth_dep = app_mod.auth

    async def compat_create_video(
        req: VideoRequestCls,
        idempotency_key: str | None = Header(default=None),
        _=Depends(auth_dep),
    ):
        if not isinstance(idempotency_key, str):
            idempotency_key = None
        if idempotency_key and len(idempotency_key) > 256:
            raise HTTPException(400, "Idempotency-Key too long")
        key_hash = hashlib.sha256(idempotency_key.encode()).hexdigest() if idempotency_key else None
        request_hash = hashlib.sha256(
            json.dumps(req.model_dump(), sort_keys=True, ensure_ascii=False, default=str).encode()
        ).hexdigest()

        loop = asyncio.get_running_loop()
        task, ref_images, prompt, is_new = await loop.run_in_executor(
            admit_executor, _admit_video_task_sync, req, key_hash, request_hash
        )
        if not is_new:
            return _video_task_response(task)

        timeout = req.timeout or app_mod.CFG.video_timeout
        tid = task["id"]
        strict = bool(req.account_id or req.one_send)

        def worker():
            timing = app_mod.TaskTiming(app_mod.store, tid)
            sent = [False]
            used_acc = [req.account_id]

            def _on_acquired():
                timing.acquired()
                app_mod.store.update_task(tid, progress=15)

            def _on_account(aid, *_extra):
                if aid:
                    used_acc[0] = aid
                timing.account(aid, *_extra)

            def _on_send():
                if not sent[0]:
                    sent[0] = True
                    app_mod.store.update_task(tid, sent=True)

            try:
                app_mod.engine._ensure_local().task_id = tid

                def prog_cb(p):
                    app_mod.store.update_task(tid, progress=p)

                res, acc_id = app_mod._run_generation(
                    prompt,
                    "video",
                    timeout,
                    account_id=req.account_id,
                    on_progress=prog_cb,
                    reference_images=ref_images,
                    on_acquired=_on_acquired,
                    on_account=_on_account,
                    on_queue=timing.queued,
                    on_error=timing.error,
                    strict_account=strict,
                    on_send=_on_send,
                )
                app_mod.store.clear_video_limit(acc_id or used_acc[0])
                vurl = app_mod.media_url(res["filename"])
                app_mod.store.update_task(
                    tid,
                    status="completed",
                    progress=100,
                    account=acc_id,
                    account_id=acc_id or req.account_id,
                    sent=True,
                    **timing.finish(),
                    url=vurl,
                    video={"url": vurl},
                    result={
                        "url": vurl,
                        "filename": res["filename"],
                        "bytes": res["size"],
                        "kind": res["kind"],
                    },
                )
            except Exception as exc:  # noqa: BLE001
                if getattr(exc, "flowkit_sent", None) is True and not sent[0]:
                    sent[0] = True
                code = app_mod.video_error_code(exc, sent[0])
                err_text = str(exc)
                reset_at = app_mod.video_limit_reset_at(err_text) if code in VIDEO_LIMIT_CODES else None
                sched = (
                    bool(getattr(exc, "scheduled_task", False))
                    or scheduled_task_detected(err_text)
                ) if sent[0] else False
                if code in VIDEO_LIMIT_CODES and used_acc[0] and sent[0]:
                    _record_account_video_limit_if_any(used_acc[0], exc)
                app_mod.store.update_task(
                    tid,
                    status="failed",
                    sent=sent[0],
                    account=used_acc[0],
                    **({"account_id": used_acc[0]} if used_acc[0] else {}),
                    **timing.finish(),
                    error=err_text,
                    error_code=code,
                    **({"video_limit_reset_at": reset_at} if reset_at else {}),
                    **({"scheduled_task": True} if sched else {}),
                    error_class=type(exc).__name__,
                )
            finally:
                app_mod.engine._ensure_local().task_id = None

        app_mod._spawn_task_thread(worker)
        return _video_task_response(app_mod.store.get_task(tid) or task)

    def compat_list_accounts(_=Depends(auth_dep)):
        with app_mod.ACCOUNT_POOL.cond:
            busy = set(app_mod.ACCOUNT_POOL.busy_accounts)
        accounts = app_mod.store.list_accounts()
        for account in accounts:
            account["busy"] = account.get("id") in busy
        return {"accounts": accounts, "stats": app_mod.store.stats()}

    def compat_lookup_admin_tasks(req: TaskLookupRequest, _=Depends(auth_dep)):
        keys = [k.strip() for k in req.video_request_keys if isinstance(k, str) and 0 < len(k.strip()) <= 128]
        return {"found": app_mod.store.lookup_video_tasks(keys)}

    async def compat_clear_video_limit(aid: str, _=Depends(auth_dep)):
        if not app_mod.store.get_account(aid):
            raise HTTPException(404, "账号不存在")
        app_mod.store.clear_video_limit(aid)
        return {"ok": True, "id": aid}

    # Replace conflicting upstream routes cleanly without duplicate route ambiguity
    replaced = {
        ("POST", "/v1/videos"),
        ("POST", "/v1/videos/generations"),
        ("GET", "/admin/accounts"),
        ("POST", "/admin/accounts/{aid}/clear-cooldown"),
    }
    app_mod.app.router.routes = [
        rt
        for rt in app_mod.app.router.routes
        if not any((m, getattr(rt, "path", None)) in replaced for m in (getattr(rt, "methods", None) or ()))
    ]

    app_mod.app.post("/v1/videos")(compat_create_video)
    app_mod.app.post("/v1/videos/generations")(compat_create_video)
    app_mod.app.get("/admin/accounts")(compat_list_accounts)
    app_mod.app.post("/admin/tasks/lookup")(compat_lookup_admin_tasks)
    app_mod.app.post("/admin/accounts/{aid}/video-limit/clear")(compat_clear_video_limit)
    app_mod.app.post("/admin/accounts/{aid}/clear-cooldown")(compat_clear_video_limit)

    app_mod.create_video = compat_create_video
    app_mod.list_accounts = compat_list_accounts
    app_mod.lookup_admin_tasks = compat_lookup_admin_tasks
    app_mod.clear_account_cooldown = compat_clear_video_limit

    # --- 3E. Startup & Shutdown hooks (NOT_SENT vs INTERRUPTED + Windows AcceptEx + DB close) ---
    orig_startup = app_mod._startup
    orig_shutdown = app_mod._shutdown

    async def compat_startup():
        install_windows_proactor_accept_guard(asyncio.get_running_loop())
        # Pre-classify interrupted tasks before orig_startup marks them generic failed
        pre_sent: dict[str, bool | None] = {}
        for task in list(app_mod.store.tasks.values()):
            if task.get("kind") in ("image", "video") and task.get("status") in ("queued", "processing"):
                pre_sent[task["id"]] = task.get("sent")
        await orig_startup()
        for tid, was_sent in pre_sent.items():
            code = "NOT_SENT" if was_sent is False else "INTERRUPTED"
            app_mod.store.update_task(tid, error_code=code)

    def compat_shutdown():
        try:
            orig_shutdown()
        finally:
            if hasattr(app_mod.store, "close"):
                app_mod.store.close()

    app_mod.app.router.on_startup = [
        compat_startup if fn is orig_startup else fn for fn in app_mod.app.router.on_startup
    ]
    app_mod.app.router.on_shutdown = [
        compat_shutdown if fn is orig_shutdown else fn for fn in app_mod.app.router.on_shutdown
    ]
    app_mod._startup = compat_startup
    app_mod._shutdown = compat_shutdown
