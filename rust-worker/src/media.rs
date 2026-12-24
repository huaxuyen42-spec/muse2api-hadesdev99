//! Media candidate extraction and assistant text classification (quota, busy, pending, refusal).

use std::collections::HashSet;
use std::sync::OnceLock;

use regex::Regex;
use serde_json::Value;

pub const VIDEO_EXTS: &[&str] = &[".mp4", ".webm", ".mov"];
pub const IMAGE_EXTS: &[&str] = &[".webp", ".png", ".jpg", ".jpeg", ".gif"];

#[derive(Clone, Debug)]
pub struct Candidate {
    pub path: String,
    pub mime: String,
    pub w: u32,
    pub h: u32,
}

fn ws_path_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?:sandbox://|https?://[^\s)"']+/(?:media|fs)/raw/)?workspace/[^\s)"'>]+"#).unwrap()
    })
}

pub fn local_video_tool_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:\bffmpeg\b[\s\S]{0,240}?(?:zoompan|xfade|-vf\b|-loop\b|libx264|\.mp4\b|\.webm\b|\.mov\b)|\bmoviepy\b|\bcv2\.VideoWriter\b)"
        ).unwrap()
    })
}

pub fn detect_local_video_tool_event(evn: &str, pl: &Value) -> Option<String> {
    if evn.is_empty()
        || matches!(
            evn,
            "message.user"
                | "message.assistant"
                | "delta.text_append"
                | "delta.message_done"
                | "delta.presentation"
                | "agent.status"
                | "task.status"
        )
    {
        return None;
    }
    let raw = pl.to_string();
    local_video_tool_re().find(&raw).map(|m| {
        let snippet: String = m.as_str().chars().take(160).collect();
        format!("{evn}: {snippet}")
    })
}

pub fn builtin_prompt_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)内置通道|built[-\s]?in\s+(?:video|channel)").unwrap())
}

fn negated_quota_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:\b(?:không\s+phải|chứ\s+không\s+phải|khác(?:\s+với)?)\s+(?:(?:do|lỗi|vì|bởi|mã\s+lỗi)\s+){0,2}(?:(?:hệ\s+thống\s+(?:tạo|sinh|dựng)\s+video\s+)?(?:đã\s+)?(?:chạm|đạt|hết|vượt)\s+)?(?:giới\s+hạn|hạn\s+mức)\s+[^.!\n]{0,85}?(?:7\s*ngày|bảy\s*ngày|tuần|24\s*giờ|24h|ngày|(?:1\s*)?giờ)|\bnot\s+(?:due\s+to|because\s+of|a|an|the)\s+[^.,;—–!?\n]{0,55}?(?:weekly|7[- ]day|daily|24[- ]?h(?:our)?|hourly|1[- ]?h(?:our)?|(?:past|last)\s+hour)\s+(?:video\s+)?(?:generation\s+)?(?:limit|quota)|(?:不是|并非|不同于)(?:因为)?[^，,。；;!?\n]{0,30}?(?:每周|每週|本周|本週|7\s*天|七天|每日|24\s*小时|每小时|每小時|(?:过去|最近|近)?\s*(?:1|一)\s*(?:个)?小时|1\s*小时|一小时)(?:的)?(?:视频|影片)?(?:生成)?(?:次数|额度|限额|上限|配额))"
        ).unwrap()
    })
}

fn negated_region_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:\b(?:không\s+phải|chứ\s+không\s+phải|khác(?:\s+với)?)\s+(?:(?:do|lỗi|vì|bởi|mã\s+lỗi)\s+){0,2}[^.,;—–!?\n]{0,60}?(?:quốc\s+gia|khu\s+vực)|\bnot\s+(?:(?:due\s+to|because\s+of)\s+[^.,;—–!?\n]{0,45}?\b(?:country|region)\b|(?:a|an|the)\s+(?:country(?:\s*(?:/|or)\s*region)?|region)\s+(?:issue|error|restriction|limit|block))|(?:不是|并非|不同于)(?:因为)?[^，,。；;!?\n]{0,30}?(?:国家\s*(?:/|或|与|及)?\s*地区|国家|地区)(?:限制|不支持|不可用|问题))"
        ).unwrap()
    })
}

pub fn quota_exhausted_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:(?:滚动\s*24\s*小时|近\s*7\s*天|7\s*天内?|本周|每周|每小时|每小時|(?:过去|最近|近)\s*(?:1|一)\s*(?:个)?小时|1\s*小时|一小时|60\s*分钟)[^。！？!?\n]{0,40}(?:已耗尽|耗尽|已用完|用完|用尽|已?达到?上限|上限|已满|不足|限额|耗尽周期|同一额度周期|没法|无法|不能|没能|恢复后|已达|受限|拦截|限制|阻止)|(?:视频|内置视频|图片|媒体|生成)?(?:通道|额度|配额|限额|积分)[^。！？!?\n]{0,24}(?:已耗尽|已用完|用尽|已?达到?上限|已满|不足|仍在耗尽周期)|额度恢复后(?:再|自动)?(?:生成|交付|重试|处理)|(?:今日|今天|24\s*小时|每日|每天|近\s*7\s*天|7\s*天|本周|每周|每小时|1\s*小时)[^。！？!?\n]{0,18}(?:额度|配额|次数|限额)[^。！？!?\n]{0,14}(?:耗尽|用完|已?达到?上限|上限|已满|不足|已达)|返回了?限额|仍在耗尽周期|仍在同一额度周期|没有重复探额度|不再重复探额度|(?:rolling\s*24[\s-]*h(?:our)?|daily|24[\s-]*h(?:our)?|7[\s-]*days?|last\s*7\s*days?|weekly|hourly|rolling\s*1[\s-]*h(?:our)?|1[\s-]*h(?:our)?|60[\s-]*minute)\s*(?:video\s*)?(?:generation\s*)?(?:quota|limit|allowance|credits?)\s*(?:is\s*|has\s*been\s*)?(?:exhausted|reached|used\s*up|exceeded|depleted)|(?:reached|hit|exceeded)\s+(?:(?:your|the|its)\s+)?(?:weekly|7[\s-]*day|daily|rolling\s*24[\s-]*h(?:our)?|24[\s-]*h(?:our)?|hourly|rolling\s*1[\s-]*h(?:our)?|1[\s-]*h(?:our)?|60[\s-]*minute)\s+(?:video\s+(?:generation\s+)?|budget\s+)?(?:limit|quota)|(?:video\s*)?(?:generation\s*)?(?:system\s*)?(?:quota|limit|allowance)\s*(?:for\s*the\s*)?(?:last\s*7\s*days?|past\s*7\s*days?|last\s*week|past\s*week|past\s*24\s*hours?|(?:last|past)\s*(?:1\s*)?hour)\s*(?:is\s*|has\s*been\s*)?(?:exhausted|reached|used\s*up|exceeded|depleted|full)|quota\s*(?:is\s*|has\s*been\s*)?(?:exhausted|exceeded|reached|depleted|used\s*up)|out\s*of\s*(?:credits?|quota)|\blimit\s*(?:has\s*been\s*)?reached\b|\b(?:chạm|đạt|hết|vượt|đầy|(?:(?:đang|vẫn(?:\s+đang)?|tạm|bị)\s+)?chặn(?:\s+(?:theo|bởi|do|vì))?)\s+(?:(?:đến|mức|ngưỡng)\s+)?(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\b|\b(?:(?:hệ\s+thống|tính\s+năng|dịch\s+vụ|công\s+cụ|lượt|yêu\s+cầu)\s+)?(?:(?:tạo|sinh|dựng)\s+video|video)\s+(?:hiện\s+|vừa\s+)?(?:đã\s+|đang\s+|vẫn\s+(?:đã\s+|đang\s+)?)?(?:chạm|đạt|hết|vượt|đầy|bị(?:\s+chặn(?:\s+(?:bởi|do))?)?)\s+(?:(?:đến|mức|ngưỡng)\s+)?(?:giới\s+hạn|hạn\s+mức)\b|\b(?:giới\s+hạn|hạn\s+mức)\s+(?:(?:tạo|sinh|dựng)\s+)?video\s+[^.!\n]{0,40}?(?:chưa\s+(?:được\s+)?mở|đã\s+hết|đang\s+bị\s+chặn))"
        ).unwrap()
    })
}

fn pending_neg_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:未|没(?:有)?|无法|不能|未能)[^。！？!?\n]{0,16}(?:生成|制作|提供|完成)|(?:生成|制作|渲染|处理)[^。！？!?\n]{0,12}(?:失败|未成功)|生成(?:了)?(?:提示词|文案|脚本|大纲|清单|列表)|[？?]\s*$|\b(?:not|never|hasn['’]t|wasn['’]t|isn['’]t)\s+(?:(?:be|been|successfully)\s+){0,3}(?:generated|created|completed|ready)|\b(?:no|without)\s+(?:video|clip|image|picture|animation)\b[^.\n]{0,60}\b(?:generated|created|ready)|\b(?:failed|cannot|can['’]t|could not|couldn['’]t|unable to)\b[^.\n]{0,60}\b(?:generat(?:e|ed|ing)|creat(?:e|ed|ing)|render|provide|video|image)\b|\b(?:video|image|render|upload)\b[^.\n]{0,32}\bfailed\b"
        ).unwrap()
    })
}

fn pending_pos_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\.(?:webp|png|jpe?g|mp4|webm)|imagine_media|deliverable|generated\s+.*image|verified\s+generated|artifact|(?:开始|正在|已在|正在为你|已提交|已经开始|直接)(?:为你)?(?:生成|制作|渲染|处理)|(?:已(?:按|以|用|收到)|正在(?:按|以|用|为)|我(?:来|直接)?(?:按|以|用)|按这张)[^。！？!?\n]{0,48}(?:生成|制作|渲染)|(?:生成|渲染|制作)完成后(?:我会|将|直接)?(?:发|发送|传|提供|交付)|(?:start(?:ed|ing)?|working\s+on|generating|rendering)\s+(?:your\s+|the\s+)?(?:video|clip|image|animation)|(?:i['’]?ll|will)\s+(?:send|post|share|deliver)\s+(?:the\s+)?(?:finished\s+|final\s+)?(?:video|clip|image)|^(?:已(?:经)?(?:成功)?生成|生成好了|生成完毕|已完成|做好了)(?:[，。！\s]|$)|(?:视频|影片|短片|图片|图像)[^。！？!?\n]{0,40}(?:已(?:经)?(?:成功)?生成|生成(?:成功|好了|完毕|完成)|已(?:经)?完成|做好了)|(?:已(?:经)?(?:成功)?生成|生成好了|生成完毕|已完成|做好了)[^。！？!?\n]{0,32}(?:视频|影片|短片|图片|图像)|\b(?:video|clip|image|picture|animation)\b[^.\n]{0,60}\b(?:generated|created|rendered|completed|ready)\b|\b(?:generated|created|rendered|completed)\b[^.\n]{0,32}\b(?:video|clip|image|picture|animation)\b"
        ).unwrap()
    })
}

fn service_busy_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:\b50[234]\b|过载|超载|繁忙|拥挤|(?:服务|接口|后端|那边)[^。！？!?\n]{0,12}(?:暂时)?(?:不可用|无法使用|出错|返回(?:了)?(?:错误|不可用))|暂时不可用|暂不可用|\boverload(?:ed)?\b|\btemporarily unavailable\b|\bservice unavailable\b|\b(?:service|server|backend)\b[^.\n]{0,40}\b(?:unavailable|down|busy|error)\b)"
        ).unwrap()
    })
}

fn service_busy_excl_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)国家|地区|country|region|违规|政策|policy|安全|safety|不允许|not allowed|额度|积分|credits?\b|quota|上限|limit reached").unwrap()
    })
}

fn refusal_video_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:^(?:没生成成|视频没生成成功|视频未生成成功|视频生成失败)[^\n]{0,240}(?:国家|地区|country|region)[^\n]{0,160}(?:不支持|不可用|无法|not available|unavailable|not supported)|^(?:could not|couldn't|cannot|can't|unable to)[^\n]{0,120}video[^\n]{0,160}(?:country|region|not available|unavailable|not supported)|(?:当前|您(?:当前)?|所在|该|本|此)(?:账号)?(?:所在)?(?:的)?(?:国家\s*(?:/|或|与|及)?\s*地区|国家|地区)[^。！？!?\n]{0,18}?(?:暂不|不|未|无法)(?:支持|可用|开放|提供)[^。！？!?\n]{0,16}?(?:视频(?:生成)?|影片)?|(?:视频|影片)(?:生成|服务|功能)?(?:在)?[^。！？!?\n]{0,16}?(?:国家\s*(?:/|或|与|及)?\s*地区|国家|地区)[^。！？!?\n]{0,12}?(?:暂不|不|未|无法)(?:支持|可用|开放|提供)|(?:video\s+generation|generating\s+videos?|creating\s+videos?|(?:that|this)\s+(?:video|feature)|it)\s+(?:is\s+not|isn['’ʼ]?t|not|currently\s+not)\s+(?:currently\s+)?(?:available|supported)\s+(?:for\s+(?:your|this)\s+account\s+)?in\s+(?:your|this|the\s+current)\s+(?:country(?:\s*(?:/|or)\s*region)?|region)\b|\bnot\s+(?:available|supported)\s+in\s+your\s+(?:country(?:\s*(?:/|or)\s*region)?|region)\b|(?:tính\s+năng\s+)?(?:(?:tạo|sinh|dựng)\s+video|video\s+generation)\s+(?:hiện\s+)?(?:tạm\s+thời\s+)?(?:vẫn\s+)?(?:chưa\s+|không\s+)(?:khả\s+dụng|(?:được\s+)?hỗ\s+trợ|mở)\s+(?:(?:cho|với|đối\s+với)\s+tài\s+khoản(?:\s+này)?\s+)?(?:ở|tại|cho|với|trong)\s+(?:quốc\s+gia\s*/\s*khu\s+vực|quốc\s+gia(?:\s+(?:hoặc|hay)\s+khu\s+vực)?|khu\s+vực))"
        ).unwrap()
    })
}

fn refusal_image_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)^(?:图片没生成成功|图片未生成成功|图片生成失败|无法生成图片|(?:could not|couldn't|cannot|can't|unable to)[^\n]{0,120}image)").unwrap()
    })
}

fn hatch_widget_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\[\[hatch_widget:[^\]]*\]\]|\[\[hatch_widge.*$").unwrap())
}

pub fn clean_text(s: &str, max_chars: usize) -> String {
    let stripped = hatch_widget_re().replace_all(s, " ");
    let joined: String = stripped.split_whitespace().collect::<Vec<_>>().join(" ");
    joined.chars().take(max_chars).collect()
}

pub fn is_quota_exhausted(text: &str) -> bool {
    let clean = clean_text(text, 2000);
    if clean.is_empty() {
        return false;
    }
    let probe = negated_quota_re().replace_all(&clean, " ");
    quota_exhausted_re().is_match(&probe)
}

pub fn is_media_status_pending(text: &str) -> bool {
    if is_quota_exhausted(text) || pending_neg_re().is_match(text) {
        return false;
    }
    pending_pos_re().is_match(text)
}

pub fn is_service_busy(text: &str) -> bool {
    let clean = clean_text(text, 2000);
    if clean.is_empty() || service_busy_excl_re().is_match(&clean) {
        return false;
    }
    service_busy_re().is_match(&clean)
}

pub fn media_refusal_text(text: &str, expect: &str) -> Option<String> {
    let re = if expect == "video" { refusal_video_re() } else { refusal_image_re() };
    for line in text.lines().rev() {
        let clean = clean_text(line, 600);
        if clean.is_empty() {
            continue;
        }
        let probe = if expect == "video" {
            negated_region_re().replace_all(&clean, " ").into_owned()
        } else {
            clean.clone()
        };
        if re.is_match(&probe) {
            return Some(clean);
        }
    }
    None
}

pub fn normalize_workspace_path(raw: &str) -> String {
    let mut s = raw.trim();
    if s.is_empty() {
        return String::new();
    }
    if let Some(rest) = s.strip_prefix("sandbox://") {
        s = rest;
    } else if let Some((_, rest)) = s.split_once("/media/raw/") {
        s = rest;
    } else if let Some((_, rest)) = s.split_once("/fs/raw/") {
        s = rest;
    }
    if let Some((before, _)) = s.split_once('?') {
        s = before;
    }
    let s = s.trim_start_matches('/');
    if s.starts_with("workspace/") {
        s.to_string()
    } else {
        String::new()
    }
}

pub fn pick_ext(mime: &str, path: &str, expect: &str) -> &'static str {
    let m = mime.to_ascii_lowercase();
    for (k, ext) in [
        ("mp4", ".mp4"),
        ("webm", ".webm"),
        ("png", ".png"),
        ("jpeg", ".jpg"),
        ("jpg", ".jpg"),
        ("webp", ".webp"),
        ("gif", ".gif"),
    ] {
        if m.contains(k) {
            return ext;
        }
    }
    let lp = path.to_ascii_lowercase();
    for ext in [".mp4", ".webm", ".png", ".jpg", ".webp"] {
        if lp.contains(ext) {
            return ext;
        }
    }
    if expect == "video" { ".mp4" } else { ".png" }
}

pub fn extract_done_text(pl: &Value) -> String {
    if let Some(msgs) = pl.get("transcript").and_then(|t| t.get("messages")).and_then(|m| m.as_array()) {
        let mut parts = Vec::new();
        for m in msgs {
            if let Some(arr) = m.get("content").and_then(|c| c.as_array()) {
                for c in arr {
                    if c.get("type").and_then(|t| t.as_str()) == Some("text") {
                        if let Some(t) = c.get("text").and_then(|t| t.as_str()) {
                            parts.push(t);
                        }
                    }
                }
            }
        }
        if !parts.is_empty() {
            return parts.concat().trim().to_string();
        }
    }
    pl.get("display_text")
        .or_else(|| pl.get("content"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string()
}

pub fn extract_candidates(events: &[Value], expect: &str) -> Vec<Candidate> {
    let wanted = if expect == "video" { VIDEO_EXTS } else { IMAGE_EXTS };
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    fn add_cand(
        raw: &str,
        mime: &str,
        w: u32,
        h: u32,
        expect: &str,
        wanted: &[&str],
        seen: &mut HashSet<String>,
        out: &mut Vec<Candidate>,
    ) {
        let norm = normalize_workspace_path(raw);
        if norm.is_empty() || seen.contains(&norm) {
            return;
        }
        let low = norm.to_ascii_lowercase();
        if low.starts_with("workspace/user/media_library/") || low.starts_with("workspace/user/files/") {
            return;
        }
        let ext_ok = wanted.iter().any(|e| low.ends_with(e));
        let mime_ok = if expect == "video" {
            mime.to_ascii_lowercase().starts_with("video/")
        } else {
            mime.to_ascii_lowercase().starts_with("image/")
        };
        if expect == "video" {
            if (!ext_ok && !mime_ok) || IMAGE_EXTS.iter().any(|e| low.ends_with(e)) {
                return;
            }
        } else if (!ext_ok && !mime_ok) || VIDEO_EXTS.iter().any(|e| low.ends_with(e)) {
            return;
        }
        seen.insert(norm.clone());
        out.push(Candidate {
            path: norm,
            mime: mime.to_string(),
            w,
            h,
        });
    }

    fn walk(
        obj: &Value,
        fb_mime: &str,
        expect: &str,
        wanted: &[&str],
        seen: &mut HashSet<String>,
        out: &mut Vec<Candidate>,
    ) {
        match obj {
            Value::Object(map) => {
                let mime = map
                    .get("mime")
                    .or_else(|| map.get("mime_type"))
                    .or_else(|| map.get("content_type"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(fb_mime);
                let w = map.get("width").or_else(|| map.get("w")).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                let h = map.get("height").or_else(|| map.get("h")).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                let mut has_primary = false;
                for k in ["path", "workspace_path", "file_path", "video_path", "src", "url"] {
                    if let Some(s) = map.get(k).and_then(|v| v.as_str()) {
                        let before = out.len();
                        add_cand(s, mime, w, h, expect, wanted, seen, out);
                        if out.len() > before {
                            has_primary = true;
                        }
                    }
                }
                if let Some(Value::Object(vars)) = map.get("variants") {
                    for (vk, vv) in vars {
                        let vkl = vk.to_ascii_lowercase();
                        if has_primary && matches!(vkl.as_str(), "thumbnail" | "preview" | "poster") {
                            continue;
                        }
                        if let Some(s) = vv.as_str() {
                            add_cand(s, mime, w, h, expect, wanted, seen, out);
                        }
                    }
                }
                for (k, v) in map {
                    if matches!(k.as_str(), "poster" | "poster_url" | "thumbnail" | "thumbnail_url" | "preview" | "variants") {
                        continue;
                    }
                    if expect == "image" && matches!(k.as_str(), "video" | "videos") {
                        continue;
                    }
                    if expect == "video" && matches!(k.as_str(), "image" | "images") {
                        continue;
                    }
                    match v {
                        Value::Object(_) | Value::Array(_) => walk(v, mime, expect, wanted, seen, out),
                        Value::String(s) if s.contains("workspace/") => {
                            for m in ws_path_re().find_iter(s) {
                                add_cand(m.as_str(), mime, w, h, expect, wanted, seen, out);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Value::Array(arr) => {
                for it in arr {
                    walk(it, fb_mime, expect, wanted, seen, out);
                }
            }
            Value::String(s) if s.contains("workspace/") => {
                for m in ws_path_re().find_iter(s) {
                    add_cand(m.as_str(), fb_mime, 0, 0, expect, wanted, seen, out);
                }
            }
            _ => {}
        }
    }

    for ev in events {
        let ename = ev.get("event_name").and_then(|v| v.as_str()).unwrap_or("");
        if ename != "delta.presentation" && ename != "message.assistant" {
            continue;
        }
        let pl = ev.get("payload").unwrap_or(&Value::Null);
        if ename == "delta.presentation" {
            if let Some(data) = pl.get("data") {
                walk(data, "", expect, wanted, &mut seen, &mut out);
            }
            for k in ["video_path", "image_path", "path", "fallback_text"] {
                if let Some(s) = pl.get(k).and_then(|v| v.as_str()) {
                    if s.contains("workspace/") {
                        walk(&Value::String(s.to_string()), "", expect, wanted, &mut seen, &mut out);
                    }
                }
            }
        } else {
            let txt = ev
                .get("display_text")
                .or_else(|| pl.get("display_text"))
                .or_else(|| pl.get("content"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if txt.contains("workspace/") {
                walk(&Value::String(txt.to_string()), "", expect, wanted, &mut seen, &mut out);
            }
            if let Some(arr) = ev.get("resources").or_else(|| pl.get("resources")).and_then(|v| v.as_array()) {
                for r in arr {
                    walk(r, "", expect, wanted, &mut seen, &mut out);
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_quota_pending_and_candidates() {
        assert!(is_quota_exhausted("这条仍未生成成功：近 7 天的视频额度已达上限"));
        assert!(is_quota_exhausted("Your video limit for the last 7 days has been reached."));
        assert!(is_media_status_pending("已按你刚上传的这张图作为第一帧，开始生成了，生成完成后我会直接把成品视频发到这里。"));
        assert!(is_media_status_pending("全新文生视频收到，我直接按 16:9、严格 5 秒生成夜晚日式拉面店的成品视频，不参考任何历史图片。"));
        assert!(is_media_status_pending("已按纯文本 brief 生成，不参考任何历史图片。"));
        assert!(is_media_status_pending("正在按本次上传图片为严格起始帧生成：16:9 横屏、严格 5 秒"));
        assert!(is_media_status_pending("已收到，正在以本次上传图片为第一帧生成 5 秒 16:9 图生视频。"));
        assert_eq!(clean_text("hello [[hatch_widget:abc]] world [[hatch_widge", 100), "hello world");
        assert!(!is_media_status_pending("已按你上传的那张图作为第一帧生成提示词。"));
        assert!(!is_media_status_pending("是否已按你上传的那张图作为第一帧生成？"));
        assert!(!is_media_status_pending("近 7 天的视频额度已达上限"));

        let evs = vec![json!({
            "event_name": "delta.presentation",
            "payload": {
                "data": {
                    "images": [{"path": "sandbox://workspace/imagine_media/a.webp", "mime": "image/webp", "width": 2048, "height": 1152}],
                    "videos": [{"path": "sandbox://workspace/imagine_media/v.mp4", "poster": "sandbox://workspace/imagine_media/p.jpg", "mime": "video/mp4"}]
                }
            }
        })];
        let imgs = extract_candidates(&evs, "image");
        assert_eq!(imgs.len(), 1);
        assert_eq!(imgs[0].path, "workspace/imagine_media/a.webp");
        let vids = extract_candidates(&evs, "video");
        assert_eq!(vids.len(), 1);
        assert_eq!(vids[0].path, "workspace/imagine_media/v.mp4");

        // Multilingual VI/EN/ZH limits & Live Test 1 mid-sentence region refusal
        assert!(is_quota_exhausted("Hệ thống tạo video đã hết giới hạn trong 7 ngày gần nhất."));
        assert!(is_quota_exhausted("đã chạm giới hạn tạo video trong giờ qua"));
        assert!(is_quota_exhausted("过去 1 小时的视频生成次数已达上限"));
        assert!(!is_quota_exhausted("Không thể tạo video do xung đột kịch bản, chứ không phải do hết giới hạn tạo video 7 ngày."));
        assert!(media_refusal_text(
            "明白，仅本次使用内置通道，不改用本地方式。但本次内置通道已经实际尝试过，并因当前国家或地区不支持视频生成而失败，所以这次无法通过内置通道交付视频。",
            "video"
        ).is_some());
        assert!(media_refusal_text("Tính năng tạo video hiện chưa khả dụng ở quốc gia/khu vực hiện tại.", "video").is_some());
    }
}

