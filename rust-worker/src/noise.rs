//! Async Noise_XX_25519_AESGCM_SHA256 WebSocket client over direct, HTTP CONNECT, or SOCKS5 proxy.

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use rand::RngCore;
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;
use tokio_socks::tcp::Socks5Stream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{client_async, WebSocketStream};
use url::Url;
use uuid::Uuid;

use crate::proto::{
    decode_service_response, encode_http_request, encode_reset, encode_transport_frames, pb_bytes,
    pb_parse, ServiceEvent, ServiceEventKind, WireVal,
};

const NOISE_PARAMS: &str = "Noise_XX_25519_AESGCM_SHA256";
const CONN_IDLE_TTL: Duration = Duration::from_secs(180);
const POOL_SHARDS: usize = 64;
const CONN_POOL_MAX_PER_SHARD: usize = 256;
const POOL_PRUNE_INTERVAL: Duration = Duration::from_secs(10);
const MAX_NOISE_BUF: usize = 65535;

#[derive(Clone, Debug, serde::Deserialize)]
pub struct ProxyConfig {
    pub server: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
}

#[derive(Clone, Debug, serde::Deserialize)]
pub struct NoiseCreds {
    pub vm_id: String,
    pub token: String,
    #[serde(default)]
    pub notary_token: String,
}

pub enum WsIo {
    Tls(Box<TlsStream<TcpStream>>),
    Plain(TcpStream),
}

impl AsyncRead for WsIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            WsIo::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            WsIo::Plain(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WsIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            WsIo::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            WsIo::Plain(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            WsIo::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            WsIo::Plain(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            WsIo::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            WsIo::Plain(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub struct NoiseConn {
    ws: WebSocketStream<WsIo>,
    noise: snow::TransportState,
    stream_id: u64,
    assemblies: HashMap<u64, (usize, HashMap<usize, Vec<u8>>)>,
    pub reused: bool,
    last_used: Instant,
}

struct PoolShard {
    map: HashMap<(String, String), NoiseConn>,
    last_prune: Instant,
}

impl PoolShard {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            last_prune: Instant::now(),
        }
    }

    fn prune_if_due(&mut self, now: Instant, force: bool) {
        if force || now.duration_since(self.last_prune) >= POOL_PRUNE_INTERVAL {
            self.map
                .retain(|_, c| now.duration_since(c.last_used) < CONN_IDLE_TTL);
            self.last_prune = now;
        }
    }
}

pub struct NoisePool {
    shards: Vec<Mutex<PoolShard>>,
    tls: Arc<TlsConnector>,
}

fn shard_index(account_id: &str) -> usize {
    let mut h: u64 = 14695981039346656037;
    for b in account_id.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(1099511628211);
    }
    (h as usize) & (POOL_SHARDS - 1)
}

fn pool_key(account_id: &str, proxy: Option<&ProxyConfig>) -> (String, String) {
    let proxy_id = match proxy {
        Some(p) => {
            let mut hasher = Sha256::new();
            hasher.update(p.server.as_bytes());
            hasher.update(b"\0");
            hasher.update(p.username.as_bytes());
            hasher.update(b"\0");
            hasher.update(p.password.as_bytes());
            format!("{:x}", hasher.finalize())
        }
        None => String::new(),
    };
    (account_id.to_string(), proxy_id)
}

pub fn is_transient_ws_boot_err(err: &str) -> bool {
    err.starts_with("ws handshake failed:")
        && (err.contains("502 Bad Gateway")
            || err.contains(" 502")
            || err.contains("503 Service")
            || err.contains(" 503")
            || err.contains("504 Gateway")
            || err.contains(" 504"))
}

pub fn startup_wait_budget() -> Duration {
    let ms = std::env::var("MUSE2API_NOISE_STARTUP_WAIT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(10_000)
        .min(10_000);
    Duration::from_millis(ms)
}

impl NoisePool {
    pub fn new() -> Self {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let cfg = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let shards = (0..POOL_SHARDS).map(|_| Mutex::new(PoolShard::new())).collect();
        Self {
            shards,
            tls: Arc::new(TlsConnector::from(Arc::new(cfg))),
        }
    }

    pub async fn warm_count(&self) -> usize {
        let now = Instant::now();
        let mut total = 0usize;
        for shard in &self.shards {
            let mut g = shard.lock().await;
            g.prune_if_due(now, true);
            total += g.map.len();
        }
        total
    }

    pub async fn evict(&self, account_id: &str) {
        let mut g = self.shards[shard_index(account_id)].lock().await;
        g.map.retain(|(aid, _), _| aid != account_id);
    }

    pub async fn checkout(
        &self,
        account_id: &str,
        proxy: Option<&ProxyConfig>,
        creds: &NoiseCreds,
        allow_pool: bool,
    ) -> Result<NoiseConn, String> {
        let key = pool_key(account_id, proxy);
        if allow_pool {
            let now = Instant::now();
            let popped = {
                let mut g = self.shards[shard_index(account_id)].lock().await;
                g.prune_if_due(now, false);
                g.map.remove(&key)
            };
            if let Some(mut conn) = popped {
                if now.duration_since(conn.last_used) < CONN_IDLE_TTL {
                    conn.reused = true;
                    conn.assemblies.clear();
                    return Ok(conn);
                }
                conn.close().await;
            }
        }
        self.open_fresh(creds, proxy).await
    }

    pub async fn checkout_with_startup_wait(
        &self,
        account_id: &str,
        proxy: Option<&ProxyConfig>,
        creds: &NoiseCreds,
        allow_pool: bool,
        wait_budget: &mut Duration,
        hard_deadline: Instant,
    ) -> Result<NoiseConn, String> {
        let steps_ms = [1500u64, 2500, 3500, 2500];
        let mut step_idx = 0usize;
        let mut try_pool = allow_pool;
        loop {
            match self.checkout(account_id, proxy, creds, try_pool).await {
                Ok(c) => return Ok(c),
                Err(e) => {
                    try_pool = false;
                    let now = Instant::now();
                    if !is_transient_ws_boot_err(&e) || wait_budget.is_zero() || now >= hard_deadline {
                        return Err(e);
                    }
                    let rem_dl = hard_deadline.saturating_duration_since(now);
                    let wait = Duration::from_millis(steps_ms[step_idx.min(steps_ms.len() - 1)])
                        .min(*wait_budget)
                        .min(rem_dl);
                    if wait.is_zero() {
                        return Err(e);
                    }
                    *wait_budget = wait_budget.saturating_sub(wait);
                    step_idx += 1;
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }

    pub async fn checkin(&self, account_id: &str, proxy: Option<&ProxyConfig>, mut conn: NoiseConn) {
        if !conn.assemblies.is_empty() {
            let _ = conn.ws.close(None).await;
            return;
        }
        let now = Instant::now();
        conn.last_used = now;
        let key = pool_key(account_id, proxy);
        let evicted = {
            let mut g = self.shards[shard_index(account_id)].lock().await;
            let is_full = g.map.len() >= CONN_POOL_MAX_PER_SHARD;
            g.prune_if_due(now, is_full);
            let mut dropped = None;
            if g.map.len() >= CONN_POOL_MAX_PER_SHARD {
                if let Some(oldest_key) = g
                    .map
                    .iter()
                    .min_by_key(|(_, c)| c.last_used)
                    .map(|(k, _)| k.clone())
                {
                    dropped = g.map.remove(&oldest_key);
                }
            }
            let replaced = g.map.insert(key, conn);
            (dropped, replaced)
        };
        if let Some(c) = evicted.0 {
            c.close().await;
        }
        if let Some(c) = evicted.1 {
            c.close().await;
        }
    }

    async fn connect_tcp_through_proxy(
        &self,
        target_host: &str,
        target_port: u16,
        proxy: Option<&ProxyConfig>,
    ) -> Result<TcpStream, String> {
        let Some(px) = proxy else {
            return timeout(Duration::from_secs(20), TcpStream::connect((target_host, target_port)))
                .await
                .map_err(|_| "proxy_err: direct TCP connect timed out".to_string())?
                .map_err(|e| format!("connect failed: {e}"));
        };
        let parsed = Url::parse(&px.server).map_err(|e| format!("proxy_err: invalid proxy url: {e}"))?;
        let scheme = parsed.scheme().to_ascii_lowercase();
        let phost = parsed
            .host_str()
            .ok_or_else(|| "proxy_err: missing proxy host".to_string())?;
        let pport = parsed.port().unwrap_or(if scheme.starts_with("socks") { 1080 } else { 80 });

        if scheme == "socks5" || scheme == "socks5h" {
            let stream = if !px.username.is_empty() || !px.password.is_empty() {
                timeout(
                    Duration::from_secs(20),
                    Socks5Stream::connect_with_password(
                        (phost, pport),
                        (target_host, target_port),
                        &px.username,
                        &px.password,
                    ),
                )
                .await
                .map_err(|_| "proxy_err: SOCKS5 connect timed out".to_string())?
                .map_err(|e| format!("proxy_err: SOCKS5 connect failed: {e}"))?
            } else {
                timeout(
                    Duration::from_secs(20),
                    Socks5Stream::connect((phost, pport), (target_host, target_port)),
                )
                .await
                .map_err(|_| "proxy_err: SOCKS5 connect timed out".to_string())?
                .map_err(|e| format!("proxy_err: SOCKS5 connect failed: {e}"))?
            };
            return Ok(stream.into_inner());
        }

        // HTTP CONNECT tunnel
        let mut tcp = timeout(Duration::from_secs(15), TcpStream::connect((phost, pport)))
            .await
            .map_err(|_| "proxy_err: HTTP proxy TCP connect timed out".to_string())?
            .map_err(|e| format!("proxy_err: HTTP proxy connect failed: {e}"))?;
        let _ = tcp.set_nodelay(true);

        let mut req = format!(
            "CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\nProxy-Connection: Keep-Alive\r\n"
        );
        if !px.username.is_empty() || !px.password.is_empty() {
            let cred = format!("{}:{}", px.username, px.password);
            let b64 = base64::engine::general_purpose::STANDARD.encode(cred.as_bytes());
            req.push_str(&format!("Proxy-Authorization: Basic {b64}\r\n"));
        }
        req.push_str("\r\n");
        timeout(Duration::from_secs(15), tcp.write_all(req.as_bytes()))
            .await
            .map_err(|_| "proxy_err: HTTP CONNECT write timed out".to_string())?
            .map_err(|e| format!("proxy_err: HTTP CONNECT write failed: {e}"))?;

        let mut hdr = Vec::with_capacity(512);
        let mut b = [0u8; 1];
        timeout(Duration::from_secs(15), async {
            while !hdr.ends_with(b"\r\n\r\n") {
                if hdr.len() > 8192 {
                    return Err("proxy_err: HTTP CONNECT header too large".to_string());
                }
                let n = tcp
                    .read(&mut b)
                    .await
                    .map_err(|e| format!("proxy_err: HTTP CONNECT read failed: {e}"))?;
                if n == 0 {
                    return Err("proxy_err: HTTP proxy closed connection".to_string());
                }
                hdr.push(b[0]);
            }
            Ok(())
        })
        .await
        .map_err(|_| "proxy_err: HTTP CONNECT response timed out".to_string())??;

        let first_line = String::from_utf8_lossy(&hdr)
            .lines()
            .next()
            .unwrap_or("")
            .to_string();
        if !first_line.contains(" 200") {
            return Err(format!("proxy_err: HTTP CONNECT rejected ({first_line})"));
        }
        Ok(tcp)
    }

    async fn open_fresh(
        &self,
        creds: &NoiseCreds,
        proxy: Option<&ProxyConfig>,
    ) -> Result<NoiseConn, String> {
        let base_ws = std::env::var("MUSE2API_NOISE_WS_URL")
            .ok()
            .filter(|s| {
                s.starts_with("ws://127.0.0.1:")
                    || s.starts_with("ws://localhost:")
                    || s.starts_with("wss://")
            })
            .unwrap_or_else(|| "wss://hatch.metaaivm.com/v1/noise".to_string());
        let mut url = Url::parse(&base_ws).map_err(|e| format!("ws url invalid: {e}"))?;
        let use_tls = url.scheme() == "wss";
        let target_host = url.host_str().unwrap_or("hatch.metaaivm.com").to_string();
        let target_port = url
            .port_or_known_default()
            .unwrap_or(if use_tls { 443 } else { 80 });
        let tcp = self
            .connect_tcp_through_proxy(&target_host, target_port, proxy)
            .await?;
        let _ = tcp.set_nodelay(true);

        let io = if use_tls {
            let server_name = ServerName::try_from(target_host)
                .map_err(|e| format!("tls server name invalid: {e}"))?;
            let tls_stream = timeout(Duration::from_secs(20), self.tls.connect(server_name, tcp))
                .await
                .map_err(|_| "proxy_err: TLS handshake timed out".to_string())?
                .map_err(|e| format!("tls handshake failed: {e}"))?;
            WsIo::Tls(Box::new(tls_stream))
        } else {
            WsIo::Plain(tcp)
        };
        {
            let mut qp = url.query_pairs_mut();
            qp.append_pair("vm_id", &creds.vm_id);
            qp.append_pair("auth_token", &creds.token);
            if !creds.notary_token.is_empty() {
                qp.append_pair("notary_token", &creds.notary_token);
            }
            qp.append_pair("app_id", "hatch-web");
            qp.append_pair("app_version", "2");
            qp.append_pair("request_id", &Uuid::new_v4().to_string());
        }

        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| format!("ws request build failed: {e}"))?;
        let hdrs = req.headers_mut();
        hdrs.insert("Origin", "https://muse.ai".parse().unwrap());
        hdrs.insert(
            "User-Agent",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
                .parse()
                .unwrap(),
        );
        hdrs.insert("Accept-Language", "en-US,en;q=0.9".parse().unwrap());

        let (mut ws, _) = timeout(Duration::from_secs(20), client_async(req, io))
            .await
            .map_err(|_| "ws handshake timed out".to_string())?
            .map_err(|e| format!("ws handshake failed: {e}"))?;

        // 3-message Noise_XX_25519_AESGCM_SHA256 handshake via snow
        let builder = snow::Builder::new(NOISE_PARAMS.parse().unwrap());
        let kp = builder
            .generate_keypair()
            .map_err(|e| format!("noise keypair failed: {e}"))?;
        let mut hs = builder
            .local_private_key(&kp.private)
            .build_initiator()
            .map_err(|e| format!("noise initiator init failed: {e}"))?;

        let mut nonce32 = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut nonce32);
        let mut msg1_payload = Vec::with_capacity(34);
        pb_bytes(1, &nonce32, &mut msg1_payload);

        let mut buf = vec![0u8; MAX_NOISE_BUF];
        let n1 = hs
            .write_message(&msg1_payload, &mut buf)
            .map_err(|e| format!("noise msg1 failed: {e}"))?;
        ws.send(Message::Binary(buf[..n1].to_vec()))
            .await
            .map_err(|e| format!("noise send msg1 failed: {e}"))?;

        let msg2 = timeout(Duration::from_secs(20), async {
            while let Some(item) = ws.next().await {
                match item {
                    Ok(Message::Binary(b)) => return Ok(b),
                    Ok(Message::Text(t)) => return Ok(t.into_bytes()),
                    Ok(Message::Ping(p)) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Ok(Message::Close(_)) => return Err("ws closed during noise msg2".to_string()),
                    Err(e) => return Err(format!("ws recv msg2 failed: {e}")),
                    _ => {}
                }
            }
            Err("ws ended before noise msg2".to_string())
        })
        .await
        .map_err(|_| "noise msg2 timed out".to_string())??;

        let mut p2 = vec![0u8; MAX_NOISE_BUF];
        hs.read_message(&msg2, &mut p2)
            .map_err(|e| format!("noise read msg2 failed: {e}"))?;

        let n3 = hs
            .write_message(&[], &mut buf)
            .map_err(|e| format!("noise msg3 failed: {e}"))?;
        ws.send(Message::Binary(buf[..n3].to_vec()))
            .await
            .map_err(|e| format!("noise send msg3 failed: {e}"))?;

        let noise = hs
            .into_transport_mode()
            .map_err(|e| format!("noise transport transition failed: {e}"))?;

        Ok(NoiseConn {
            ws,
            noise,
            stream_id: 0,
            assemblies: HashMap::new(),
            reused: false,
            last_used: Instant::now(),
        })
    }
}

impl NoiseConn {
    async fn send_encrypted_frames(&mut self, svc_req: &[u8]) -> Result<(), String> {
        let frames = encode_transport_frames(svc_req)?;
        let mut enc_buf = vec![0u8; MAX_NOISE_BUF];
        for frame in frames {
            let n = self
                .noise
                .write_message(&frame, &mut enc_buf)
                .map_err(|e| format!("noise encrypt failed: {e}"))?;
            timeout(
                Duration::from_secs(15),
                self.ws.send(Message::Binary(enc_buf[..n].to_vec())),
            )
            .await
            .map_err(|_| "ws send timed out".to_string())?
            .map_err(|e| format!("ws send failed: {e}"))?;
        }
        Ok(())
    }

    pub async fn send_req(&mut self, verb: &str, path: &str, body: &[u8]) -> Result<u64, String> {
        self.stream_id += 1;
        let sid = self.stream_id;
        let req_id = Uuid::new_v4().to_string();
        let mut hdrs: Vec<(&str, &str)> = Vec::with_capacity(4);
        if verb != "GET" {
            hdrs.push(("Content-Type", "application/json"));
        }
        hdrs.push(("x-request-id", &req_id));
        hdrs.push(("x-app-id", "hatch-web"));
        hdrs.push(("Accept-Language", "en-US"));
        let svc_req = encode_http_request(sid, verb, path, &hdrs, body, true, 0);
        self.send_encrypted_frames(&svc_req).await?;
        Ok(sid)
    }

    pub async fn send_reset(&mut self, stream_id: u64) {
        let svc_req = encode_reset(stream_id, 0, "done");
        let _ = timeout(Duration::from_secs(2), self.send_encrypted_frames(&svc_req)).await;
    }

    fn process_raw_frame(&mut self, raw: &[u8], dec_buf: &mut [u8]) -> Result<Option<ServiceEvent>, String> {
        let n = self
            .noise
            .read_message(raw, dec_buf)
            .map_err(|e| format!("noise decrypt failed: {e}"))?;
        let pt = &dec_buf[..n];
        let mut chunk_id = 0u64;
        let mut chunk_idx = 0usize;
        let mut total_chunks = 1usize;
        let mut payload: &[u8] = &[];
        for (fn_num, val) in pb_parse(pt)? {
            match (fn_num, val) {
                (1, WireVal::Varint(v)) => chunk_id = v,
                (2, WireVal::Varint(v)) => chunk_idx = v as usize,
                (3, WireVal::Varint(v)) => total_chunks = v as usize,
                (4, WireVal::Bytes(b)) => payload = b,
                _ => {}
            }
        }
        if total_chunks <= 1 {
            return decode_service_response(payload).map(Some);
        }
        if chunk_idx >= total_chunks {
            return Ok(None);
        }
        let entry = self
            .assemblies
            .entry(chunk_id)
            .or_insert_with(|| (total_chunks, HashMap::with_capacity(total_chunks)));
        entry.1.insert(chunk_idx, payload.to_vec());
        if entry.1.len() == total_chunks {
            let (_, parts) = self.assemblies.remove(&chunk_id).unwrap();
            let mut full = Vec::new();
            for i in 0..total_chunks {
                if let Some(p) = parts.get(&i) {
                    full.extend_from_slice(p);
                }
            }
            return decode_service_response(&full).map(Some);
        }
        Ok(None)
    }

    /// Detect half-open WebSockets during quiet push periods via Ping/Pong while preserving any incoming Noise frame.
    pub async fn probe_alive(&mut self, wait: Duration) -> Result<Option<ServiceEvent>, String> {
        timeout(Duration::from_secs(3), self.ws.send(Message::Ping(b"ka".to_vec())))
            .await
            .map_err(|_| "ws_dead: ping send timed out".to_string())?
            .map_err(|e| format!("ws_dead: ping send failed: {e}"))?;
        let mut dec_buf = vec![0u8; MAX_NOISE_BUF];
        timeout(wait, async {
            loop {
                match self.ws.next().await {
                    Some(Ok(Message::Pong(_))) => return Ok(None),
                    Some(Ok(Message::Ping(p))) => {
                        let _ = timeout(Duration::from_secs(3), self.ws.send(Message::Pong(p))).await;
                        return Ok(None);
                    }
                    Some(Ok(Message::Binary(b))) => {
                        if let Some(ev) = self.process_raw_frame(&b, &mut dec_buf)? {
                            return Ok(Some(ev));
                        }
                    }
                    Some(Ok(Message::Text(t))) => {
                        if let Some(ev) = self.process_raw_frame(t.as_bytes(), &mut dec_buf)? {
                            return Ok(Some(ev));
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        return Err("ws_dead: Noise WebSocket closed".to_string());
                    }
                    Some(Err(e)) => return Err(format!("ws_dead: {e}")),
                    _ => continue,
                }
            }
        })
        .await
        .map_err(|_| "ws_dead: ping probe timed out".to_string())?
    }

    pub async fn recv_frame(&mut self, wait: Duration) -> Result<ServiceEvent, String> {
        let mut dec_buf = vec![0u8; MAX_NOISE_BUF];
        timeout(wait, async {
            loop {
                let raw = match self.ws.next().await {
                    Some(Ok(Message::Binary(b))) => b,
                    Some(Ok(Message::Text(t))) => t.into_bytes(),
                    Some(Ok(Message::Ping(p))) => {
                        let _ = timeout(Duration::from_secs(3), self.ws.send(Message::Pong(p))).await;
                        continue;
                    }
                    Some(Ok(Message::Pong(_))) => continue,
                    Some(Ok(Message::Close(_))) | None => {
                        return Err("ws_closed: Noise WebSocket closed".to_string());
                    }
                    Some(Err(e)) => return Err(format!("ws_err: {e}")),
                    _ => continue,
                };
                if let Some(ev) = self.process_raw_frame(&raw, &mut dec_buf)? {
                    return Ok(ev);
                }
            }
        })
        .await
        .map_err(|_| "timeout".to_string())?
    }

    pub async fn request(
        &mut self,
        verb: &str,
        path: &str,
        body: &[u8],
        wait: Duration,
    ) -> Result<(u16, Vec<(String, String)>, Vec<u8>), String> {
        let sid = self.send_req(verb, path, body).await?;
        self.await_response(sid, verb, path, wait).await
    }

    pub async fn await_response(
        &mut self,
        sid: u64,
        verb: &str,
        path: &str,
        wait: Duration,
    ) -> Result<(u16, Vec<(String, String)>, Vec<u8>), String> {
        let deadline = Instant::now() + wait;
        let mut status = 0u16;
        let mut headers = Vec::new();
        let mut out = Vec::new();
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(format!("timeout waiting for {verb} {path}"));
            }
            let ev = self.recv_frame(rem).await?;
            if ev.stream_id != sid {
                continue;
            }
            match ev.kind {
                ServiceEventKind::Response(r) => {
                    status = r.status;
                    headers = r.headers;
                    if !r.body.is_empty() {
                        out.extend_from_slice(&r.body);
                    }
                    if r.end_body {
                        return Ok((status, headers, out));
                    }
                }
                ServiceEventKind::BodyChunk(bc) => {
                    if !bc.data.is_empty() {
                        out.extend_from_slice(&bc.data);
                    }
                    if bc.end_body {
                        return Ok((status, headers, out));
                    }
                }
                ServiceEventKind::Reset(rst) => {
                    return Err(format!("stream reset ({}): {}", rst.code, rst.reason));
                }
                ServiceEventKind::Unknown => {}
            }
        }
    }

    pub async fn download_to_file(
        &mut self,
        path: &str,
        dest: &Path,
        wait: Duration,
    ) -> Result<(u16, HashMap<String, String>, usize, String), String> {
        let sid = self.send_req("GET", path, &[]).await?;
        let deadline = Instant::now() + wait;
        let mut status = 0u16;
        let mut hdr_map = HashMap::new();
        let mut hasher = Sha256::new();
        let mut total = 0usize;
        let mut file = tokio::fs::File::create(dest)
            .await
            .map_err(|e| format!("create file failed: {e}"))?;

        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(format!("timeout downloading {path}"));
            }
            let ev = self
                .recv_frame(rem.min(Duration::from_secs(45)))
                .await?;
            if ev.stream_id != sid {
                continue;
            }
            match ev.kind {
                ServiceEventKind::Response(r) => {
                    status = r.status;
                    for (k, v) in r.headers {
                        hdr_map.insert(k.to_ascii_lowercase(), v);
                    }
                    if !r.body.is_empty() {
                        file.write_all(&r.body)
                            .await
                            .map_err(|e| format!("write failed: {e}"))?;
                        hasher.update(&r.body);
                        total += r.body.len();
                    }
                    if r.end_body {
                        file.flush().await.map_err(|e| format!("flush failed: {e}"))?;
                        let hex = format!("{:x}", hasher.finalize());
                        return Ok((status, hdr_map, total, hex));
                    }
                }
                ServiceEventKind::BodyChunk(bc) => {
                    if !bc.data.is_empty() {
                        file.write_all(&bc.data)
                            .await
                            .map_err(|e| format!("write failed: {e}"))?;
                        hasher.update(&bc.data);
                        total += bc.data.len();
                    }
                    if bc.end_body {
                        file.flush().await.map_err(|e| format!("flush failed: {e}"))?;
                        let hex = format!("{:x}", hasher.finalize());
                        return Ok((status, hdr_map, total, hex));
                    }
                }
                ServiceEventKind::Reset(rst) => {
                    return Err(format!("download stream reset ({}): {}", rst.code, rst.reason));
                }
                ServiceEventKind::Unknown => {}
            }
        }
    }

    pub async fn open_subscribe(
        &mut self,
        session_id: &str,
        wait: Duration,
    ) -> Result<Option<(u64, String)>, String> {
        let body = serde_json::json!({ "session_id": session_id }).to_string();
        let sid = self.send_req("POST", "/chat/subscribe", body.as_bytes()).await?;
        let deadline = Instant::now() + wait;
        let mut buf = String::new();
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Ok(None);
            }
            let ev = self.recv_frame(rem).await?;
            if ev.stream_id != sid {
                continue;
            }
            match ev.kind {
                ServiceEventKind::Response(r) => {
                    if r.status != 200 {
                        if !r.end_body {
                            let d_end = Instant::now() + Duration::from_secs(2);
                            while Instant::now() < d_end {
                                if let Ok(dev) = self.recv_frame(Duration::from_secs(1)).await {
                                    if dev.stream_id == sid {
                                        match dev.kind {
                                            ServiceEventKind::BodyChunk(bc) if bc.end_body => break,
                                            ServiceEventKind::Reset(_) => break,
                                            _ => {}
                                        }
                                    }
                                } else {
                                    break;
                                }
                            }
                        }
                        return Ok(None);
                    }
                    if !r.body.is_empty() {
                        buf.push_str(&String::from_utf8_lossy(&r.body));
                    }
                    return Ok(Some((sid, buf)));
                }
                ServiceEventKind::Reset(_) => return Ok(None),
                _ => {}
            }
        }
    }

    pub async fn close(mut self) {
        let _ = timeout(Duration::from_secs(2), self.ws.close(None)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pool_key_includes_proxy_credentials() {
        let p1 = ProxyConfig {
            server: "http://gw.example.com:8080".into(),
            username: "sess-a".into(),
            password: "pw1".into(),
        };
        let p2 = ProxyConfig {
            server: "http://gw.example.com:8080".into(),
            username: "sess-b".into(),
            password: "pw1".into(),
        };
        let p3 = ProxyConfig {
            server: "http://gw.example.com:8080".into(),
            username: "sess-a".into(),
            password: "pw2".into(),
        };
        assert_ne!(pool_key("acc1", Some(&p1)), pool_key("acc1", Some(&p2)));
        assert_ne!(pool_key("acc1", Some(&p1)), pool_key("acc1", Some(&p3)));
        assert_eq!(pool_key("acc1", Some(&p1)), pool_key("acc1", Some(&p1)));
        assert_ne!(pool_key("acc1", Some(&p1)), pool_key("acc1", None));
    }

    #[test]
    fn test_shard_index_spreads_accounts_across_shards() {
        let mut used = std::collections::HashSet::new();
        for i in 0..1000 {
            let idx = shard_index(&format!("acc_{i:06}"));
            assert!(idx < POOL_SHARDS);
            used.insert(idx);
        }
        assert!(used.len() >= POOL_SHARDS / 2);
    }
}
