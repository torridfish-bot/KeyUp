//! 呼叫運算主機的 HTTP 用戶端。
use super::{PairRequest, Paired};
use crate::{security::is_private, services::SvcResult};
use kara_core::*;
use reqwest::{Client, Method, RequestBuilder, Response, header};
use serde::de::DeserializeOwned;
use kara_pipeline::archive::Piece;
use std::{collections::HashMap, net::SocketAddr, path::Path, sync::{Arc, Mutex}, time::{Duration, Instant}};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// 進度串流每 15 秒會有保持連線的訊息，超過這個時間沒有資料就當作斷線。
const SILENCE: Duration = Duration::from_secs(45);
/// 下載太慢的標準。連線可能掉到每秒只剩一個封包，`SILENCE` 不會發現，重新連線才會恢復。
#[derive(Clone, Copy)]
struct Pace { /** 每隔這麼久看一次 */ window: Duration, /** 每秒至少要有的位元組 */ least: f64, /** 連續這麼多次重連都沒有變快，就是網路本來就慢，不再中斷 */ tries: u32 }
const PACE: Pace = Pace { window: Duration::from_secs(30), least: 50_000.0, tries: 3 };
/// 一次連線的結果。
enum Pulled { Done, Slow { /** 這次連線曾經夠快 */ was_fast: bool } }

#[derive(Clone)]
pub struct Host { base: String, token: String, http: Client }
fn offline(m: impl std::fmt::Display) -> ApiError { ApiError::new(ErrorCode::Offline, m.to_string()) }
fn network(e: reqwest::Error) -> ApiError { offline(e.without_url()) }
fn unreadable(e: std::io::Error) -> ApiError { ApiError::new(ErrorCode::NotFound, format!("the file cannot be read: {e}")) }
#[derive(serde::Deserialize)]
pub struct Upload { pub upload_id: String, offset: u64, done: bool }
/// 之後可能自己恢復，值得等一下再試。
pub fn temporary(e: &ApiError) -> bool { matches!(e.code, ErrorCode::Offline | ErrorCode::RateLimited | ErrorCode::FeatureDisabled | ErrorCode::WorkerUnavailable) }

/// 只留下網站本身：`100.64.0.2:7800`、`https://home.example.ts.net` 都可以。
pub fn origin(input: &str) -> SvcResult<String> {
    let bad = |m: &str| ApiError::new(ErrorCode::InvalidInput, m);
    let s = input.trim();
    let u = url::Url::parse(&if s.contains("://") { s.to_string() } else { format!("http://{s}") }).map_err(|_| bad("not a valid address"))?;
    if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none() || !u.username().is_empty() || u.password().is_some() { return Err(bad("not a valid address")); }
    Ok(u.origin().ascii_serialization())
}
impl Host {
    /// http 只能連到私人網段或 Tailscale，而且連線固定在檢查過的位址，不會再查一次 DNS。
    pub async fn open(url: &str, token: &str) -> SvcResult<Self> {
        let base = origin(url)?;
        let u = url::Url::parse(&base).map_err(offline)?;
        let mut b = Client::builder().user_agent("karaoke/0.1").redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(8)).read_timeout(SILENCE);
        if u.scheme() == "http" {
            let host = u.host_str().unwrap_or_default().trim_matches(['[', ']']).to_string();
            let found: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), u.port_or_known_default().unwrap_or(80))).await.map_err(offline)?.collect();
            if found.is_empty() { return Err(offline("address not found")); }
            if !found.iter().all(|a| is_private(a.ip())) { return Err(ApiError::new(ErrorCode::InvalidInput, "use https outside of a private network")); }
            b = b.no_proxy().resolve_to_addrs(&host, &found);
        }
        Ok(Self { base, token: token.into(), http: b.build().map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))? })
    }
    pub fn of(h: &ComputeHost) -> impl Future<Output = SvcResult<Self>> { let (u, t) = (h.url.clone(), h.token.clone()); async move { Self::open(&u, &t).await } }
    fn req(&self, m: Method, path: &str) -> RequestBuilder {
        let r = self.http.request(m, format!("{}/api/v1/compute{path}", self.base));
        if self.token.is_empty() { r } else { r.bearer_auth(&self.token) }
    }
    async fn send(r: RequestBuilder) -> SvcResult<Response> {
        let r = r.send().await.map_err(network)?;
        if r.status().is_success() || r.status().as_u16() == 416 { return Ok(r); }
        let status = r.status();
        let e = r.json::<ApiError>().await.unwrap_or_else(|_| if status.is_server_error() { offline(status) } else { ApiError::new(ErrorCode::Internal, format!("unexpected answer {status}")) });
        Err(e)
    }
    async fn json<T: DeserializeOwned>(r: RequestBuilder) -> SvcResult<T> { Self::send(r.timeout(Duration::from_secs(60))).await?.json().await.map_err(network) }

    pub async fn pair(url: &str, code: &str, name: &str) -> SvcResult<(String, String)> {
        let h = Self::open(url, "").await?;
        let p: Paired = Self::json(h.req(Method::POST, "/pair").json(&PairRequest { code: code.into(), name: name.into() })).await?;
        Ok((h.base, p.token))
    }
    pub async fn unpair(&self) -> SvcResult<()> { Self::send(self.req(Method::DELETE, "/pair").timeout(Duration::from_secs(10))).await.map(drop) }
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> SvcResult<T> { Self::json(self.req(Method::GET, path)).await }
    pub async fn post<T: DeserializeOwned>(&self, path: &str, body: &impl serde::Serialize) -> SvcResult<T> { Self::json(self.req(Method::POST, path).json(body)).await }
    pub async fn delete(&self, path: &str) -> SvcResult<()> { Self::send(self.req(Method::DELETE, path).timeout(Duration::from_secs(20))).await.map(drop) }

    /// 小檔案，例如封面。
    pub async fn bytes(&self, path: &str, max: usize) -> SvcResult<Vec<u8>> {
        let mut r = Self::send(self.req(Method::GET, path).timeout(Duration::from_secs(30))).await?;
        let mut out = vec![];
        while let Some(c) = r.chunk().await.map_err(network)? { out.extend_from_slice(&c); if out.len() > max { return Err(offline("unexpected answer")); } }
        Ok(out)
    }
    /// 上傳準備好的 `.kara`，回傳上傳編號。
    pub async fn send_archive(&self, d: &crate::services::Download, progress: impl Fn(f32)) -> SvcResult<Id> {
        use futures_util::StreamExt;
        let mut u: Upload = self.post("/uploads", &serde_json::json!({ "name": "song.kara", "bytes": d.bytes })).await?;
        if !crate::util::is_id(&u.upload_id) { return Err(offline("unexpected answer")); }
        while !u.done {
            if u.offset >= d.bytes { return Err(offline("unexpected answer")); }
            let end = (u.offset + (8 << 20)).min(d.bytes);
            let mut b = Vec::with_capacity((end - u.offset) as usize);
            let mut part = (d.open)(u.offset, end);
            while let Some(c) = part.next().await { b.extend_from_slice(&c.map_err(unreadable)?); }
            u = Self::send(self.req(Method::PUT, &format!("/uploads/{}?offset={}", u.upload_id, u.offset)).body(b)).await?.json().await.map_err(network)?;
            progress(u.offset as f32 / d.bytes.max(1) as f32);
        }
        Ok(u.upload_id)
    }
    /// 開始上傳，或找回之前沒傳完的。編號要先存起來，斷線後才能接續。
    pub async fn begin_upload(&self, file: &Path, have: Option<String>) -> SvcResult<Upload> {
        if let Some(id) = have { match self.get(&format!("/uploads/{id}")).await { Err(e) if e.code == ErrorCode::NotFound => {} r => return r } }
        let bytes = tokio::fs::metadata(file).await.map_err(unreadable)?.len();
        let name = file.file_name().and_then(|n| n.to_str()).unwrap_or("audio.flac");
        let u: Upload = self.post("/uploads", &serde_json::json!({ "name": name, "bytes": bytes })).await?;
        if crate::util::is_id(&u.upload_id) { Ok(u) } else { Err(offline("unexpected answer")) }
    }
    /// 從對方已收到的位置送到完。
    pub async fn finish_upload(&self, file: &Path, mut u: Upload, progress: impl Fn(f32)) -> SvcResult<()> {
        let mut f = tokio::fs::File::open(file).await.map_err(unreadable)?;
        let bytes = f.metadata().await.map_err(unreadable)?.len();
        while !u.done {
            if u.offset >= bytes { return Err(offline("unexpected answer")); }
            f.seek(std::io::SeekFrom::Start(u.offset)).await.map_err(unreadable)?;
            let mut b = vec![0u8; (bytes - u.offset).min(8 << 20) as usize];
            f.read_exact(&mut b).await.map_err(unreadable)?;
            u = Self::send(self.req(Method::PUT, &format!("/uploads/{}?offset={}", u.upload_id, u.offset)).body(b)).await?.json().await.map_err(network)?;
            progress(u.offset as f32 / bytes.max(1) as f32);
        }
        Ok(())
    }
    /// 工作的進度，直到工作結束。只收到保持連線的訊息時，`on` 得到 None。
    pub async fn watch(&self, job: &str, mut on: impl FnMut(Option<ImportJob>)) -> SvcResult<ImportJob> {
        let mut r = Self::send(self.req(Method::GET, &format!("/jobs/{job}/events"))).await?;
        let mut buf: Vec<u8> = vec![];
        while let Some(c) = r.chunk().await.map_err(network)? {
            on(None);
            buf.extend_from_slice(&c);
            if buf.len() > 1 << 20 { return Err(offline("unexpected answer")); }
            while let Some(n) = buf.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = buf.drain(..=n).collect();
                let Some(d) = line.strip_prefix(b"data:") else { continue };
                let j: ImportJob = serde_json::from_slice(d).map_err(offline)?;
                if !crate::services::active(&j) { return Ok(j); }
                on(Some(j));
            }
        }
        Err(offline("connection closed"))
    }
    /// 下載到 `to`，已有的部分不重抓。內容換過時（ETag 不同）從頭開始。`to` 旁邊的 `.etag` 記錄是哪一份。
    /// 太慢時重新連線，從中斷的地方繼續。
    pub async fn download(&self, path: &str, to: &Path, progress: impl Fn(u64, u64)) -> SvcResult<()> { self.download_at(path, to, progress, PACE).await }
    async fn download_at(&self, path: &str, to: &Path, progress: impl Fn(u64, u64), pace: Pace) -> SvcResult<()> {
        let mut slow = 0;
        loop {
            match self.pull(path, to, &progress, (slow < pace.tries).then_some(pace)).await? {
                Pulled::Done => return Ok(()),
                Pulled::Slow { was_fast } => { slow = if was_fast { 1 } else { slow + 1 }; tracing::info!("the download is too slow, connecting again"); }
            }
        }
    }
    /// 連線一次，下載到完成、斷線或太慢為止。`pace` 是 None 時再慢也等。
    async fn pull(&self, path: &str, to: &Path, progress: &impl Fn(u64, u64), pace: Option<Pace>) -> SvcResult<Pulled> {
        let io = disk;
        let tag = to.with_extension("etag");
        if let Some(d) = to.parent() { tokio::fs::create_dir_all(d).await.map_err(io)?; }
        let have = tokio::fs::metadata(to).await.map_or(0, |m| m.len());
        let etag = tokio::fs::read_to_string(&tag).await.ok().filter(|_| have > 0);
        let mut r = self.req(Method::GET, path);
        if let Some(e) = &etag { r = r.header(header::RANGE, format!("bytes={have}-")).header(header::IF_RANGE, e); }
        let r = Self::send(r).await?;
        let head = |k| r.headers().get(k).and_then(|v| v.to_str().ok()).map(str::to_string);
        let all = |v: Option<String>| v.and_then(|v| v.rsplit('/').next()?.parse::<u64>().ok());
        // 已經抓完，只差最後的處理。
        if r.status().as_u16() == 416 {
            if all(head(header::CONTENT_RANGE)) == Some(have) { return Ok(Pulled::Done); }
            let _ = tokio::fs::remove_file(&tag).await;
            return Err(offline("the file has changed"));
        }
        let (mut at, total) = if r.status().as_u16() == 206 { (have, all(head(header::CONTENT_RANGE))) } else { (0, r.content_length()) };
        let total = total.ok_or_else(|| offline("unexpected answer"))?;
        if kara_ml::disk_free_bytes(to.parent().unwrap_or(to)).is_some_and(|f| f < (total - at.min(total)) * 2 + (1 << 30)) { return Err(ApiError::new(ErrorCode::DiskFull, "not enough disk space")); }
        let etag = head(header::ETAG);
        // 沒有 ETag 就不能接續，中斷只會從頭再來。
        let pace = pace.filter(|_| etag.is_some());
        let mut f = tokio::fs::OpenOptions::new().create(true).write(true).truncate(at == 0).open(to).await.map_err(io)?;
        if at == 0 { match etag { Some(e) => tokio::fs::write(&tag, e).await.map_err(io)?, None => { let _ = tokio::fs::remove_file(&tag).await; } } }
        f.seek(std::io::SeekFrom::Start(at)).await.map_err(io)?;
        let done = Self::copy(r, &mut f, &mut at, total, progress, pace).await;
        // 斷線時已收到的部分要留著。
        f.flush().await.map_err(io)?;
        match done? { Pulled::Done if at != total => Err(offline("connection closed")), d => Ok(d) }
    }
    /// 把回應寫進檔案，直到結束或太慢。`at` 是寫到哪裡。
    async fn copy(mut r: Response, f: &mut tokio::fs::File, at: &mut u64, total: u64, progress: &impl Fn(u64, u64), pace: Option<Pace>) -> SvcResult<Pulled> {
        let (mut since, mut got, mut was_fast) = (Instant::now(), 0u64, false);
        while let Some(c) = r.chunk().await.map_err(network)? {
            f.write_all(&c).await.map_err(disk)?;
            *at += c.len() as u64;
            got += c.len() as u64;
            progress(*at, total);
            let Some(p) = pace.filter(|p| *at < total && since.elapsed() >= p.window) else { continue };
            if (got as f64) < p.least * since.elapsed().as_secs_f64() { return Ok(Pulled::Slow { was_fast }); }
            (since, got, was_fast) = (Instant::now(), 0, true);
        }
        Ok(Pulled::Done)
    }
    /// 下載一首歌，只抓演唱需要的檔案，結果仍是完整的 `.kara`。對方不支援時整份下載。
    pub async fn download_song(&self, path: &str, to: &Path, video: bool, progress: impl Fn(u64, u64)) -> SvcResult<()> { self.download_song_at(path, to, video, progress, PACE).await }
    async fn download_song_at(&self, path: &str, to: &Path, video: bool, progress: impl Fn(u64, u64), pace: Pace) -> SvcResult<()> {
        let Some((etag, pieces)) = self.outline(path, video).await? else { return self.download_at(path, to, progress, pace).await };
        let size = |p: &Piece| match p { Piece::Bytes(b) => b.len() as u64, Piece::Copy { len, .. } => *len };
        let total: u64 = pieces.iter().map(size).sum();
        if let Some(d) = to.parent() { tokio::fs::create_dir_all(d).await.map_err(disk)?; }
        // 和整份下載的記號不同，換了方式就從頭開始。
        let (tag, mark) = (to.with_extension("etag"), format!("{etag} {total} {video}"));
        let same = tokio::fs::read_to_string(&tag).await.is_ok_and(|t| t == mark);
        let mut at = if same { tokio::fs::metadata(to).await.map_or(0, |m| m.len()) } else { 0 };
        if at > total { at = 0; }
        if kara_ml::disk_free_bytes(to.parent().unwrap_or(to)).is_some_and(|f| f < (total - at) * 2 + (1 << 30)) { return Err(ApiError::new(ErrorCode::DiskFull, "not enough disk space")); }
        let mut f = tokio::fs::OpenOptions::new().create(true).write(true).truncate(at == 0).open(to).await.map_err(disk)?;
        if at == 0 { tokio::fs::write(&tag, &mark).await.map_err(disk)?; }
        f.seek(std::io::SeekFrom::Start(at)).await.map_err(disk)?;
        let done = async {
            let (mut start, mut slow) = (0, 0);
            for p in &pieces {
                let end = start + size(p);
                while at < end {
                    let skip = at - start;
                    match p {
                        Piece::Bytes(b) => { f.write_all(&b[skip as usize..]).await.map_err(disk)?; at = end; progress(at, total); }
                        Piece::Copy { at: from, len } => {
                            let r = self.part(path, &etag, from + skip, from + len).await?;
                            match Self::copy(r, &mut f, &mut at, total, &progress, (slow < pace.tries).then_some(pace)).await? {
                                Pulled::Done if at != end => return Err(offline("connection closed")),
                                Pulled::Done => {}
                                Pulled::Slow { was_fast } => { slow = if was_fast { 1 } else { slow + 1 }; tracing::info!("the download is too slow, connecting again"); }
                            }
                        }
                    }
                }
                start = end;
            }
            Ok(())
        }.await;
        // 斷線時已收到的部分要留著。
        f.flush().await.map_err(disk)?;
        done
    }
    /// `from` 到 `end`（不含）。內容換過時是錯誤，下次會重新規劃。
    async fn part(&self, path: &str, etag: &str, from: u64, end: u64) -> SvcResult<Response> {
        let r = Self::send(self.req(Method::GET, path).header(header::RANGE, format!("bytes={from}-{}", end - 1)).header(header::IF_RANGE, etag)).await?;
        if r.status().as_u16() == 206 && r.content_length() == Some(end - from) { Ok(r) } else { Err(offline("the file has changed")) }
    }
    /// 讀取遠端 `.kara` 的目錄，決定要抓哪些部分。None 是全部都要，或對方不支援分段。
    async fn outline(&self, path: &str, video: bool) -> SvcResult<Option<(String, Vec<Piece>)>> {
        let r = Self::send(self.req(Method::GET, path).header(header::RANGE, "bytes=0-0")).await?;
        let head = |k| r.headers().get(k).and_then(|v| v.to_str().ok());
        let (Some(etag), Some(len), 206) = (head(header::ETAG).map(str::to_string), head(header::CONTENT_RANGE).and_then(|v| v.rsplit('/').next()?.parse::<u64>().ok()), r.status().as_u16()) else { return Ok(None) };
        let failed = Arc::new(Mutex::new(None));
        let peek = Peek { host: self.clone(), path: path.into(), etag: etag.clone(), len, at: 0, blocks: HashMap::new(), run: tokio::runtime::Handle::current(), failed: failed.clone() };
        let plan = tokio::task::spawn_blocking(move || kara_pipeline::archive::slim(peek, video)).await.map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
        // 網路的錯誤要照實回報，才會等一下再試。
        if let Some(e) = failed.lock().unwrap_or_else(|e| e.into_inner()).take() { return Err(e); }
        // 看不懂的內容照舊整份下載，由匯入檢查。
        Ok(plan.unwrap_or_else(|e| { tracing::warn!("cannot leave anything out: {e}"); None }).map(|p| (etag, p)))
    }
}
fn disk(e: std::io::Error) -> ApiError { ApiError::new(if kara_ml::is_disk_full(&e) { ErrorCode::DiskFull } else { ErrorCode::Internal }, e.to_string()) }

/// 遠端檔案的幾個小部分，在一般執行緒上讀取。
struct Peek { host: Host, path: String, etag: String, len: u64, at: u64, blocks: HashMap<u64, Vec<u8>>, run: tokio::runtime::Handle, failed: Arc<Mutex<Option<ApiError>>> }
const PEEK: u64 = 64 << 10;
impl std::io::Read for Peek {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.at >= self.len || buf.is_empty() { return Ok(0); }
        let n = self.at / PEEK;
        if !self.blocks.contains_key(&n) {
            let (from, end) = (n * PEEK, ((n + 1) * PEEK).min(self.len));
            let got = self.run.block_on(async { self.host.part(&self.path, &self.etag, from, end).await?.bytes().await.map_err(network) });
            match got {
                Ok(b) => { self.blocks.insert(n, b.to_vec()); }
                Err(e) => { let m = e.to_string(); *self.failed.lock().unwrap_or_else(|e| e.into_inner()) = Some(e); return Err(std::io::Error::other(m)); }
            }
        }
        let b = &self.blocks[&n][(self.at % PEEK) as usize..];
        let k = b.len().min(buf.len());
        buf[..k].copy_from_slice(&b[..k]);
        self.at += k as u64;
        Ok(k)
    }
}
impl std::io::Seek for Peek {
    fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> {
        use std::io::SeekFrom::*;
        self.at = match to { Start(n) => Some(n), End(n) => self.len.checked_add_signed(n), Current(n) => self.at.checked_add_signed(n) }.ok_or(std::io::ErrorKind::InvalidInput)?;
        Ok(self.at)
    }
}
/// 問一台主機的狀態。`hops` 是前面已經問過幾台，到上限就不再往下問。
pub async fn status(h: &ComputeHost, hops: usize) -> SvcResult<ComputeStatus> {
    let limit = Duration::from_secs(12 - 2 * hops.min(super::MAX_HOPS) as u64);
    tokio::time::timeout(limit, async { Host::of(h).await?.get(&format!("/status?hops={hops}")).await }).await.unwrap_or_else(|_| Err(offline("no answer")))
}
pub fn unreachable(h: &ComputeHost, e: ApiError) -> ComputeStatus { ComputeStatus { online: false, name: h.name.clone(), version: String::new(), gpu: None, queued: 0, error: Some(e), process: false, songs: None, path: vec![], hosts: vec![], busy: None, parallel: 0, tier: None } }
/// 刪除下載用的暫存檔。
pub async fn discard(to: &Path) { for p in [to.to_path_buf(), to.with_extension("etag")] { let _ = tokio::fs::remove_file(p).await; } }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn addresses() {
        for (a, b) in [("100.64.0.2:7800", "http://100.64.0.2:7800"), (" https://home.ts.net/x?y ", "https://home.ts.net"), ("http://[fd7a::1]:7800/", "http://[fd7a::1]:7800")] { assert_eq!(origin(a).unwrap(), b); }
        for a in ["", "ftp://a", "http://u:p@10.0.0.1", "file:///c:/x"] { assert!(origin(a).is_err(), "{a}"); }
    }
    #[tokio::test]
    async fn plain_http_needs_a_private_address() {
        assert_eq!(Host::open("http://8.8.8.8:7800", "t").await.err().unwrap().code, ErrorCode::InvalidInput);
        assert!(Host::open("http://192.168.1.5:7800", "t").await.is_ok() && Host::open("https://8.8.8.8", "t").await.is_ok());
    }
    /// 模擬主機：每次連線先馬上送出 `burst(第幾次)` 個位元組，之後每 10 毫秒只送 100 個。回傳每次連線的起點。
    async fn slow_host(data: Vec<u8>, burst: fn(usize) -> usize) -> (Host, std::sync::Arc<std::sync::Mutex<Vec<u64>>>) {
        use axum::{body::{Body, Bytes}, http::HeaderMap, response::IntoResponse};
        let (data, starts) = (Bytes::from(data), std::sync::Arc::new(std::sync::Mutex::new(vec![])));
        let seen = starts.clone();
        let app = axum::Router::new().fallback(move |m: axum::http::Method, h: HeaderMap| {
            let (data, seen) = (data.clone(), seen.clone());
            async move {
                let c = crate::files::Content { len: data.len() as u64, etag: "\"one\"".into(), modified: None, mime: "application/octet-stream", cache: "no-cache", download: None };
                let (status, head, start, _) = match crate::files::plan(&m, &h, c) { Ok(p) => p, Err(r) => return r };
                let n = { let mut s = seen.lock().unwrap(); s.push(start); s.len() - 1 };
                let body = futures_util::stream::unfold((data.slice(start as usize..), burst(n)), |(mut rest, now)| async move {
                    if rest.is_empty() { return None; }
                    if now == 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
                    let part = rest.split_to(if now == 0 { 100 } else { now }.min(rest.len()));
                    Some((Ok::<_, std::io::Error>(part), (rest, 0)))
                });
                (status, head, Body::from_stream(body)).into_response()
            }
        });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await });
        (Host::open(&format!("http://{at}"), "t").await.unwrap(), starts)
    }
    const TEST_PACE: Pace = Pace { window: Duration::from_millis(200), least: 100_000.0, tries: 3 };
    async fn fetch(name: &str, len: usize, burst: fn(usize) -> usize) -> Vec<u64> {
        let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let dir = std::env::temp_dir().join(format!("kara-{name}-{}", uuid::Uuid::now_v7()));
        let to = dir.join("song.kara");
        let (h, starts) = slow_host(data.clone(), burst).await;
        tokio::time::timeout(Duration::from_secs(30), h.download_at("/x", &to, |_, _| {}, TEST_PACE)).await.expect("the download does not end").unwrap();
        assert!(std::fs::read(&to).unwrap() == data, "the file is damaged");
        let _ = std::fs::remove_dir_all(dir);
        let s = starts.lock().unwrap().clone();
        s
    }
    #[tokio::test]
    async fn a_download_that_slows_down_connects_again_and_goes_on() {
        let s = fetch("slows-down", 1_000_000, |n| if n == 0 { 300_000 } else { usize::MAX }).await;
        assert_eq!(s.len(), 2, "{s:?}");
        assert!(s[0] == 0 && s[1] > 300_000, "starts where it stopped: {s:?}");
    }
    #[tokio::test]
    async fn a_network_that_is_always_slow_still_finishes() {
        let s = fetch("always-slow", 20_000, |_| 0).await;
        assert_eq!(s.len(), 1 + TEST_PACE.tries as usize, "{s:?}");
        assert!(s.windows(2).all(|w| w[0] < w[1]), "{s:?}");
    }
}
