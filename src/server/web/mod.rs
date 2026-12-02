//! Web UI — a browser-friendly file navigator over the storage pool.
//!
//! Exposes GET endpoints (list buckets, list objects, download) plus, **only
//! when `server.enable_web_write = true`, and only through the POST mutating
//! routes below** (delete object / delete folder / delete bucket), the ability
//! to remove data. With the flag off the router is byte-for-byte read-only, so
//! the page stays safe to expose to a wider audience (e.g. over Tailscale).

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::json;

use crate::storage::engine::{ObjectInfo, StorageEngine};

mod delete_routes;
mod prefix_move_routes;
mod rename_routes;
mod vote_routes;
use delete_routes::{delete_bucket_handler, delete_object_handler, delete_prefix_handler};
use prefix_move_routes::{move_prefix_handler, rename_prefix_handler};
use rename_routes::{move_object_handler, rename_object_handler};
use vote_routes::vote_handler;

/// Embedded single-file UI (vanilla HTML+JS, no build step).
const INDEX_HTML: &str = include_str!("index.html");

#[derive(Clone)]
pub struct WebState {
    pub engine: Arc<StorageEngine>,
    /// When false every mutating route answers 403, and the UI hides the
    /// delete controls (it reads the flag from `/api/buckets`).
    pub write_enabled: bool,
}

/// Build the web router. `write_enabled` comes from `server.enable_web_write`.
pub fn build_router(engine: Arc<StorageEngine>, write_enabled: bool) -> Router {
    let state = WebState { engine, write_enabled };
    Router::new()
        .route("/", get(index))
        .route("/api/buckets", get(list_buckets))
        .route("/api/list", get(list_objects))
        .route("/api/siblings", get(list_siblings))
        .route("/api/thumb", get(thumb))
        .route("/api/download", get(download))
        // Mutating routes: POST only (never GET), all gated on the flag.
        .route("/api/delete-object", post(delete_object_handler))
        .route("/api/delete-prefix", post(delete_prefix_handler))
        .route("/api/delete-bucket", post(delete_bucket_handler))
        .route("/api/rename-object", post(rename_object_handler))
        .route("/api/move-object", post(move_object_handler))
        .route("/api/rename-prefix", post(rename_prefix_handler))
        .route("/api/move-prefix", post(move_prefix_handler))
        // Voting is allowed in read-only mode too: it appends to the folder's
        // summary document rather than mutating the user's media.
        .route("/api/vote", post(vote_handler))
        .with_state(state)
}

async fn index() -> Response {
    Response::builder()
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(axum::body::Body::from(INDEX_HTML))
        .unwrap()
}

fn json_response(value: serde_json::Value) -> Response {
    Response::builder()
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .body(axum::body::Body::from(value.to_string()))
        .unwrap()
}


/// Custom JSON extractor for the web write routes.
///
/// axum's default `Json` rejection returns a bare 422 with a plain-text body,
/// which is inconsistent with every other error on these routes (a JSON
/// `{"error": ...}` object) and confusing to the UI. This maps any body
/// parse failure to a 400 with the same envelope the handlers use.
pub(super) struct WebJson<T>(pub T);

impl<S, T> axum::extract::FromRequest<S> for WebJson<T>
where
    T: serde::de::DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(
        req: axum::extract::Request,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        match axum::Json::<T>::from_request(req, state).await {
            Ok(axum::Json(value)) => Ok(WebJson(value)),
            Err(rejection) => {
                let msg = rejection.body_text();
                Err(json_error(StatusCode::BAD_REQUEST, &msg))
            }
        }
    }
}

fn json_error(status: StatusCode, message: &str) -> Response {
    let mut resp = json_response(json!({ "error": message })).into_response();
    *resp.status_mut() = status;
    resp
}

/// Format an RFC 3339 timestamp as an HTTP-date (IMF-fixdate), if parseable.
pub(crate) fn http_date(rfc3339: &str) -> Option<String> {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .ok()
        .map(|dt| {
            dt.with_timezone(&chrono::Utc)
                .format("%a, %d %b %Y %H:%M:%S GMT")
                .to_string()
        })
}

/// Does an `If-None-Match` header value match `etag` (quoted) under the weak
/// comparison HTTP requires?
pub(crate) fn if_none_match_hits(header_value: &str, etag: &str) -> bool {
    let v = header_value.trim();
    if v == "*" {
        return true;
    }
    v.split(',').any(|t| {
        let t = t.trim();
        t.strip_prefix("W/").unwrap_or(t) == etag
    })
}

/// Read a folder's summary document and report (votes, is_json_object).
///
/// `votes` is the existing `votes` block, or `None` when the summary has never
/// been voted on. `is_json_object` says whether the document is a JSON object at
/// all — that, and not the presence of votes, decides whether the UI may offer
/// voting. A valid summary with no votes yet must still get buttons.
async fn read_summary_state(
    state: &WebState,
    bucket: &str,
    summary_key: &str,
) -> (Option<serde_json::Value>, bool) {
    let bytes = match state.engine.get_object(bucket, summary_key).await {
        Ok(b) => b,
        Err(_) => return (None, false),
    };
    let doc: serde_json::Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => return (None, false),
    };
    if !doc.is_object() {
        return (None, false);
    }
    let votes = doc
        .get("votes")
        .filter(|v| v.is_object())
        .cloned();
    (votes, true)
}

async fn list_buckets(State(state): State<WebState>) -> Response {
    match state.engine.list_all_buckets().await {
        Ok(buckets) => {
            let arr: Vec<serde_json::Value> = buckets
                .into_iter()
                .map(|b| json!({ "name": b.name, "created_at": b.created_at }))
                .collect();
            json_response(json!({
                "buckets": arr,
                // The UI uses this to show/hide delete controls.
                "write_enabled": state.write_enabled,
            }))
        }
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

#[derive(Deserialize)]
struct ListQuery {
    bucket: Option<String>,
    prefix: Option<String>,
}

async fn list_objects(
    State(state): State<WebState>,
    Query(q): Query<ListQuery>,
) -> Response {
    let bucket = match q.bucket {
        Some(b) if !b.is_empty() => b,
        _ => return json_error(StatusCode::BAD_REQUEST, "missing 'bucket' parameter"),
    };
    let prefix = q.prefix.filter(|p| !p.is_empty());

    // A large-but-bounded page: enough to group a folder's direct children.
    const MAX_KEYS: i64 = 100_000;
    let (objects, truncated) = match state
        .engine
        .list_objects_symlink_aware(&bucket, prefix.as_deref(), None, MAX_KEYS)
        .await
    {
        Ok(v) => v,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };

    let (mut prefixes, files) = crate::server::group_objects_by_prefix(&objects, prefix.as_deref());

    // Merge symlinked folders (tag folders) into the folder list, re-presented
    // under the link path when the requested prefix resolves through a symlink.
    let effective = match prefix.as_deref() {
        Some(p) => state
            .engine
            .resolve_list_prefix(&bucket, p)
            .ok()
            .flatten()
            .map(|(_link, target)| target)
            .unwrap_or_else(|| p.to_string()),
        None => String::new(),
    };
    let link_root = prefix
        .as_deref()
        .map(|p| {
            let t = p.trim_end_matches('/');
            if t.is_empty() {
                String::new()
            } else {
                format!("{}/", t)
            }
        })
        .unwrap_or_default();
    let mut symlink_set: Vec<String> = Vec::new();
    if let Ok(links) = state.engine.symlink_prefixes_under(&bucket, prefix.as_deref()) {
        for sp in links {
            let presented = if effective != link_root {
                match sp.strip_prefix(&effective) {
                    Some(rest) => format!("{}{}", link_root, rest),
                    None => sp.clone(),
                }
            } else {
                sp.clone()
            };
            symlink_set.push(presented.clone());
            if !prefixes.contains(&presented) {
                prefixes.push(presented);
            }
        }
    }

    // Resolve per-folder metadata (cover/summary/gif) in one batched query, and
    // derive child counts in-memory from the listing we already fetched — no
    // per-child-folder query at all. Metadata is kept only where recorded AND
    // the object still exists, so the UI degrades gracefully.
    let metas = state
        .engine
        .folder_meta_batch(&bucket, &prefixes)
        .unwrap_or_default();
    let list_prefix =
        crate::storage::metadata::normalize_prefix(prefix.as_deref().unwrap_or(""));
    let mut counts = crate::server::count_children_from_keys(
        &list_prefix,
        objects.iter().map(|o| o.key.as_str()),
    );
    // Symlinked (tag) folders are merged in from elsewhere and so are not in the
    // listing — resolve just those via the batched query so their badge stays
    // correct. Normally this set is empty (all real child folders come from the
    // listing), so the O(children) query cost is avoided on the hot path.
    {
        let missing: Vec<String> = prefixes
            .iter()
            .map(|p| crate::storage::metadata::normalize_prefix(p))
            .filter(|p| !counts.contains_key(p))
            .collect();
        if !missing.is_empty() {
            if let Ok(extra) = state.engine.count_children_batch(&bucket, &missing) {
                counts.extend(extra);
            }
        }
    }

    let prefixes_json: Vec<serde_json::Value> = prefixes
        .into_iter()
        .map(|p| {
            let norm = crate::storage::metadata::normalize_prefix(&p);
            let child_count = counts.get(&norm).copied().unwrap_or(0);
            let m = metas.get(&p);
            json!({
                "prefix": p,
                "cover_key": m.and_then(|m| m.cover_key.as_ref()),
                "summary_key": m.and_then(|m| m.summary_key.as_ref()),
                "preview_gif_key": m.and_then(|m| m.preview_gif_key.as_ref()),
                "last_modified": m.map(|m| m.last_modified).unwrap_or(0),
                "child_count": child_count,
                "is_symlink": symlink_set.contains(&p),
            })
        })
        .collect();
    let files_json: Vec<serde_json::Value> = files
        .iter()
        .map(|o: &&ObjectInfo| {
            json!({
                "key": o.key,
                "size": o.size,
                "last_modified": o.last_modified,
                "content_type": o.content_type,
            })
        })
        .collect();

    // The current folder's OWN metadata (cover/summary/gif), if any — the
    // UI renders a per-folder preview page from this.
    let folder_meta = {
        let p = prefix.as_deref().unwrap_or("").trim();
        let norm = if p.is_empty() {
            String::new()
        } else if p.ends_with('/') {
            p.to_string()
        } else {
            format!("{}/", p)
        };
        if norm.is_empty() {
            None
        } else {
            state
                .engine
                .folder_meta_batch(&bucket, std::slice::from_ref(&norm))
                .ok()
                .and_then(|m| m.get(&norm).cloned())
        }
    };
    // When the summary is JSON it may carry a `votes` object; surface it so the
    // detail page can render tallies without a second request. Best-effort: a
    // missing or non-JSON summary simply yields `null`.
    // Votes live in a sidecar at the folder root, so every folder can hold
    // them — including the bucket root and folders with no summary at all.
    let folder_norm = crate::storage::metadata::normalize_prefix(prefix.as_deref().unwrap_or(""));
    let folder_votes = vote_routes::read_votes(&state, &bucket, &folder_norm).await;
    // The folder object is always present (votes apply to any folder), even
    // when no cover/summary/gif metadata has been recorded.
    // Counts decide whether voting is offered: a folder that is itself a video
    // (files, no sub-folders) gets buttons; a container of video folders does
    // not, because a rating there would read as a rating of the collection.
    let folder_files = files_json.len() as i64;
    let folder_subdirs = prefixes_json.len() as i64;
    // The folder's main video, for the in-browser player on the detail page.
    // Only a leaf folder (an actual video folder) qualifies; a container of
    // video folders has no single video to show.
    // Prefer a browser-playable container (the remuxed .mp4) over the original
    // .mkv, so the inline player wins whenever both exist in the folder.
    let folder_video_key: Option<String> = if folder_files > 0 && folder_subdirs == 0 {
        let pick = |exts: &[&str]| {
            files
                .iter()
                .find(|o| {
                    let k = o.key.to_ascii_lowercase();
                    exts.iter().any(|ext| k.ends_with(ext))
                })
                .map(|o| o.key.clone())
        };
        pick(&[".mp4", ".webm", ".m4v", ".mov"]).or_else(|| {
            pick(&[".mkv", ".avi", ".flv", ".wmv", ".ts"])
        })
    } else {
        None
    };
    let folder_json = json!({
        "cover_key": folder_meta.as_ref().and_then(|m| m.cover_key.clone()),
        "summary_key": folder_meta.as_ref().and_then(|m| m.summary_key.clone()),
        "preview_gif_key": folder_meta.as_ref().and_then(|m| m.preview_gif_key.clone()),
        "video_key": folder_video_key,
        "last_modified": folder_meta.as_ref().map(|m| m.last_modified).unwrap_or(0),
        "votes": folder_votes,
        "file_count": folder_files,
        "subfolder_count": folder_subdirs,
    });

    json_response(json!({
        "bucket": bucket,
        "prefix": prefix.unwrap_or_default(),
        "prefixes": prefixes_json,
        "files": files_json,
        "folder": folder_json,
        "truncated": truncated,
    }))
}

/// Lightweight: immediate child folders under `prefix` (names only), for the
/// prev/next sibling nav. Replaces the UI's previous second full `/api/list` on
/// the parent folder.
async fn list_siblings(
    State(state): State<WebState>,
    Query(q): Query<ListQuery>,
) -> Response {
    let bucket = match q.bucket {
        Some(b) if !b.is_empty() => b,
        _ => return json_error(StatusCode::BAD_REQUEST, "missing 'bucket' parameter"),
    };
    let prefix = crate::storage::metadata::normalize_prefix(q.prefix.as_deref().unwrap_or(""));
    match state.engine.list_child_prefixes(&bucket, &prefix) {
        Ok(prefixes) => json_response(json!({ "bucket": bucket, "prefix": prefix, "prefixes": prefixes })),
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

#[derive(Deserialize)]
struct DownloadQuery {
    bucket: String,
    key: String,
}

#[derive(Deserialize)]
struct ThumbQuery {
    bucket: String,
    key: String,
    /// Requested size as `WIDTHxHEIGHT` (default 320x200). Each side must be
    /// 16–2048 and divisible by 4 or 5 (pCloud getthumblink constraint).
    size: Option<String>,
}

/// GET /api/thumb — a small, cached, server-side-generated preview of an image
/// object. Falls back to the full image (302 redirect to /api/download) when no
/// thumbnail can be produced, so `<img>` tags always resolve.
async fn thumb(State(state): State<WebState>, Query(q): Query<ThumbQuery>) -> Response {
    if q.bucket.is_empty() || q.key.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "missing 'bucket' or 'key' parameter");
    }
    let key = q.key.trim_end_matches('/');
    let size = q.size.as_deref().filter(|s| is_valid_thumb_size(s)).unwrap_or("320x200");

    match state.engine.thumbnail(&q.bucket, key, size).await {
        Ok(Some(bytes)) => {
            let ct = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
                "image/png"
            } else {
                "image/jpeg"
            };
            Response::builder()
                .header(header::CONTENT_TYPE, ct)
                .header(header::CONTENT_LENGTH, bytes.len().to_string())
                .header(header::CACHE_CONTROL, "private, max-age=86400")
                .body(axum::body::Body::from(bytes))
                .unwrap()
        }
        // No thumbnail available — redirect the browser to the full image.
        Ok(None) => {
            let dest = format!(
                "/api/download?{}",
                serde_urlencoded_lite(&[("bucket", &q.bucket), ("key", key)])
            );
            Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header(header::LOCATION, dest)
                .body(axum::body::Body::empty())
                .unwrap()
        }
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// Minimal `application/x-www-form-urlencoded` encoder for the redirect Location.
pub(crate) fn serde_urlencoded_lite(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", k, urlencoding(v)))
        .collect::<Vec<_>>()
        .join("&")
}

pub(crate) fn urlencoding(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

/// `WIDTHxHEIGHT` with both sides in a sane range (16..=4096). Anything else is
/// rejected and the handler falls back to a default size.
pub(crate) fn is_valid_thumb_size(size: &str) -> bool {
    let Some((w, h)) = size.split_once('x') else {
        return false;
    };
    let ok = |s: &str| s.parse::<u32>().map(|n| (16..=4096).contains(&n)).unwrap_or(false);
    ok(w) && ok(h)
}

async fn download(
    State(state): State<WebState>,
    Query(q): Query<DownloadQuery>,
    headers: HeaderMap,
) -> Response {
    if q.bucket.is_empty() || q.key.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "missing 'bucket' or 'key' parameter");
    }

    // VLC (and some other clients) append a trailing slash when opening a
    // stream URL whose path has no file extension (e.g. `/api/download`).
    // Strip it so the lookup matches the stored object key exactly.
    let key = q.key.trim_end_matches('/');
    if key.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "missing 'key' parameter");
    }

    let obj_info = match state.engine.head_object(&q.bucket, key).await {
        Ok(info) => info,
        Err(e) => return json_error(StatusCode::NOT_FOUND, &e.to_string()),
    };

    let total_len = obj_info.size as usize;
    let content_type = obj_info
        .content_type
        .unwrap_or_else(|| "application/octet-stream".to_string());

    // Advertise the charset for text content so UTF-8 subtitles render correctly.
    let content_type_header = match crate::server::serve_charset(obj_info.charset.as_deref(), Some(&content_type)) {
        Some(cs) => format!("{}; charset={}", content_type, cs),
        None => content_type.clone(),
    };

    // Optional Range support (lets browsers seek within a video).
    let range_val = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let parsed_range = range_val.and_then(|rv| crate::server::parse_range(rv, total_len));

    // Cache validators. The stored ETag is the blob's SHA-256 (single-blob
    // model), so it changes whenever the object changes. Revalidation (304)
    // saves a full pCloud fetch for covers/images the browser already has.
    let etag = format!("\"{}\"", obj_info.etag);
    let last_modified = http_date(&obj_info.last_modified);

    // Conditional GET — only for non-Range requests (Range is served as 206).
    if parsed_range.is_none() {
        let inm = headers.get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok());
        let ims = headers
            .get(header::IF_MODIFIED_SINCE)
            .and_then(|v| v.to_str().ok());
        let not_modified = match (inm, ims) {
            // If-None-Match takes precedence over If-Modified-Since (RFC 7232).
            (Some(inm), _) => if_none_match_hits(inm, &etag),
            (None, Some(ims)) => last_modified.as_deref() == Some(ims),
            (None, None) => false,
        };
        if not_modified {
            let mut b = Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::ETAG, &etag)
                .header(header::CACHE_CONTROL, "private, max-age=300");
            if let Some(lm) = &last_modified {
                b = b.header(header::LAST_MODIFIED, lm);
            }
            return b.body(axum::body::Body::empty()).unwrap();
        }
    }

    let content_length = match parsed_range {
        Some((start, end)) => end.saturating_sub(start),
        None => total_len,
    };

    use tokio::sync::mpsc;
    let (tx, rx) = mpsc::channel::<Result<Bytes, anyhow::Error>>(16);
    let engine = state.engine.clone();
    let b = q.bucket.clone();
    let k = key.to_string();

    tokio::task::spawn(async move {
        if let Err(e) = engine.get_object_stream(&b, &k, parsed_range, tx).await {
            // A browser that navigates away / cancels a seek drops the receiver.
            // That is routine, so log it at debug rather than as a backend error
            // (same classification the S3 handler uses).
            if crate::storage::pcloud::client::is_receiver_closed(&e) {
                tracing::debug!("web stream closed early by client for {}/{}: {}", b, k, e);
            } else {
                tracing::error!("web stream error for {}/{}: {}", b, k, e);
            }
        }
    });

    use tokio_stream::wrappers::ReceiverStream;
    let stream = Box::pin(ReceiverStream::new(rx));

    let filename = key
        .rsplit('/')
        .next()
        .unwrap_or(key)
        .to_string();
    // Serve text files inline so the browser renders them directly.
    let disposition = if crate::server::is_text_content_type(Some(&content_type)) {
        format!("inline; filename=\"{}\"", filename.replace('"', "_"))
    } else {
        format!("attachment; filename=\"{}\"", filename.replace('"', "_"))
    };

    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, &content_type_header)
        .header(header::CONTENT_LENGTH, content_length.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::ETAG, &etag)
        .header(header::CACHE_CONTROL, "private, max-age=300")
        .header(header::CONTENT_DISPOSITION, disposition);

    if let Some(lm) = &last_modified {
        response = response.header(header::LAST_MODIFIED, lm);
    }

    if let Some((start, end)) = parsed_range {
        response = response
            .header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{}", start, end.saturating_sub(1), total_len),
            )
            .status(StatusCode::PARTIAL_CONTENT);
    }

    response.body(axum::body::Body::from_stream(stream)).unwrap()
}
