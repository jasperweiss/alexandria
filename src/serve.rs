//! Local web UI. Static files are embedded from `web/dist` (built by `build.rs`).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rusqlite::Connection;
use rust_embed::Embed;
use serde::{Deserialize, Serialize};

use crate::db::{init_schema, open_db};
use crate::download::{list_bulk_downloads, list_direct_downloads};
use crate::download::format_byte_size_iec;
use crate::search::{
    archive_pack_bytes, parse_search_filter, search_direct_files_filtered, show_record,
};
use crate::web_download::{content_disposition, download_file_name, DownloadHub, DownloadProgress};

#[derive(Embed)]
#[folder = "web/dist"]
struct Assets;

struct AppState {
    db: Mutex<Connection>,
    db_path: PathBuf,
    bind: SocketAddr,
    hub: Arc<DownloadHub>,
}

pub async fn run(db_path: PathBuf, bind: SocketAddr, open: bool) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let addr = listener.local_addr()?;
    let state = Arc::new(build_state(db_path, addr)?);
    let app = router(Arc::clone(&state));
    let url = format!("http://{addr}");
    println!("Alexandria is listening on {url}");
    if open {
        open_browser(&url);
    }
    let shutdown_state = Arc::clone(&state);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            if tokio::signal::ctrl_c().await.is_err() {
                return;
            }
            // Tokio leaves its SIGINT handler installed, so a shutdown that
            // waits on a torrent stream never restores the default quit.
            // Exit the process instead of waiting that out.
            eprintln!("Stopping…");
            let scratch = shutdown_state.hub.scratch_path();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(2));
                let _ = std::fs::remove_dir_all(scratch);
                std::process::exit(130);
            });
            tokio::spawn(async {
                if tokio::signal::ctrl_c().await.is_ok() {
                    std::process::exit(130);
                }
            });
            let _ = tokio::time::timeout(
                Duration::from_millis(500),
                shutdown_state.hub.shutdown(),
            )
            .await;
            let _ = std::fs::remove_dir_all(shutdown_state.hub.scratch_path());
            std::process::exit(130);
        })
        .await?;
    let _ = tokio::time::timeout(Duration::from_secs(1), state.hub.shutdown()).await;
    Ok(())
}

fn build_state(db_path: PathBuf, bind: SocketAddr) -> anyhow::Result<AppState> {
    let conn = open_db(&db_path)?;
    init_schema(&conn)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    Ok(AppState {
        db: Mutex::new(conn),
        db_path,
        bind,
        hub: DownloadHub::new()?,
    })
}

fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/search", get(search))
        .route("/api/downloads", post(prepare_download))
        .route("/api/downloads/{token}/status", get(download_status))
        .route(
            "/api/downloads/{token}",
            get(download_file).delete(cancel_download),
        )
        .fallback(asset)
        .with_state(state)
}

#[derive(Serialize)]
struct HealthBody {
    db_path: String,
    bind: String,
    records: i64,
}

async fn health(State(state): State<Arc<AppState>>) -> Result<Json<HealthBody>, ApiError> {
    let records = {
        let conn = state.db.lock().unwrap_or_else(|err| err.into_inner());
        conn.query_row("SELECT COUNT(*) FROM records", [], |row| row.get(0))
            .map_err(|err| ApiError::internal(err.to_string()))?
    };
    Ok(Json(HealthBody {
        db_path: state.db_path.display().to_string(),
        bind: state.bind.to_string(),
        records,
    }))
}

#[derive(Deserialize)]
struct SearchParams {
    q: Option<String>,
    limit: Option<usize>,
    extension: Option<String>,
    language: Option<String>,
}

async fn search(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<SearchParams>,
) -> Result<Json<Vec<crate::search::SearchHit>>, ApiError> {
    forbid_cross_site(&headers, state.bind)?;
    let query = params.q.unwrap_or_default();
    if query.trim().is_empty() {
        return Ok(Json(Vec::new()));
    }
    let limit = params.limit.unwrap_or(40).clamp(1, 100);
    let extension = parse_search_filter(params.extension.as_deref())
        .map_err(|_| ApiError::bad_request("invalid file type"))?;
    let language = parse_search_filter(params.language.as_deref())
        .map_err(|_| ApiError::bad_request("invalid language"))?;
    let conn = state.db.lock().unwrap_or_else(|err| err.into_inner());
    let hits = search_direct_files_filtered(
        &conn,
        query.trim(),
        limit,
        extension.as_deref(),
        language.as_deref(),
    )
    .map_err(|err| ApiError::internal(err.to_string()))?;
    Ok(Json(hits))
}

#[derive(Deserialize)]
struct PrepareBody {
    id: String,
}

#[derive(Serialize)]
struct PrepareResponse {
    url: String,
    filename: String,
    bytes: Option<u64>,
}

async fn prepare_download(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<PrepareBody>,
) -> Result<Json<PrepareResponse>, ApiError> {
    forbid_cross_site(&headers, state.bind)?;
    let id = body.id.trim();
    if id.is_empty() {
        return Err(ApiError::bad_request("missing record id"));
    }
    let (candidates, title) = {
        let conn = state.db.lock().unwrap_or_else(|err| err.into_inner());
        let mut candidates = list_direct_downloads(&conn, id)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        if candidates.is_empty() {
            candidates = list_bulk_downloads(&conn, id)
                .map_err(|err| ApiError::internal(err.to_string()))?;
        }
        if candidates.is_empty() {
            if let Some(bytes) = archive_pack_bytes(&conn, id)
                .map_err(|err| ApiError::internal(err.to_string()))?
            {
                return Err(ApiError::bad_request(format!(
                    "This requires {} to be downloaded.",
                    format_byte_size_iec(bytes as u64)
                )));
            }
            return Err(ApiError::not_found(format!(
                "no download for {id} — it needs an individual torrent file and a magnet"
            )));
        }
        let title = show_record(&conn, id)
            .map_err(|err| ApiError::internal(err.to_string()))?
            .and_then(|record| record.title);
        (candidates, title)
    };
    let mut skipped: Option<crate::web_download::DownloadError> = None;
    for resolved in candidates {
        let filename = download_file_name(
            title.as_deref(),
            &resolved.record_id,
            resolved.extension.as_deref(),
        );
        match state.hub.prepare(resolved, filename).await {
            Ok(prepared) => {
                return Ok(Json(PrepareResponse {
                    url: format!("/api/downloads/{}", prepared.token),
                    filename: prepared.filename,
                    bytes: prepared.bytes,
                }));
            }
            Err(err) if err.try_another() => skipped = Some(err),
            Err(err) => return Err(err.into()),
        }
    }
    Err(skipped
        .unwrap_or_else(|| {
            crate::web_download::DownloadError::NotFound(format!(
                "no download for {id} — it needs an individual torrent file and a magnet"
            ))
        })
        .into())
}

async fn download_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Result<Json<DownloadProgress>, ApiError> {
    forbid_cross_site(&headers, state.bind)?;
    if !valid_download_token(&token) {
        return Err(ApiError::not_found("download link expired"));
    }
    Ok(Json(state.hub.status(&token)?))
}

async fn cancel_download(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Result<StatusCode, ApiError> {
    forbid_cross_site(&headers, state.bind)?;
    if !valid_download_token(&token) {
        return Err(ApiError::not_found("download link expired"));
    }
    state.hub.cancel(&token);
    Ok(StatusCode::NO_CONTENT)
}

async fn download_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Result<Response, ApiError> {
    forbid_cross_site(&headers, state.bind)?;
    if !valid_download_token(&token) {
        return Err(ApiError::not_found("download link expired"));
    }
    let opened = state.hub.open(&token).await?;
    let disposition = content_disposition(&opened.filename);
    let mut response = HeaderMap::new();
    response.insert(
        header::CONTENT_TYPE,
        header_value(&opened.content_type, "application/octet-stream"),
    );
    response.insert(
        header::CONTENT_DISPOSITION,
        header_value(&disposition, "attachment"),
    );
    response.insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    if let Some(len) = opened.content_length {
        response.insert(
            header::CONTENT_LENGTH,
            header_value(&len.to_string(), "0"),
        );
    }
    Ok((response, Body::from_stream(opened.body)).into_response())
}

async fn asset(uri: Uri) -> Response {
    let raw = uri.path().trim_start_matches('/');
    if raw.contains("..") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = if raw.is_empty() { "index.html" } else { raw };
    match Assets::get(path) {
        Some(file) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            let cache = if path.ends_with(".html") {
                "no-cache"
            } else {
                "public, max-age=31536000, immutable"
            };
            Response::builder()
                .header(header::CONTENT_TYPE, mime.as_ref())
                .header(header::CACHE_CONTROL, cache)
                .body(Body::from(file.data.to_vec()))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn valid_download_token(token: &str) -> bool {
    token.len() == 32 && token.chars().all(|ch| ch.is_ascii_hexdigit())
}

fn header_value(value: &str, fallback: &'static str) -> axum::http::HeaderValue {
    axum::http::HeaderValue::from_str(value)
        .unwrap_or_else(|_| axum::http::HeaderValue::from_static(fallback))
}

fn forbid_cross_site(headers: &HeaderMap, bind: SocketAddr) -> Result<(), ApiError> {
    if let Some(site) = headers.get("sec-fetch-site").and_then(|value| value.to_str().ok()) {
        if site == "cross-site" || site == "same-site" {
            return Err(ApiError::forbidden());
        }
    }
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|value| value.to_str().ok()) {
        if !origin_matches(origin, bind) {
            return Err(ApiError::forbidden());
        }
    }
    Ok(())
}

fn origin_matches(origin: &str, bind: SocketAddr) -> bool {
    let Some(rest) = origin.strip_prefix("http://") else {
        return false;
    };
    let Some((host, port)) = rest.rsplit_once(':') else {
        return false;
    };
    if port != bind.port().to_string() {
        return false;
    }
    host == bind.ip().to_string() || host == "localhost" || host == "127.0.0.1" || host == "[::1]"
}

fn open_browser(url: &str) {
    let mut command = if cfg!(target_os = "macos") {
        std::process::Command::new("open")
    } else {
        std::process::Command::new("xdg-open")
    };
    match command.arg(url).spawn() {
        Ok(mut child) => {
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
        Err(err) => eprintln!("could not open browser: {err}"),
    }
}

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn forbidden() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: "cross-site request rejected".into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }
}

impl From<crate::web_download::DownloadError> for ApiError {
    fn from(err: crate::web_download::DownloadError) -> Self {
        let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        Self {
            status,
            message: err.message(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = Json(serde_json::json!({ "error": self.message }));
        (self.status, body).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::elastic::{ingest_elastic_path, ElasticIngestOptions, ElasticInputFormat};
    use crate::torrents::ingest_torrents_path;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use std::path::Path;
    use tower::ServiceExt;

    fn fixture_state() -> Arc<AppState> {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let conn = open_db(&db_path).unwrap();
        init_schema(&conn).unwrap();
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        ingest_torrents_path(&conn, &fixtures.join("torrents_sample.json")).unwrap();
        ingest_elastic_path(
            &conn,
            &fixtures.join("elastic_sample.json"),
            ElasticInputFormat::SingleJson,
            false,
            false,
            false,
            None,
            None,
            ElasticIngestOptions::default(),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO records (id, title, author, extension) VALUES ('nmagnet', 'No Magnet', 'Nobody', 'pdf')",
            [],
        )
        .unwrap();
        // Persist the directory: the connection still points at this file.
        let _kept = dir.keep();
        Arc::new(AppState {
            db: Mutex::new(conn),
            db_path,
            bind: "127.0.0.1:8080".parse().unwrap(),
            hub: DownloadHub::new().unwrap(),
        })
    }

    async fn body_text(response: Response) -> String {
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn empty_search_returns_nothing() {
        let app = router(fixture_state());
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=%20%20")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body_text(response).await, "[]");
    }

    #[tokio::test]
    async fn search_returns_fixture_hit() {
        let app = router(fixture_state());
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=QuokkaFixture")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let text = body_text(response).await;
        let hits: Vec<crate::search::SearchHit> = serde_json::from_str(&text).unwrap();
        assert!(hits.iter().any(|hit| {
            hit.title.contains("QuokkaFixture")
                && hit.year == "1927"
                && hit.language == "en"
                && hit.downloadable
                && hit.archive_bytes.is_none()
                && !hit.large_piece
                && hit.isbns == ["9781234567897"]
        }));
    }

    #[tokio::test]
    async fn search_filters_extension_and_language() {
        let app = router(fixture_state());
        let matched = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=QuokkaFixture&extension=zip&language=en")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(matched.status(), StatusCode::OK);
        let hits: Vec<crate::search::SearchHit> =
            serde_json::from_str(&body_text(matched).await).unwrap();
        assert!(hits.iter().any(|hit| hit.title.contains("QuokkaFixture")));

        let other_type = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=QuokkaFixture&extension=pdf")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body_text(other_type).await, "[]");

        let other_language = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=QuokkaFixture&language=nl")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body_text(other_language).await, "[]");

        let rejected = app
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=QuokkaFixture&extension=pdf%2Fepub")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn prepare_without_magnet_is_not_found() {
        let app = router(fixture_state());
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/downloads")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"id":"nmagnet"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let text = body_text(response).await;
        assert!(text.contains("no download"), "{text}");
    }

    #[tokio::test]
    async fn archive_pack_is_listed_and_refused_with_its_size() {
        let state = fixture_state();
        {
            let conn = state.db.lock().unwrap();
            conn.execute(
                "INSERT INTO records (id, title, author, extension, language, filesize, search_text) \
                 VALUES ('packed', 'PackedArchiveFixture', 'Author', 'epub', 'en', 100, 'PackedArchiveFixture')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO torrents (display_name, btih, magnet_link, num_files, data_size) \
                 VALUES ('pack.torrent', 'pack', 'magnet:?xt=urn:btih:pack', 1, 5000000000)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO record_files (record_id, torrent_display_name, path_in_torrent, magnet_link) \
                 VALUES ('packed', 'pack.torrent', '12345', 'magnet:?xt=urn:btih:pack')",
                [],
            )
            .unwrap();
        }
        let app = router(state);
        let listed = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/search?q=PackedArchiveFixture")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(listed.status(), StatusCode::OK);
        let hits: Vec<crate::search::SearchHit> =
            serde_json::from_str(&body_text(listed).await).unwrap();
        assert_eq!(hits.len(), 1);
        assert!(hits[0].downloadable);
        assert_eq!(hits[0].archive_bytes, Some(5_000_000_000));

        let refused = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/downloads")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"id":"packed"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
        let text = body_text(refused).await;
        assert!(
            text.contains("This requires 4.66 GiB to be downloaded."),
            "{text}"
        );
    }

    #[tokio::test]
    async fn cross_origin_prepare_is_rejected() {
        let app = router(fixture_state());
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/downloads")
                    .header("content-type", "application/json")
                    .header("origin", "http://evil.example:8080")
                    .body(Body::from(r#"{"id":"nmagnet"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn unknown_download_status_is_not_found() {
        let app = router(fixture_state());
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/downloads/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn cross_origin_status_is_rejected() {
        let app = router(fixture_state());
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/downloads/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/status")
                    .header("origin", "http://evil.example:8080")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn index_is_served() {
        let app = router(fixture_state());
        let response = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let text = body_text(response).await;
        assert!(text.contains("Alexandria"), "{text}");
    }
}
