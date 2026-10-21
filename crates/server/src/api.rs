//! HTTP 层（设计 §7.4）：/report（protobuf + HMAC）、/api/v1/*（只读 + 注册 + admin JWT）、
//! /internal/*（service token，供未来 glow-ai）、/healthz、/openapi.json、SPA 静态。
//! CORS：同源或显式白名单（移除旧 `CORS Any`）。

use axum::body::Body;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use glow_server_core::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::{OpenApi, ToSchema};

use crate::dto::*;

pub type AppState = Arc<AppInner>;

pub struct AppInner {
    pub ingest: IngestService,
    pub registry: Registry,
    pub query: SqlQueryService,
    pub store: Arc<SqliteStore>,
    pub health: Arc<glow_server_core::Health>,
    pub jwt_secret: Vec<u8>,
    pub admin_user: String,
    pub admin_pass: String,
    pub internal_token: String,
    /// 注册接口限速（设计 §7.4：一次性注册码 + 限速），按来源 IP。
    pub register_rate: RateLimiter,
    /// `static_spa=false`：不提供 SPA fallback（仅 API）。
    pub static_spa: bool,
}

/// 极简令牌桶（按 IP、固定时间窗）：防注册码爆破/滥用。
pub struct RateLimiter {
    limit: usize,
    window: std::time::Duration,
    hits: std::sync::Mutex<std::collections::HashMap<std::net::IpAddr, std::collections::VecDeque<std::time::Instant>>>,
}

impl RateLimiter {
    pub fn new(limit: usize, window_secs: u64) -> RateLimiter {
        RateLimiter {
            limit: limit.max(1),
            window: std::time::Duration::from_secs(window_secs.max(1)),
            hits: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// 允许则记录一次并返回 true。
    pub fn allow(&self, ip: std::net::IpAddr) -> bool {
        let now = std::time::Instant::now();
        let mut hits = self.hits.lock().expect("rate limiter poisoned");
        let q = hits.entry(ip).or_default();
        while q.front().is_some_and(|t| now.duration_since(*t) >= self.window) {
            q.pop_front();
        }
        if q.len() >= self.limit {
            return false;
        }
        q.push_back(now);
        true
    }
}

// ---------- DTO ----------

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RegisterReq {
    pub code: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RegisterResp {
    pub host_id: String,
    pub key_id: String,
    pub secret: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct AdminAuthReq {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AdminAuthResp {
    pub token: String,
    pub exp: u64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Health {
    pub ok: bool,
    pub version: String,
}

// ---------- OpenAPI ----------

#[derive(OpenApi)]
#[openapi(
    paths(
        register,
        admin_auth,
        admin_hosts,
        api_status,
        api_hosts,
        api_history,
        api_alerts,
        api_incidents,
        api_uptime,
        api_export,
        healthz
    ),
    components(schemas(
        RegisterReq,
        RegisterResp,
        AdminAuthReq,
        AdminAuthResp,
        Health,
        StatusResponse,
        HostSnapshotDto,
        DiskDto,
        NetQualityDto,
        CustomMetricDto,
        SysInfoDto,
        HostMetaDto,
        HistoryPointDto,
        HistoryWindowDto,
        AlertStateDto,
        IncidentDto,
        UptimeReportDto
    ))
)]
pub struct ApiDoc;

/// 导出 OpenAPI JSON（`glow-server --openapi`，CI 用它生成前端类型并做 diff）。
pub fn openapi_json() -> String {
    ApiDoc::openapi()
        .to_json()
        .unwrap_or_else(|e| format!("{{\"error\":\"{e}\"}}"))
}

pub fn router(state: AppState) -> Router {
    let public = Router::new()
        .route("/api/v1/status", get(api_status))
        .route("/api/v1/hosts", get(api_hosts))
        .route("/api/v1/history", get(api_history))
        .route("/api/v1/alerts", get(api_alerts))
        .route("/api/v1/incidents", get(api_incidents))
        .route("/api/v1/uptime", get(api_uptime))
        .route("/api/v1/export", get(api_export))
        .route("/api/v1/register", post(register))
        .route("/api/v1/admin/auth", post(admin_auth));

    let admin = Router::new()
        .route("/api/v1/admin/hosts", get(admin_hosts))
        .route_layer(axum::middleware::from_fn_with_state(state.clone(), admin_guard));

    let internal = Router::new()
        .route("/internal/status", get(api_status))
        .route("/internal/hosts", get(api_hosts))
        .route("/internal/history", get(api_history))
        .route("/internal/alerts", get(api_alerts))
        .route("/internal/incidents", get(api_incidents))
        .route("/internal/uptime", get(api_uptime))
        .route_layer(axum::middleware::from_fn_with_state(state.clone(), internal_guard));

    Router::new()
        .route("/report", post(report))
        .route("/healthz", get(healthz))
        .route("/openapi.json", get(openapi))
        .merge(public)
        .merge(admin)
        .merge(internal)
        .fallback(static_or_404)
        .with_state(state)
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct HistoryParams {
    #[serde(default)]
    pub host: Option<String>,
    pub start: i64,
    pub end: i64,
    #[serde(default)]
    pub granularity: Option<i64>,
    #[serde(default)]
    pub disks: bool,
    #[serde(default)]
    pub cursor: Option<i64>,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

fn default_limit() -> u32 {
    500
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct UptimeParams {
    pub host: String,
    #[serde(default)]
    pub range: Option<String>,
}

// ---------- 鉴权中间件 ----------

async fn admin_guard(
    State(state): State<AppState>,
    headers: HeaderMap,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let Some(token) = token else {
        return (StatusCode::UNAUTHORIZED, "missing bearer token").into_response();
    };
    if !verify_jwt(&state.jwt_secret, token) {
        return (StatusCode::UNAUTHORIZED, "invalid token").into_response();
    }
    next.run(req).await
}

async fn internal_guard(
    State(state): State<AppState>,
    headers: HeaderMap,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if state.internal_token.is_empty() {
        return (StatusCode::FORBIDDEN, "internal api disabled").into_response();
    }
    let provided = headers
        .get("x-service-token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if provided != state.internal_token {
        return (StatusCode::UNAUTHORIZED, "bad service token").into_response();
    }
    next.run(req).await
}

fn verify_jwt(secret: &[u8], token: &str) -> bool {
    use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
    decode::<serde_json::Value>(
        token,
        &DecodingKey::from_secret(secret),
        &Validation::new(Algorithm::HS256),
    )
    .is_ok()
}

pub fn issue_jwt(
    secret: &[u8],
    sub: &str,
    ttl_secs: u64,
) -> std::result::Result<(String, u64), jsonwebtoken::errors::Error> {
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let exp = now + ttl_secs;
    let claims = serde_json::json!({ "sub": sub, "exp": exp });
    let token = encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(secret),
    )?;
    Ok((token, exp))
}

// ---------- handlers ----------

async fn report(State(state): State<AppState>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if ct != "application/x-protobuf" {
        return (StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected application/x-protobuf").into_response();
    }
    let hdr = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string()
    };
    let ih = IngestHeaders {
        host_id: hdr(glow_protocol::hmac::HDR_HOST_ID),
        key_id: hdr(glow_protocol::hmac::HDR_KEY_ID),
        ts: headers
            .get(glow_protocol::hmac::HDR_TIMESTAMP)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        seq: headers
            .get(glow_protocol::hmac::HDR_SEQ)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        signature: hdr(glow_protocol::hmac::HDR_SIGNATURE),
    };
    if ih.host_id.is_empty() || ih.key_id.is_empty() || ih.signature.is_empty() {
        return (StatusCode::BAD_REQUEST, "missing auth headers").into_response();
    }
    match state.ingest.ingest(&body, &ih).await {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => match e {
            ServiceError::QueueFull => (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "1")],
                "queue full",
            )
                .into_response(),
            ServiceError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, e.to_string()).into_response(),
            ServiceError::Invalid(_) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
            other => {
                tracing::error!(error = %other, "ingest failed");
                (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()).into_response()
            }
        },
    }
}

/// POST /api/v1/register — 一次性注册码（v2：落库消费；按 IP 限速）
#[utoipa::path(post, path = "/api/v1/register", request_body = RegisterReq, responses((status = 200, body = RegisterResp)))]
async fn register(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Json(req): Json<RegisterReq>,
) -> Response {
    if !state.register_rate.allow(addr.ip()) {
        return (StatusCode::TOO_MANY_REQUESTS, "register rate limited").into_response();
    }
    match state.registry.register(&req.code, req.name.as_deref()).await {
        Ok(r) => (StatusCode::OK, Json(r)).into_response(),
        Err(e) => match e {
            ServiceError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, e.to_string()).into_response(),
            ServiceError::QueueFull => (StatusCode::TOO_MANY_REQUESTS, "queue full").into_response(),
            other => (StatusCode::BAD_REQUEST, other.to_string()).into_response(),
        },
    }
}

/// POST /api/v1/admin/auth — JWT
#[utoipa::path(post, path = "/api/v1/admin/auth", request_body = AdminAuthReq, responses((status = 200, body = AdminAuthResp)))]
async fn admin_auth(State(state): State<AppState>, Json(req): Json<AdminAuthReq>) -> Response {
    if req.username != state.admin_user || req.password != state.admin_pass {
        return (StatusCode::UNAUTHORIZED, "bad credentials").into_response();
    }
    match issue_jwt(&state.jwt_secret, &req.username, 7 * 86400) {
        Ok((token, exp)) => (StatusCode::OK, Json(AdminAuthResp { token, exp })).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/admin/hosts（JWT）
#[utoipa::path(get, path = "/api/v1/admin/hosts", responses((status = 200, body = [HostMetaDto])))]
async fn admin_hosts(State(state): State<AppState>) -> Response {
    match state.query.hosts_meta(&HostFilter::default()).await {
        Ok(v) => (
            StatusCode::OK,
            Json(v.iter().map(HostMetaDto::from).collect::<Vec<_>>()),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/status
#[utoipa::path(get, path = "/api/v1/status", responses((status = 200, body = StatusResponse)))]
async fn api_status(State(state): State<AppState>) -> Response {
    match state.query.current_snapshot().await {
        Ok(snaps) => {
            let updated = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            (
                StatusCode::OK,
                Json(StatusResponse {
                    updated,
                    servers: snaps.iter().map(HostSnapshotDto::from).collect(),
                }),
            )
                .into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/hosts
#[utoipa::path(get, path = "/api/v1/hosts", responses((status = 200, body = [HostMetaDto])))]
async fn api_hosts(State(state): State<AppState>) -> Response {
    match state.query.hosts_meta(&HostFilter::default()).await {
        Ok(v) => (
            StatusCode::OK,
            Json(v.iter().map(HostMetaDto::from).collect::<Vec<_>>()),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/history
#[utoipa::path(get, path = "/api/v1/history", responses((status = 200, body = HistoryWindowDto)))]
async fn api_history(State(state): State<AppState>, Query(p): Query<HistoryParams>) -> Response {
    let gran = p.granularity.map(Granularity::from_secs);
    let q = HistoryQuery {
        host: p.host,
        start: p.start,
        end: p.end,
        granularity: gran,
        disks: p.disks,
        cursor: p.cursor,
        limit: p.limit,
    };
    match state.query.history(q).await {
        Ok(v) => (StatusCode::OK, Json(HistoryWindowDto::from(&v))).into_response(),
        Err(e) => match e {
            ServiceError::NotFound(_) => (StatusCode::NOT_FOUND, e.to_string()).into_response(),
            other => (StatusCode::BAD_REQUEST, other.to_string()).into_response(),
        },
    }
}

/// GET /api/v1/alerts
#[utoipa::path(get, path = "/api/v1/alerts", responses((status = 200, body = [AlertStateDto])))]
async fn api_alerts(State(state): State<AppState>) -> Response {
    match state.query.list_alerts(&AlertQuery::default()).await {
        Ok(v) => (
            StatusCode::OK,
            Json(v.iter().map(AlertStateDto::from).collect::<Vec<_>>()),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/incidents
#[utoipa::path(get, path = "/api/v1/incidents", responses((status = 200, body = [IncidentDto])))]
async fn api_incidents(State(state): State<AppState>) -> Response {
    match state.query.list_incidents(&IncidentQuery::default()).await {
        Ok(v) => (
            StatusCode::OK,
            Json(v.iter().map(IncidentDto::from).collect::<Vec<_>>()),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/uptime?host=&range=day|month|year
#[utoipa::path(get, path = "/api/v1/uptime", responses((status = 200, body = UptimeReportDto)))]
async fn api_uptime(State(state): State<AppState>, Query(p): Query<UptimeParams>) -> Response {
    let range = match p.range.as_deref() {
        Some("month") => UptimeRange::Month,
        Some("year") => UptimeRange::Year,
        _ => UptimeRange::Day,
    };
    match state.query.uptime(UptimeQuery { host: p.host, range }).await {
        Ok(v) => (StatusCode::OK, Json(UptimeReportDto::from(&v))).into_response(),
        Err(e) => match e {
            ServiceError::NotFound(_) => (StatusCode::NOT_FOUND, e.to_string()).into_response(),
            other => (StatusCode::BAD_REQUEST, other.to_string()).into_response(),
        },
    }
}

/// GET /api/v1/export?format=csv — text/csv 分块流式（非 SSE）
#[utoipa::path(get, path = "/api/v1/export", responses((status = 200, content_type = "text/csv")))]
async fn api_export(State(state): State<AppState>, Query(p): Query<HistoryParams>) -> Response {
    // 简化：CSV 流式查询参数与 history 一致（start/end/host/granularity 必填）
    let gran = p.granularity.map(Granularity::from_secs);
    let q = HistoryQuery {
        host: p.host,
        start: p.start,
        end: p.end,
        granularity: gran,
        disks: p.disks,
        cursor: p.cursor,
        limit: p.limit,
    };
    match state.query.export_csv(q).await {
        Ok(stream) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/csv; charset=utf-8")
            .header(header::CONTENT_DISPOSITION, "attachment; filename=\"export.csv\"")
            .body(Body::from_stream(stream))
            .unwrap()
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// GET /healthz — DB 可读 + 聚合心跳新鲜（设计 §3.9：DB 可写/聚合心跳）
#[utoipa::path(get, path = "/healthz", responses((status = 200, body = Health)))]
async fn healthz(State(state): State<AppState>) -> Response {
    let db_ok = state
        .store
        .read()
        .map(|c| c.query_row("SELECT 1", [], |r| r.get::<_, i64>(0)).is_ok())
        .unwrap_or(false);
    let now = glow_server_core::time::now_seconds();
    // 聚合 tick 默认 60s：超过 5 个周期无心跳视为异常（启动初期 never → 不判失败）
    let ok = db_ok && state.health.agg_fresh(now, 300);
    (
        if ok {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(Health {
            ok,
            version: env!("CARGO_PKG_VERSION").into(),
        }),
    )
        .into_response()
}

async fn openapi() -> Response {
    match ApiDoc::openapi().to_json() {
        Ok(spec) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(spec))
            .unwrap()
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

// ---------- static SPA ----------
// 运行时发现（编译期不依赖 web/dist，`cargo build` 立即可用）：
// 查找顺序 GLOW_STATIC_DIR 环境变量 → 可执行文件相对路径 → CWD → 系统路径；
// 均无 dist 时回退到内置最小页面（提示 `pnpm build`）。

const FALLBACK_HTML: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../web/static-fallback/index.html"
));

fn static_root() -> Option<std::path::PathBuf> {
    let mut candidates: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(dir) = std::env::var("GLOW_STATIC_DIR") {
        candidates.push(std::path::PathBuf::from(dir));
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            // target/debug/ 或 target/release/ 下的可执行文件 → 仓库根
            candidates.push(dir.join("../../web/dist"));
            candidates.push(dir.join("../../../../web/dist"));
        }
    }
    candidates.push(std::path::PathBuf::from("web/dist"));
    candidates.push(std::path::PathBuf::from("/usr/share/glow/web"));
    candidates.into_iter().find(|p| p.join("index.html").is_file())
}

async fn static_or_404(State(state): State<AppState>, uri: axum::http::Uri) -> Response {
    if !state.static_spa {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    static_handler(uri).await
}

async fn static_handler(uri: axum::http::Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    let path = if path.is_empty() { "index.html" } else { path };
    // 防目录穿越
    if path.contains("..") {
        return (StatusCode::BAD_REQUEST, "bad path").into_response();
    }
    if let Some(root) = static_root() {
        let full = root.join(path);
        if let Ok(data) = std::fs::read(&full) {
            let mime = mime_guess::from_path(&full).first_or_octet_stream();
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime.as_ref())
                .body(Body::from(data))
                .unwrap()
                .into_response();
        }
        // SPA fallback：未命中路由回退 index.html
        if let Ok(data) = std::fs::read(root.join("index.html")) {
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
                .body(Body::from(data))
                .unwrap()
                .into_response();
        }
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(Body::from(FALLBACK_HTML))
        .unwrap()
        .into_response()
}
