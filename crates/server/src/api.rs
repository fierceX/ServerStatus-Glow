//! HTTP 层（设计 §7.4）：/report（protobuf + HMAC）、/api/v1/*（只读 + 注册 + admin JWT）、
//! /internal/*（service token，供未来 glow-ai）、/healthz、/openapi.json、SPA 静态。
//! CORS：同源或显式白名单（移除旧 `CORS Any`）。

use axum::body::Body;
use axum::extract::{ConnectInfo, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use glow_server_core::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::{OpenApi, ToSchema};

use crate::dto::*;
use glow_server_core::alert::store as alert_store;
use glow_server_core::alert::{metric_value, scope_matches, HostView};

pub type AppState = Arc<AppInner>;

pub struct AppInner {
    pub ingest: IngestService,
    pub registry: Registry,
    pub query: SqlQueryService,
    pub store: Arc<SqliteStore>,
    /// 写队列（M3/M4 admin CRUD 使用）
    pub queue: WriteQueue,
    pub health: Arc<glow_server_core::Health>,
    pub jwt_secret: Vec<u8>,
    pub admin_user: String,
    pub admin_pass: String,
    pub internal_token: String,
    /// 注册接口限速（设计 §7.4：一次性注册码 + 限速），按来源 IP。
    pub register_rate: RateLimiter,
    /// 登录失败限速（按来源 IP；仅失败计数，成功后清零）。
    pub auth_rate: RateLimiter,
    /// 受信反向代理 IP/CIDR；仅直连 peer 命中时才采信 X-Forwarded-For。
    pub trusted_proxies: Vec<String>,
    /// 已配置的通知渠道（name, kind；来源 config.toml，无敏感信息）
    pub configured_channels: Vec<(String, String)>,
    /// `static_spa=false`：不提供 SPA fallback（仅 API）。
    pub static_spa: bool,
    pub metrics: Arc<crate::metrics::Metrics>,
    pub db_path: Option<std::path::PathBuf>,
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

    pub fn window_secs(&self) -> u64 {
        self.window.as_secs()
    }

    fn prune_key(
        q: &mut std::collections::VecDeque<std::time::Instant>,
        now: std::time::Instant,
        window: std::time::Duration,
    ) {
        while q.front().is_some_and(|t| now.duration_since(*t) >= window) {
            q.pop_front();
        }
    }

    /// 清理过期条目，避免按 IP 的 map 无界增长。
    fn prune_all(
        hits: &mut std::collections::HashMap<std::net::IpAddr, std::collections::VecDeque<std::time::Instant>>,
        now: std::time::Instant,
        window: std::time::Duration,
    ) {
        hits.retain(|_, q| {
            Self::prune_key(q, now, window);
            !q.is_empty()
        });
    }

    /// 允许则记录一次并返回 true。
    pub fn allow(&self, ip: std::net::IpAddr) -> bool {
        let now = std::time::Instant::now();
        let mut hits = self.hits.lock().expect("rate limiter poisoned");
        if hits.len() > 256 {
            Self::prune_all(&mut hits, now, self.window);
        }
        let q = hits.entry(ip).or_default();
        Self::prune_key(q, now, self.window);
        if q.len() >= self.limit {
            return false;
        }
        q.push_back(now);
        true
    }

    /// 该 IP 当前是否已达到失败上限（不记录本次）。
    pub fn is_limited(&self, ip: std::net::IpAddr) -> bool {
        let now = std::time::Instant::now();
        let mut hits = self.hits.lock().expect("rate limiter poisoned");
        if hits.len() > 256 {
            Self::prune_all(&mut hits, now, self.window);
        }
        let Some(q) = hits.get_mut(&ip) else {
            return false;
        };
        Self::prune_key(q, now, self.window);
        if q.is_empty() {
            hits.remove(&ip);
            return false;
        }
        q.len() >= self.limit
    }

    /// 记录一次失败（用于登录失败限速）。
    pub fn record_failure(&self, ip: std::net::IpAddr) {
        let now = std::time::Instant::now();
        let mut hits = self.hits.lock().expect("rate limiter poisoned");
        if hits.len() > 256 {
            Self::prune_all(&mut hits, now, self.window);
        }
        let q = hits.entry(ip).or_default();
        Self::prune_key(q, now, self.window);
        q.push_back(now);
    }

    /// 成功后清空该 IP 的失败记录。
    pub fn clear(&self, ip: std::net::IpAddr) {
        self.hits.lock().expect("rate limiter poisoned").remove(&ip);
    }
}

/// 恒定时间比较（长度不等立即返回 false；等长时逐字节恒时比较）。
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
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
        healthz,
        metrics,
        admin_rules_list,
        admin_rules_create,
        admin_rules_update,
        admin_rules_delete,
        admin_rules_dry_run,
        admin_silences_list,
        admin_silences_create,
        admin_silence_delete,
        admin_maintenance_list,
        admin_maintenance_create,
        admin_maintenance_delete,
        admin_host_create,
        admin_host_update,
        admin_host_delete,
        admin_users_list,
        admin_users_create,
        admin_users_delete,
        admin_users_api_key,
        admin_audit_list,
        admin_channels_list,
        api_probes,
        api_maintenance,
        admin_probes_list,
        admin_probes_upsert,
        admin_probes_delete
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
        VnstatDto,
        HostMetaDto,
        HistoryPointDto,
        HistoryWindowDto,
        AlertStateDto,
        IncidentDto,
        UptimeReportDto,
        RuleDto,
        RuleReq,
        DryRunDto,
        DryRunHostDto,
        WindowDto,
        WindowReq,
        HostCreateReq,
        HostUpdateReq,
        UserCreateReq,
        UserDto,
        ApiKeyDto,
        AuditDto,
        ProbeReq,
        ProbeDto,
        ProbeLatestDto,
        ProbeResultDto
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
        .route("/api/v1/probes", get(api_probes))
        .route("/api/v1/maintenance", get(api_maintenance))
        .route("/api/v1/export", get(api_export))
        .route("/api/v1/register", post(register))
        .route("/api/v1/admin/auth", post(admin_auth));

    let admin = Router::new()
        .route("/api/v1/admin/hosts", get(admin_hosts))
        .route("/api/v1/admin/rules", get(admin_rules_list).post(admin_rules_create))
        .route(
            "/api/v1/admin/rules/{id}",
            patch(admin_rules_update).delete(admin_rules_delete),
        )
        .route("/api/v1/admin/rules/{id}/dry-run", post(admin_rules_dry_run))
        .route(
            "/api/v1/admin/silences",
            get(admin_silences_list).post(admin_silences_create),
        )
        .route("/api/v1/admin/silences/{id}", delete(admin_silence_delete))
        .route(
            "/api/v1/admin/maintenance",
            get(admin_maintenance_list).post(admin_maintenance_create),
        )
        .route("/api/v1/admin/maintenance/{id}", delete(admin_maintenance_delete))
        .route("/api/v1/admin/hosts", post(admin_host_create))
        .route(
            "/api/v1/admin/hosts/{id}",
            patch(admin_host_update).delete(admin_host_delete),
        )
        .route("/api/v1/admin/users", get(admin_users_list).post(admin_users_create))
        .route("/api/v1/admin/users/{id}", delete(admin_users_delete))
        .route("/api/v1/admin/users/{id}/api-key", post(admin_users_api_key))
        .route("/api/v1/admin/audit", get(admin_audit_list))
        .route("/api/v1/admin/channels", get(admin_channels_list))
        .route("/api/v1/admin/probes", get(admin_probes_list).post(admin_probes_upsert))
        .route("/api/v1/admin/probes/{id}", delete(admin_probes_delete))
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
        .route("/metrics", get(metrics))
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
    /// 导出类型：history|disks|net_quality|custom（仅 /export 使用）
    #[serde(default)]
    pub kind: Option<String>,
    /// 导出格式：仅 csv（仅 /export 使用；省略默认 csv）
    #[serde(default)]
    pub format: Option<String>,
}

fn default_limit() -> u32 {
    500
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct AlertsParams {
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default = "default_alert_limit")]
    pub limit: u32,
}

fn default_alert_limit() -> u32 {
    100
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct IncidentsParams {
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default = "default_alert_limit")]
    pub limit: u32,
    #[serde(default)]
    pub offset: u32,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct UptimeParams {
    pub host: String,
    #[serde(default)]
    pub range: Option<String>,
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub struct Claims {
    pub sub: String,
    #[serde(default = "default_role")]
    pub role: String,
    /// 仅 viewer 生效的 host 分组范围（逗号分隔 group_id）；空 = 无可见主机。
    #[serde(default)]
    pub group_scope: String,
    pub exp: u64,
}

fn default_role() -> String {
    "admin".into()
}

/// 已鉴权主体（JWT 或 API key），由 `admin_guard` 注入请求扩展。
#[derive(Debug, Clone)]
pub struct AdminActor {
    pub name: String,
    pub role: String,
    pub group_scope: String,
}

impl AdminActor {
    pub fn is_admin(&self) -> bool {
        self.role == "admin"
    }

    /// viewer 的允许分组集合；admin 返回 None（不受限）。
    /// viewer 的 group_scope 为空时返回空集合（按最小权限默认不可见任何主机）。
    pub fn group_scope_set(&self) -> Option<std::collections::HashSet<String>> {
        if self.is_admin() {
            return None;
        }
        Some(
            self.group_scope
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect(),
        )
    }
}

/// 可选的客户端 IP（TLS 路径由 `tls.rs` 向请求扩展注入 `ConnectInfo`）。
/// 仅当直连 peer 命中 `trusted_proxies` 时才采信 `X-Forwarded-For`（从右向左跳过受信代理）。
pub struct ClientIp(pub Option<std::net::IpAddr>);

fn peer_is_trusted(ip: std::net::IpAddr, trusted: &[String]) -> bool {
    trusted
        .iter()
        .any(|e| glow_server_core::config::ip_matches_trusted_entry(ip, e))
}

/// 从 `X-Forwarded-For` 提取客户端 IP：从右向左跳过受信代理，取第一个非受信地址；
/// 若全部为受信代理则取最左地址。
pub(crate) fn client_ip_from_xff(header: &str, trusted: &[String]) -> Option<std::net::IpAddr> {
    let addrs: Vec<std::net::IpAddr> = header
        .split(',')
        .filter_map(|s| s.trim().parse::<std::net::IpAddr>().ok())
        .collect();
    if addrs.is_empty() {
        return None;
    }
    addrs
        .iter()
        .rev()
        .find(|ip| !peer_is_trusted(**ip, trusted))
        .copied()
        .or_else(|| addrs.first().copied())
}

impl axum::extract::FromRequestParts<AppState> for ClientIp {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &AppState,
    ) -> std::result::Result<Self, Self::Rejection> {
        let peer = parts
            .extensions
            .get::<ConnectInfo<std::net::SocketAddr>>()
            .map(|c| c.0.ip());
        let ip = match peer {
            Some(p) if !state.trusted_proxies.is_empty() && peer_is_trusted(p, &state.trusted_proxies) => parts
                .headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .and_then(|h| client_ip_from_xff(h, &state.trusted_proxies))
                .or(Some(p)),
            other => other,
        };
        Ok(ClientIp(ip))
    }
}

// ---------- 鉴权中间件 ----------

async fn admin_guard(
    State(state): State<AppState>,
    headers: HeaderMap,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let actor = if let Some(token) = bearer {
        match verify_jwt(&state.jwt_secret, token) {
            Some(actor) => actor,
            None => return (StatusCode::UNAUTHORIZED, "invalid token").into_response(),
        }
    } else if let Some(key) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        let key = key.to_string();
        let store = state.store.clone();
        let found = tokio::task::spawn_blocking(move || {
            let conn = store.read()?;
            glow_server_core::admin::find_by_api_key(&conn, &key)
        })
        .await;
        match found {
            Ok(Ok(Some((name, role, group_scope)))) => AdminActor {
                name,
                role,
                group_scope,
            },
            _ => return (StatusCode::UNAUTHORIZED, "invalid api key").into_response(),
        }
    } else {
        return (StatusCode::UNAUTHORIZED, "missing bearer token or x-api-key").into_response();
    };
    req.extensions_mut().insert(actor);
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
    if !constant_time_eq(provided.as_bytes(), state.internal_token.as_bytes()) {
        return (StatusCode::UNAUTHORIZED, "bad service token").into_response();
    }
    next.run(req).await
}

fn verify_jwt(secret: &[u8], token: &str) -> Option<AdminActor> {
    use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
    decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret),
        &Validation::new(Algorithm::HS256),
    )
    .ok()
    .map(|data| AdminActor {
        name: data.claims.sub,
        role: data.claims.role,
        group_scope: data.claims.group_scope,
    })
}

pub fn issue_jwt(
    secret: &[u8],
    sub: &str,
    role: &str,
    group_scope: &str,
    ttl_secs: u64,
) -> std::result::Result<(String, u64), jsonwebtoken::errors::Error> {
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let exp = now + ttl_secs;
    let claims = Claims {
        sub: sub.to_string(),
        role: role.to_string(),
        group_scope: group_scope.to_string(),
        exp,
    };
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
        Ok(outcome) => {
            use std::sync::atomic::Ordering;
            state.metrics.ingest_ok.fetch_add(1, Ordering::Relaxed);
            state.health.mark_ingest(glow_server_core::time::now_seconds());
            let mut resp = StatusCode::NO_CONTENT.into_response();
            if let Ok(val) = axum::http::HeaderValue::from_str(&outcome.seq_last().to_string()) {
                resp.headers_mut().insert("x-seq-last", val);
            }
            resp
        }
        Err(e) => {
            use std::sync::atomic::Ordering;
            state.metrics.ingest_err.fetch_add(1, Ordering::Relaxed);
            match e {
                ServiceError::QueueFull => {
                    state.metrics.count_429();
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [(header::RETRY_AFTER, "1")],
                        "queue full",
                    )
                        .into_response()
                }
                ServiceError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, e.to_string()).into_response(),
                ServiceError::Invalid(_) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
                other => {
                    tracing::error!(error = %other, "ingest failed");
                    (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()).into_response()
                }
            }
        }
    }
}

/// POST /api/v1/register — 一次性注册码（v2：落库消费；按 IP 限速）
#[utoipa::path(post, path = "/api/v1/register", request_body = RegisterReq, responses((status = 200, body = RegisterResp)))]
async fn register(State(state): State<AppState>, client: ClientIp, Json(req): Json<RegisterReq>) -> Response {
    let ip = client
        .0
        .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
    if !state.register_rate.allow(ip) {
        state.metrics.count_429();
        return (StatusCode::TOO_MANY_REQUESTS, "register rate limited").into_response();
    }
    match state.registry.register(&req.code, req.name.as_deref()).await {
        Ok(r) => (StatusCode::OK, Json(r)).into_response(),
        Err(e) => match e {
            ServiceError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, e.to_string()).into_response(),
            ServiceError::QueueFull => {
                state.metrics.count_429();
                (StatusCode::TOO_MANY_REQUESTS, "queue full").into_response()
            }
            other => (StatusCode::BAD_REQUEST, other.to_string()).into_response(),
        },
    }
}

/// POST /api/v1/admin/auth — JWT（DB 用户优先（argon2），回退配置管理员）
#[utoipa::path(post, path = "/api/v1/admin/auth", request_body = AdminAuthReq, responses((status = 200, body = AdminAuthResp)))]
async fn admin_auth(State(state): State<AppState>, client: ClientIp, Json(req): Json<AdminAuthReq>) -> Response {
    let ip = client
        .0
        .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
    if state.auth_rate.is_limited(ip) {
        state.metrics.count_429();
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, state.auth_rate.window_secs().to_string())],
            "too many failed login attempts",
        )
            .into_response();
    }
    let store = state.store.clone();
    let username = req.username.clone();
    let password = req.password.clone();
    let db_check = tokio::task::spawn_blocking(
        move || -> std::result::Result<Option<(String, String, bool)>, ServiceError> {
            let conn = store.read()?;
            let Some(u) = glow_server_core::admin::find_user(&conn, &username)? else {
                return Ok(None);
            };
            let ok = glow_server_core::admin::verify_password(&password, &u.password_hash);
            Ok(Some((u.role, u.group_scope, ok)))
        },
    )
    .await;
    let (role, group_scope) = match db_check {
        Ok(Ok(Some((role, scope, true)))) => (role, scope),
        Ok(Ok(Some((_, _, false)))) => {
            state.auth_rate.record_failure(ip);
            return (StatusCode::UNAUTHORIZED, "bad credentials").into_response();
        }
        Ok(Ok(None)) => {
            // 配置管理员回退：用户名/口令都做恒定时间比较，且不短路
            let user_ok = constant_time_eq(req.username.as_bytes(), state.admin_user.as_bytes());
            let pass_ok = constant_time_eq(req.password.as_bytes(), state.admin_pass.as_bytes());
            if user_ok & pass_ok {
                ("admin".to_string(), String::new())
            } else {
                state.auth_rate.record_failure(ip);
                return (StatusCode::UNAUTHORIZED, "bad credentials").into_response();
            }
        }
        _ => return (StatusCode::INTERNAL_SERVER_ERROR, "auth backend failed").into_response(),
    };
    state.auth_rate.clear(ip);
    match issue_jwt(&state.jwt_secret, &req.username, &role, &group_scope, 7 * 86400) {
        Ok((token, exp)) => (StatusCode::OK, Json(AdminAuthResp { token, exp })).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/admin/hosts（JWT）— viewer 仅返回其 group_scope 内的主机
#[utoipa::path(get, path = "/api/v1/admin/hosts", responses((status = 200, body = [HostMetaDto])))]
async fn admin_hosts(State(state): State<AppState>, axum::Extension(actor): axum::Extension<AdminActor>) -> Response {
    match state.query.hosts_meta(&HostFilter::default()).await {
        Ok(v) => (
            StatusCode::OK,
            Json(
                v.iter()
                    .filter(|m| actor_allows_group(&actor, &m.group_id))
                    .map(HostMetaDto::from)
                    .collect::<Vec<_>>(),
            ),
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
async fn api_alerts(State(state): State<AppState>, Query(p): Query<AlertsParams>) -> Response {
    let q = AlertQuery {
        host: p.host,
        limit: p.limit,
    };
    match state.query.list_alerts(&q).await {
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
async fn api_incidents(State(state): State<AppState>, Query(p): Query<IncidentsParams>) -> Response {
    let q = IncidentQuery {
        host: p.host,
        limit: p.limit,
        offset: p.offset,
    };
    match state.query.list_incidents(&q).await {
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
    if let Some(fmt) = p.format.as_deref() {
        if !fmt.eq_ignore_ascii_case("csv") {
            return (
                StatusCode::BAD_REQUEST,
                format!("unsupported export format {fmt} (csv)"),
            )
                .into_response();
        }
    }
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
    let kind = p.kind.clone().unwrap_or_else(|| "history".into());
    match state.query.export_kind(q, &kind).await {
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

/// GET /healthz — DB 可读+可写 + 聚合/清理心跳新鲜（设计 §3.9）
#[utoipa::path(get, path = "/healthz", responses((status = 200, body = Health)))]
async fn healthz(State(state): State<AppState>) -> Response {
    let db_ok = state
        .store
        .read()
        .map(|c| c.query_row("SELECT 1", [], |r| r.get::<_, i64>(0)).is_ok())
        .unwrap_or(false);
    // 可写检查：通过写队列执行一个空事务（BEGIN/ROLLBACK），2s 超时视为不健康
    let writable = matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            state.queue.submit_low_ack(|conn| {
                let tx = conn.transaction()?;
                tx.rollback()?;
                Ok(Ack::Ok)
            })
        )
        .await,
        Ok(Ok(_))
    );
    let now = glow_server_core::time::now_seconds();
    // 聚合 tick 默认 60s：超过 5 个周期无心跳视为异常（启动初期 never → 不判失败）
    // 清理每小时一次：25h 无心跳视为异常（never 同样不判失败）
    let ok = db_ok && writable && state.health.agg_fresh(now, 300) && state.health.cleanup_fresh(now, 25 * 3600);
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

/// GET /metrics — Prometheus 文本
#[utoipa::path(get, path = "/metrics", responses((status = 200, content_type = "text/plain")))]
async fn metrics(State(state): State<AppState>) -> Response {
    let store = state.store.clone();
    let outbox_pending = tokio::task::spawn_blocking(move || -> Option<i64> {
        let conn = store.read().ok()?;
        conn.query_row(
            "SELECT COUNT(*) FROM notification_outbox WHERE status='pending'",
            [],
            |r| r.get(0),
        )
        .ok()
    })
    .await
    .ok()
    .flatten();
    let body = state
        .metrics
        .render(&state.health, state.db_path.as_deref(), &state.queue, outbox_pending);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4")
        .body(Body::from(body))
        .unwrap()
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

// ---------- M3：admin 告警规则 / 静默 / 维护窗口 ----------

async fn run_write<T, F>(state: &AppState, f: F) -> std::result::Result<T, ServiceError>
where
    T: Send + 'static,
    F: FnOnce(&mut rusqlite::Connection) -> std::result::Result<T, ServiceError> + Send + 'static,
{
    let sink = Arc::new(std::sync::Mutex::new(None));
    let sink2 = sink.clone();
    state
        .queue
        .submit_high_ack(move |conn| {
            let v = f(conn)?;
            *sink2.lock().expect("write sink") = Some(v);
            Ok(Ack::Ok)
        })
        .await?;
    let value = sink.lock().expect("write sink").take();
    value.ok_or_else(|| ServiceError::internal("write produced no value"))
}

async fn read_rules(state: &AppState) -> std::result::Result<Vec<glow_server_core::Rule>, ServiceError> {
    let store = state.store.clone();
    tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        alert_store::list_rules(&conn, false)
    })
    .await
    .map_err(|e| ServiceError::internal(format!("rules read panic: {e}")))?
}

fn rule_dto(id: i64, input: &RuleInput, updated_at: i64) -> RuleDto {
    RuleDto {
        id,
        name: input.name.clone(),
        metric: input.metric.clone(),
        op: input.op.clone(),
        threshold: input.threshold,
        duration_secs: input.duration_secs,
        severity: input.severity.clone(),
        enabled: input.enabled,
        host_scope: input.host_scope.clone(),
        channels: input.channels.clone(),
        updated_at,
    }
}

/// GET /api/v1/admin/rules
#[utoipa::path(get, path = "/api/v1/admin/rules", responses((status = 200, body = [RuleDto])))]
async fn admin_rules_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    let allowed = match allowed_hosts_for(&actor, &state).await {
        Ok(a) => a,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    match read_rules(&state).await {
        Ok(v) => (
            StatusCode::OK,
            Json(
                v.iter()
                    .filter(|r| actor_allows_scope(&actor, &r.host_scope, allowed.as_ref()))
                    .map(RuleDto::from)
                    .collect::<Vec<_>>(),
            ),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// POST /api/v1/admin/rules
#[utoipa::path(post, path = "/api/v1/admin/rules", request_body = RuleReq, responses((status = 200, body = RuleDto)))]
async fn admin_rules_create(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    Json(req): Json<RuleReq>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let input = req.into_input();
    let now = glow_server_core::time::now_seconds();
    let input2 = input.clone();
    let target = input.name.clone();
    let detail = serde_json::json!({"metric": input.metric, "op": input.op, "threshold": input.threshold});
    match run_write_audited(&state, &actor, "rule.create", &target, detail, move |conn| {
        alert_store::insert_rule(conn, &input2, now)
    })
    .await
    {
        Ok(id) => (StatusCode::OK, Json(rule_dto(id, &input, now))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// PATCH /api/v1/admin/rules/{id}
#[utoipa::path(patch, path = "/api/v1/admin/rules/{id}", request_body = RuleReq, responses((status = 200, body = RuleDto)))]
async fn admin_rules_update(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
    Json(req): Json<RuleReq>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let input = req.into_input();
    let now = glow_server_core::time::now_seconds();
    let input2 = input.clone();
    let detail = serde_json::json!({"metric": input.metric, "threshold": input.threshold});
    match run_write_audited(&state, &actor, "rule.update", &id.to_string(), detail, move |conn| {
        alert_store::update_rule(conn, id, &input2, now)
    })
    .await
    {
        Ok(true) => (StatusCode::OK, Json(rule_dto(id, &input, now))).into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "rule not found").into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// DELETE /api/v1/admin/rules/{id}
#[utoipa::path(delete, path = "/api/v1/admin/rules/{id}", responses((status = 204)))]
async fn admin_rules_delete(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    match run_write_audited(
        &state,
        &actor,
        "rule.delete",
        &id.to_string(),
        serde_json::json!({}),
        move |conn| alert_store::delete_rule(conn, id),
    )
    .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "rule not found").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// POST /api/v1/admin/rules/{id}/dry-run
#[utoipa::path(post, path = "/api/v1/admin/rules/{id}/dry-run", responses((status = 200, body = DryRunDto)))]
async fn admin_rules_dry_run(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    let store = state.store.clone();
    let loaded = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        let rule = alert_store::get_rule(&conn, id)?;
        let mut phases = std::collections::HashMap::new();
        if rule.is_some() {
            let mut stmt = conn.prepare("SELECT host_id, phase FROM alert_state WHERE rule_id=?1")?;
            let rows = stmt.query_map([id], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
            for row in rows {
                let (host, phase) = row?;
                phases.insert(host, phase);
            }
        }
        Ok::<_, ServiceError>((rule, phases))
    })
    .await;
    let (rule, phases) = match loaded {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    let Some(rule) = rule else {
        return (StatusCode::NOT_FOUND, "rule not found").into_response();
    };
    let snapshots = match state.query.current_snapshot().await {
        Ok(v) => v,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    let hosts = snapshots
        .iter()
        .map(HostView::from_snapshot)
        .filter(|h| scope_matches(&rule.host_scope, h))
        .filter(|h| actor_allows_group(&actor, &h.group_id))
        .map(|h| {
            let value = metric_value(&h, &rule.metric);
            let satisfied = value.and_then(|v| glow_server_core::alert::compare(v, &rule.op, rule.threshold));
            DryRunHostDto {
                phase: phases.get(&h.id).cloned().unwrap_or_else(|| "inactive".into()),
                host: h.name,
                value,
                satisfied,
            }
        })
        .collect();
    (
        StatusCode::OK,
        Json(DryRunDto {
            rule_id: rule.id,
            rule_name: rule.name,
            hosts,
        }),
    )
        .into_response()
}

async fn list_windows(
    state: &AppState,
    actor: &AdminActor,
    table: &'static str,
) -> std::result::Result<Vec<WindowDto>, ServiceError> {
    let store = state.store.clone();
    let rows = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        let rows = alert_store::load_window_rows(&conn, table)?;
        Ok::<_, ServiceError>(rows.iter().map(WindowDto::from).collect::<Vec<_>>())
    })
    .await
    .map_err(|e| ServiceError::internal(format!("windows read panic: {e}")))??;
    if actor.is_admin() {
        return Ok(rows);
    }
    let allowed = allowed_hosts_for(actor, state).await?;
    Ok(rows
        .into_iter()
        .filter(|w| actor_allows_scope(actor, &w.scope, allowed.as_ref()))
        .collect())
}

async fn create_window(state: AppState, actor: AdminActor, table: &'static str, req: WindowReq) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let WindowReq {
        scope,
        starts_at,
        ends_at,
        reason,
        created_by,
    } = req;
    let dto = WindowDto {
        id: 0,
        scope: scope.clone(),
        starts_at,
        ends_at,
        reason: reason.clone(),
        created_by: created_by.clone(),
    };
    let target = format!("{table}:{scope}");
    match run_write_audited(
        &state,
        &actor,
        "window.create",
        &target,
        serde_json::json!({"table": table, "starts_at": starts_at, "ends_at": ends_at}),
        move |conn| alert_store::insert_window(conn, table, &scope, starts_at, ends_at, &reason, &created_by),
    )
    .await
    {
        Ok(id) => (StatusCode::OK, Json(WindowDto { id, ..dto })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

async fn delete_window(state: AppState, actor: AdminActor, table: &'static str, id: i64) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    match run_write_audited(
        &state,
        &actor,
        "window.delete",
        &format!("{table}:{id}"),
        serde_json::json!({}),
        move |conn| alert_store::delete_window(conn, table, id),
    )
    .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/admin/silences
#[utoipa::path(get, path = "/api/v1/admin/silences", responses((status = 200, body = [WindowDto])))]
async fn admin_silences_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    match list_windows(&state, &actor, "silences").await {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// POST /api/v1/admin/silences
#[utoipa::path(post, path = "/api/v1/admin/silences", request_body = WindowReq, responses((status = 200, body = WindowDto)))]
async fn admin_silences_create(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    Json(req): Json<WindowReq>,
) -> Response {
    create_window(state, actor, "silences", req).await
}

/// DELETE /api/v1/admin/silences/{id}
#[utoipa::path(delete, path = "/api/v1/admin/silences/{id}", responses((status = 204)))]
async fn admin_silence_delete(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    delete_window(state, actor, "silences", id).await
}

/// GET /api/v1/admin/maintenance
#[utoipa::path(get, path = "/api/v1/admin/maintenance", responses((status = 200, body = [WindowDto])))]
async fn admin_maintenance_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    match list_windows(&state, &actor, "maintenance_windows").await {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// POST /api/v1/admin/maintenance
#[utoipa::path(post, path = "/api/v1/admin/maintenance", request_body = WindowReq, responses((status = 200, body = WindowDto)))]
async fn admin_maintenance_create(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    Json(req): Json<WindowReq>,
) -> Response {
    create_window(state, actor, "maintenance_windows", req).await
}

/// DELETE /api/v1/admin/maintenance/{id}
#[utoipa::path(delete, path = "/api/v1/admin/maintenance/{id}", responses((status = 204)))]
async fn admin_maintenance_delete(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    delete_window(state, actor, "maintenance_windows", id).await
}

// ---------- M4：主机元数据 / 用户 / API key / 审计 / 探测 CRUD ----------

async fn run_write_audited<T, F>(
    state: &AppState,
    actor: &AdminActor,
    action: &str,
    target: &str,
    detail: serde_json::Value,
    f: F,
) -> std::result::Result<T, ServiceError>
where
    T: Send + 'static,
    F: FnOnce(&mut rusqlite::Connection) -> std::result::Result<T, ServiceError> + Send + 'static,
{
    let actor = actor.name.clone();
    let action = action.to_string();
    let target = target.to_string();
    run_write(state, move |conn| {
        let v = f(conn)?;
        glow_server_core::admin::audit(conn, &actor, &action, &target, &detail)?;
        Ok(v)
    })
    .await
}

fn forbidden(actor: &AdminActor) -> Option<Response> {
    if actor.is_admin() {
        None
    } else {
        Some((StatusCode::FORBIDDEN, "admin role required").into_response())
    }
}

/// 当前主体是否可见某 group 的主机（admin 全可见；viewer 需 group_scope 命中）。
fn actor_allows_group(actor: &AdminActor, group_id: &str) -> bool {
    match actor.group_scope_set() {
        None => true,
        Some(groups) => groups.contains(group_id),
    }
}

/// viewer 可见主机名集合；admin 返回 `None`（不受限）。
async fn allowed_hosts_for(
    actor: &AdminActor,
    state: &AppState,
) -> std::result::Result<Option<std::collections::HashSet<String>>, ServiceError> {
    if actor.is_admin() {
        return Ok(None);
    }
    let metas = state.query.hosts_meta(&HostFilter::default()).await?;
    let groups = actor.group_scope_set().unwrap_or_default();
    Ok(Some(
        metas
            .into_iter()
            .filter(|m| groups.contains(&m.group_id))
            .map(|m| m.name)
            .collect(),
    ))
}

/// 判断规则/静默/维护窗口的 scope 是否对 viewer 可见：
/// 全局（空/*）可见；group: <允许组> 或 name:/host: <允许主机> 命中则可见；
/// label:/rule: 等无法映射到分组的 scope 对 viewer 默认隐藏。
fn actor_allows_scope(
    actor: &AdminActor,
    scope: &str,
    allowed_hosts: Option<&std::collections::HashSet<String>>,
) -> bool {
    let Some(groups) = actor.group_scope_set() else {
        return true;
    };
    let scope = scope.trim();
    if scope.is_empty() || scope == "*" {
        return true;
    }
    scope.split(',').any(|part| {
        let p = part.trim();
        if p.is_empty() || p == "*" {
            true
        } else if let Some(g) = p.strip_prefix("group:") {
            groups.contains(g.trim())
        } else if let Some(h) = p.strip_prefix("name:").or_else(|| p.strip_prefix("host:")) {
            allowed_hosts.is_some_and(|set| set.contains(h.trim()))
        } else {
            false
        }
    })
}

/// POST /api/v1/admin/hosts
#[utoipa::path(post, path = "/api/v1/admin/hosts", request_body = HostCreateReq, responses((status = 200, body = HostMetaDto)))]
async fn admin_host_create(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    Json(req): Json<HostCreateReq>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let now = glow_server_core::time::now_seconds();
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (StatusCode::BAD_REQUEST, "name required").into_response();
    }
    let alias = req.alias;
    let group_id = req.group_id;
    let meta = req.meta_json.unwrap_or_else(|| serde_json::json!({}));
    let (resp_alias, resp_group, resp_meta) = (alias.clone(), group_id.clone(), meta.clone());
    let detail = serde_json::json!({"name": name, "alias": alias, "group_id": group_id});
    let q_name = name.clone();
    let res = run_write_audited(&state, &actor, "host.create", &name, detail, move |conn| {
        conn.execute(
            "INSERT INTO hosts(name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(?1,?2,?3,?4,?5,?5)",
            rusqlite::params![q_name, alias, group_id, meta.to_string(), now],
        )
        .map_err(|e| match e {
            rusqlite::Error::SqliteFailure(err, _) if err.code == rusqlite::ErrorCode::ConstraintViolation => {
                ServiceError::invalid(format!("host {q_name} already exists"))
            }
            other => ServiceError::Db(other),
        })?;
        Ok(conn.last_insert_rowid())
    })
    .await;
    match res {
        Ok(id) => (
            StatusCode::OK,
            Json(HostMetaDto {
                id,
                name,
                alias: resp_alias,
                group_id: resp_group,
                meta_json: resp_meta,
                created_at: now,
                updated_at: now,
            }),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// PATCH /api/v1/admin/hosts/{id}
#[utoipa::path(patch, path = "/api/v1/admin/hosts/{id}", request_body = HostUpdateReq, responses((status = 200)))]
async fn admin_host_update(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
    Json(req): Json<HostUpdateReq>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let now = glow_server_core::time::now_seconds();
    let detail = serde_json::json!({"alias": req.alias, "group_id": req.group_id, "meta": req.meta_json});
    let meta = req.meta_json.map(|v| v.to_string());
    let res = run_write_audited(&state, &actor, "host.update", &id.to_string(), detail, move |conn| {
        let n = conn.execute(
            "UPDATE hosts SET alias=COALESCE(?2,alias), group_id=COALESCE(?3,group_id),
                meta_json=COALESCE(?4,meta_json), updated_at=?5 WHERE id=?1",
            rusqlite::params![id, req.alias, req.group_id, meta, now],
        )?;
        Ok(n > 0)
    })
    .await;
    match res {
        Ok(true) => StatusCode::OK.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "host not found").into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// DELETE /api/v1/admin/hosts/{id}
#[utoipa::path(delete, path = "/api/v1/admin/hosts/{id}", responses((status = 204)))]
async fn admin_host_delete(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let res = run_write_audited(
        &state,
        &actor,
        "host.delete",
        &id.to_string(),
        serde_json::json!({}),
        move |conn| Ok(conn.execute("DELETE FROM hosts WHERE id=?1", [id])? > 0),
    )
    .await;
    match res {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "host not found").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/admin/users
#[utoipa::path(get, path = "/api/v1/admin/users", responses((status = 200, body = [UserDto])))]
async fn admin_users_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let store = state.store.clone();
    let res = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        glow_server_core::admin::list_users(&conn)
    })
    .await;
    match res {
        Ok(Ok(v)) => (StatusCode::OK, Json(v.iter().map(UserDto::from).collect::<Vec<_>>())).into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "users query failed").into_response(),
    }
}

/// POST /api/v1/admin/users
#[utoipa::path(post, path = "/api/v1/admin/users", request_body = UserCreateReq, responses((status = 200, body = UserDto)))]
async fn admin_users_create(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    Json(req): Json<UserCreateReq>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let username = req.username.clone();
    let role = req.role.clone();
    let scope = req.group_scope.clone();
    let detail = serde_json::json!({"role": role, "group_scope": scope});
    let res = run_write_audited(&state, &actor, "user.create", &username, detail, move |conn| {
        glow_server_core::admin::create_user(conn, &req.username, &req.password, &req.role, &req.group_scope)
    })
    .await;
    match res {
        Ok(id) => (
            StatusCode::OK,
            Json(UserDto {
                id,
                username,
                role,
                group_scope: scope,
                created_at: glow_server_core::time::now_seconds(),
            }),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// DELETE /api/v1/admin/users/{id}
#[utoipa::path(delete, path = "/api/v1/admin/users/{id}", responses((status = 204)))]
async fn admin_users_delete(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let res = run_write_audited(
        &state,
        &actor,
        "user.delete",
        &id.to_string(),
        serde_json::json!({}),
        move |conn| glow_server_core::admin::delete_user(conn, id),
    )
    .await;
    match res {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "user not found").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// POST /api/v1/admin/users/{id}/api-key
#[utoipa::path(post, path = "/api/v1/admin/users/{id}/api-key", responses((status = 200, body = ApiKeyDto)))]
async fn admin_users_api_key(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<i64>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let res = run_write_audited(
        &state,
        &actor,
        "user.api_key",
        &id.to_string(),
        serde_json::json!({}),
        move |conn| glow_server_core::admin::issue_api_key(conn, id),
    )
    .await;
    match res {
        Ok(Some(key)) => (
            StatusCode::OK,
            Json(ApiKeyDto {
                user_id: id,
                api_key: key,
            }),
        )
            .into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, "user not found").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// GET /api/v1/admin/channels — 已配置的通知渠道（只读；编辑 config.toml 后重启生效）
#[utoipa::path(get, path = "/api/v1/admin/channels", responses((status = 200, body = [ChannelInfoDto])))]
async fn admin_channels_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let out: Vec<ChannelInfoDto> = state
        .configured_channels
        .iter()
        .map(|(name, kind)| ChannelInfoDto {
            name: name.clone(),
            kind: kind.clone(),
        })
        .collect();
    (StatusCode::OK, Json(out)).into_response()
}

/// GET /api/v1/admin/audit
#[utoipa::path(get, path = "/api/v1/admin/audit", responses((status = 200, body = [AuditDto])))]
async fn admin_audit_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let store = state.store.clone();
    let res = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        glow_server_core::admin::list_audit(&conn, 200)
    })
    .await;
    match res {
        Ok(Ok(rows)) => {
            let out: Vec<AuditDto> = rows
                .into_iter()
                .map(|(id, actor, action, target, ts)| AuditDto {
                    id,
                    actor,
                    action,
                    target,
                    ts,
                })
                .collect();
            (StatusCode::OK, Json(out)).into_response()
        }
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "audit query failed").into_response(),
    }
}

/// GET /api/v1/probes — 每个探测的最新结果
#[utoipa::path(get, path = "/api/v1/probes", responses((status = 200, body = [ProbeLatestDto])))]
async fn api_probes(State(state): State<AppState>) -> Response {
    let store = state.store.clone();
    let res = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        let mut stmt = conn.prepare(
            "SELECT p.id, p.kind, p.target, p.enabled, r.ts, r.ok, r.latency_ms, r.status_code, r.detail_json
             FROM probes p
             LEFT JOIN probe_results r ON r.probe_id=p.id
                AND r.ts = (SELECT MAX(ts) FROM probe_results WHERE probe_id=p.id)
             ORDER BY p.id",
        )?;
        let rows = stmt
            .query_map([], |r| {
                let detail: Option<String> = r.get(8)?;
                Ok(ProbeLatestDto {
                    id: r.get(0)?,
                    kind: r.get(1)?,
                    target: r.get(2)?,
                    enabled: r.get::<_, i64>(3)? != 0,
                    ts: r.get(4)?,
                    ok: r.get::<_, Option<i64>>(5)?.map(|v| v != 0),
                    latency_ms: r.get(6)?,
                    status_code: r.get(7)?,
                    detail_json: detail.and_then(|s| serde_json::from_str(&s).ok()),
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok::<_, ServiceError>(rows)
    })
    .await;
    match res {
        Ok(Ok(v)) => (StatusCode::OK, Json(v)).into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "probes query failed").into_response(),
    }
}

/// GET /api/v1/maintenance — 当前生效的维护窗口（公开只读，供状态页）
#[utoipa::path(get, path = "/api/v1/maintenance", responses((status = 200, body = [WindowDto])))]
async fn api_maintenance(State(state): State<AppState>) -> Response {
    let store = state.store.clone();
    let res = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        let now = glow_server_core::time::now_seconds();
        let mut stmt = conn.prepare(
            "SELECT id, scope, starts_at, ends_at, reason, created_by FROM maintenance_windows
             WHERE starts_at<=?1 AND ends_at>?1 ORDER BY id",
        )?;
        let rows = stmt
            .query_map([now], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok::<_, ServiceError>(rows.iter().map(WindowDto::from).collect::<Vec<_>>())
    })
    .await;
    match res {
        Ok(Ok(v)) => (StatusCode::OK, Json(v)).into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "maintenance query failed").into_response(),
    }
}

/// GET /api/v1/admin/probes
#[utoipa::path(get, path = "/api/v1/admin/probes", responses((status = 200, body = [ProbeDto])))]
async fn admin_probes_list(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let store = state.store.clone();
    let res = tokio::task::spawn_blocking(move || {
        let conn = store.read()?;
        let mut stmt = conn.prepare(
            "SELECT id, kind, target, interval_secs, timeout_ms, enabled, labels, rule_binding, updated_at
             FROM probes ORDER BY id",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok(ProbeDto {
                    id: r.get(0)?,
                    kind: r.get(1)?,
                    target: r.get(2)?,
                    interval_secs: r.get(3)?,
                    timeout_ms: r.get(4)?,
                    enabled: r.get::<_, i64>(5)? != 0,
                    labels: r.get(6)?,
                    rule_binding: r.get(7)?,
                    updated_at: r.get(8)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok::<_, ServiceError>(rows)
    })
    .await;
    match res {
        Ok(Ok(v)) => (StatusCode::OK, Json(v)).into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "probes query failed").into_response(),
    }
}

/// POST /api/v1/admin/probes
#[utoipa::path(post, path = "/api/v1/admin/probes", request_body = ProbeReq, responses((status = 200, body = ProbeDto)))]
async fn admin_probes_upsert(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    Json(req): Json<ProbeReq>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    if !matches!(req.kind.as_str(), "tcp" | "http" | "https" | "dns" | "ssl") {
        return (StatusCode::BAD_REQUEST, "kind must be tcp|http|https|dns|ssl").into_response();
    }
    let now = glow_server_core::time::now_seconds();
    let dto = ProbeDto {
        id: req.id.clone(),
        kind: req.kind.clone(),
        target: req.target.clone(),
        interval_secs: req.interval_secs,
        timeout_ms: req.timeout_ms,
        enabled: req.enabled,
        labels: req.labels.clone(),
        rule_binding: req.rule_binding.clone(),
        updated_at: now,
    };
    let id = req.id.clone();
    let detail = serde_json::json!({"kind": req.kind, "target": req.target});
    let res = run_write_audited(&state, &actor, "probe.upsert", &id, detail, move |conn| {
        conn.execute(
            "INSERT INTO probes(id, kind, target, interval_secs, timeout_ms, enabled, labels, rule_binding, updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(id) DO UPDATE SET
                kind=excluded.kind, target=excluded.target, interval_secs=excluded.interval_secs,
                timeout_ms=excluded.timeout_ms, enabled=excluded.enabled, labels=excluded.labels,
                rule_binding=excluded.rule_binding, updated_at=excluded.updated_at",
            rusqlite::params![
                req.id,
                req.kind,
                req.target,
                req.interval_secs,
                req.timeout_ms,
                req.enabled as i64,
                req.labels,
                req.rule_binding,
                now
            ],
        )?;
        Ok(())
    })
    .await;
    match res {
        Ok(()) => (StatusCode::OK, Json(dto)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// DELETE /api/v1/admin/probes/{id}
#[utoipa::path(delete, path = "/api/v1/admin/probes/{id}", responses((status = 204)))]
async fn admin_probes_delete(
    State(state): State<AppState>,
    axum::Extension(actor): axum::Extension<AdminActor>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if let Some(r) = forbidden(&actor) {
        return r;
    }
    let del_id = id.clone();
    let res = run_write_audited(
        &state,
        &actor,
        "probe.delete",
        &id,
        serde_json::json!({}),
        move |conn| Ok(conn.execute("DELETE FROM probes WHERE id=?1", [del_id])? > 0),
    )
    .await;
    match res {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, "probe not found").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::net::IpAddr;
    use std::time::{Duration, Instant};

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn constant_time_eq_matches_only_equal() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secre"));
    }

    #[test]
    fn auth_rate_limiter_blocks_until_cleared() {
        let addr = ip("10.0.0.1");
        let rl = RateLimiter::new(3, 60);
        assert!(!rl.is_limited(addr));
        for _ in 0..3 {
            rl.record_failure(addr);
        }
        assert!(rl.is_limited(addr));
        rl.clear(addr);
        assert!(!rl.is_limited(addr));
    }

    #[test]
    fn rate_limiter_allow_resets_after_window() {
        let addr = ip("10.0.0.2");
        let rl = RateLimiter::new(2, 1);
        assert!(rl.allow(addr));
        assert!(rl.allow(addr));
        assert!(!rl.allow(addr));
        std::thread::sleep(Duration::from_millis(1100));
        assert!(rl.allow(addr));
    }

    #[test]
    fn rate_limiter_prunes_expired_entries() {
        let now = Instant::now();
        let mut hits: HashMap<IpAddr, VecDeque<Instant>> = HashMap::new();
        hits.insert(ip("10.0.0.3"), VecDeque::from([now - Duration::from_secs(2)]));
        hits.insert(ip("10.0.0.4"), VecDeque::from([now]));
        RateLimiter::prune_all(&mut hits, now, Duration::from_secs(1));
        assert!(!hits.contains_key(&ip("10.0.0.3")));
        assert!(hits.contains_key(&ip("10.0.0.4")));
    }

    #[test]
    fn xff_uses_rightmost_untrusted_hop() {
        let trusted = vec!["10.0.0.0/8".to_string()];
        assert_eq!(
            client_ip_from_xff("203.0.113.9, 10.0.0.2", &trusted),
            Some(ip("203.0.113.9"))
        );
        // 客户端伪造的最左地址不应被采信（右侧第一个非受信 hop 才是真实客户端）
        assert_eq!(
            client_ip_from_xff("198.51.100.1, 203.0.113.9, 10.0.0.2", &trusted),
            Some(ip("203.0.113.9"))
        );
        assert_eq!(client_ip_from_xff("10.0.0.5", &trusted), Some(ip("10.0.0.5")));
        assert!(client_ip_from_xff("garbage", &trusted).is_none());
    }

    #[test]
    fn viewer_group_scope_filters_hosts_and_scopes() {
        let admin = AdminActor {
            name: "a".into(),
            role: "admin".into(),
            group_scope: String::new(),
        };
        assert!(actor_allows_group(&admin, "any"));
        let viewer = AdminActor {
            name: "v".into(),
            role: "viewer".into(),
            group_scope: "g1,g2".into(),
        };
        assert!(actor_allows_group(&viewer, "g1"));
        assert!(!actor_allows_group(&viewer, "g3"));
        // 空 group_scope 的 viewer 默认无任何可见主机
        let empty = AdminActor {
            name: "v0".into(),
            role: "viewer".into(),
            group_scope: String::new(),
        };
        assert!(!actor_allows_group(&empty, "g1"));
        let hosts: HashSet<String> = HashSet::from(["h1".to_string()]);
        assert!(actor_allows_scope(&viewer, "", None));
        assert!(actor_allows_scope(&viewer, "group:g2", Some(&hosts)));
        assert!(actor_allows_scope(&viewer, "host:h1", Some(&hosts)));
        assert!(!actor_allows_scope(&viewer, "group:g3", Some(&hosts)));
        assert!(!actor_allows_scope(&viewer, "label:os=ubuntu", Some(&hosts)));
    }

    #[test]
    fn jwt_carries_group_scope() {
        let (token, _) = issue_jwt(b"secret", "viewer1", "viewer", "g1", 60).unwrap();
        let actor = verify_jwt(b"secret", &token).unwrap();
        assert_eq!(actor.role, "viewer");
        assert_eq!(actor.group_scope, "g1");
    }
}
