//! TLS（设计 §17.3）：`http_tls = off|tls|mtls`。
//!
//! 用 tokio-rustls 终止 TLS，再把解密后的连接交给 hyper-util 的 auto builder（支持 h1/h2），
//! 最后交给 axum Router。证书/私钥/客户端 CA 用 rustls-pemfile 解析。

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ConnBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

#[derive(Debug, Clone)]
pub struct TlsFiles {
    pub cert: String,
    pub key: String,
    /// 仅 mtls 使用
    pub client_ca: Option<String>,
}

pub fn load_server_config(files: &TlsFiles) -> anyhow::Result<Arc<ServerConfig>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certs = load_certs(Path::new(&files.cert))?;
    let key = load_key(Path::new(&files.key))?;

    let builder = ServerConfig::builder();
    let cfg = match &files.client_ca {
        Some(ca) if !ca.is_empty() => {
            let mut roots = RootCertStore::empty();
            for cert in load_certs(Path::new(ca))? {
                roots.add(cert).map_err(|e| anyhow::anyhow!("client ca add: {e}"))?;
            }
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| anyhow::anyhow!("client verifier: {e}"))?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)?
        }
        _ => builder.with_no_client_auth().with_single_cert(certs, key)?,
    };
    Ok(Arc::new(cfg))
}

pub async fn serve_tls(
    listener: TcpListener,
    app: Router,
    files: TlsFiles,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let cfg = load_server_config(&files)?;
    let acceptor = TlsAcceptor::from(cfg);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(v) => v,
                    Err(e) => { tracing::warn!(error = %e, "accept failed"); continue; }
                };
                let acceptor = acceptor.clone();
                let app = app.clone();
                tokio::spawn(async move {
                    match acceptor.accept(stream).await {
                        Ok(tls) => {
                            // 注入对端地址，使 TLS 路径与明文体一致（ClientIp 限速/审计可用）
                            let conn_app = app.layer(axum::Extension(axum::extract::ConnectInfo(peer)));
                            let service = TowerToHyperService::new(conn_app);
                            if let Err(e) = ConnBuilder::new(TokioExecutor::new())
                                .serve_connection_with_upgrades(TokioIo::new(tls), service)
                                .await
                            {
                                tracing::debug!(peer = %peer, error = %e, "tls connection closed");
                            }
                        }
                        Err(e) => tracing::debug!(peer = %peer, error = %e, "tls handshake failed"),
                    }
                });
            }
        }
    }
}

fn load_certs(path: &Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let file = std::fs::File::open(path).map_err(|e| anyhow::anyhow!("open cert {}: {e}", path.display()))?;
    let mut reader = BufReader::new(file);
    let certs: std::result::Result<Vec<_>, _> = rustls_pemfile::certs(&mut reader).collect();
    let certs = certs.map_err(|e| anyhow::anyhow!("parse cert {}: {e}", path.display()))?;
    if certs.is_empty() {
        anyhow::bail!("no certificates in {}", path.display());
    }
    Ok(certs)
}

fn load_key(path: &Path) -> anyhow::Result<PrivateKeyDer<'static>> {
    let file = std::fs::File::open(path).map_err(|e| anyhow::anyhow!("open key {}: {e}", path.display()))?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| anyhow::anyhow!("parse key {}: {e}", path.display()))?
        .ok_or_else(|| anyhow::anyhow!("no private key in {}", path.display()))
}
