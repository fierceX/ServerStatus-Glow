//! 探测（设计 §10.1/§7.6 收敛）：在线探测（IPv4/IPv6）+ 网络质量（cu/ct/cm TCP 握手延迟/丢包）。
//! 全部使用 std::net 阻塞调用（独立线程），无第三方依赖。

use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TIMEOUT_MS: u64 = 1000;
const SAMPLE_MS: u64 = 1000;
const WINDOW: usize = 30;

#[derive(Debug, Clone, Copy, Default)]
pub struct Quality {
    pub latency_ms: u32,
    pub loss_rate: u32,
}

pub struct NetQualityProbe {
    pub carrier: &'static str,
    target: String,
    state: Arc<Mutex<Quality>>,
    last: Arc<Mutex<(Instant, u64)>>,
}

impl NetQualityProbe {
    pub fn new(carrier: &'static str, target: impl Into<String>) -> NetQualityProbe {
        NetQualityProbe {
            carrier,
            target: target.into(),
            state: Arc::new(Mutex::new(Quality::default())),
            last: Arc::new(Mutex::new((Instant::now(), 0))),
        }
    }

    /// 启动后台探测线程（每 SAMPLE_MS 一次 TCP 握手）。
    pub fn start(&self) {
        let state = self.state.clone();
        let last = self.last.clone();
        let addr = self.target.to_socket_addrs().ok().and_then(|mut it| it.next());
        let Some(addr) = addr else {
            tracing::warn!(carrier = self.carrier, "resolve failed");
            return;
        };
        std::thread::spawn(move || {
            let mut lost = 0_u32;
            let mut win: std::collections::VecDeque<bool> = std::collections::VecDeque::new();
            loop {
                let started = Instant::now();
                match TcpStream::connect_timeout(&addr, Duration::from_millis(TIMEOUT_MS)) {
                    Ok(s) => {
                        let _ = s.shutdown(Shutdown::Both);
                        win.push_back(true);
                    }
                    Err(e) => {
                        if e.kind() == std::io::ErrorKind::ConnectionRefused {
                            win.push_back(true);
                        } else {
                            lost += 1;
                            win.push_back(false);
                        }
                    }
                }
                if win.len() > WINDOW && !win.pop_front().unwrap_or(false) {
                    lost = lost.saturating_sub(1);
                }
                let latency = started.elapsed().as_millis() as u32;
                {
                    let mut q = state.lock().unwrap();
                    q.latency_ms = latency;
                    if win.len() >= WINDOW {
                        q.loss_rate = lost * 100 / win.len() as u32;
                    }
                }
                {
                    let mut l = last.lock().unwrap();
                    *l = (Instant::now(), latency as u64);
                }
                std::thread::sleep(Duration::from_millis(SAMPLE_MS));
            }
        });
    }

    pub fn quality(&self) -> Quality {
        *self.state.lock().unwrap()
    }

    /// 最近一次消息时间（用于判断探针线程是否存活）
    pub fn recent(&self) -> bool {
        let (t, _) = *self.last.lock().unwrap();
        t.elapsed() < Duration::from_secs(10)
    }
}

pub const NET_QUALITY_TARGETS: [(&str, &str); 3] = [
    ("cu", "cu.tz.cloudcpp.com:80"),
    ("ct", "ct.tz.cloudcpp.com:80"),
    ("cm", "cm.tz.cloudcpp.com:80"),
];

/// 按开关创建网络质量探测；关闭时不创建对象、不启动线程、不发起任何外连。
pub fn net_quality_probes(enabled: bool) -> Vec<NetQualityProbe> {
    if !enabled {
        return Vec::new();
    }
    NET_QUALITY_TARGETS
        .iter()
        .map(|(carrier, target)| NetQualityProbe::new(carrier, *target))
        .collect()
}

/// 在线探测：按配置检查 IPv4/IPv6；返回 (online4, online6)。
pub struct OnlineProbe {
    pub enabled: u8, // 0=auto,1=v4,2=v6,3=both
    ipv4_target: String,
    ipv6_target: String,
}

impl OnlineProbe {
    pub fn new(enabled: u8) -> OnlineProbe {
        OnlineProbe {
            enabled,
            ipv4_target: "ipv4.google.com:80".into(),
            ipv6_target: "ipv6.google.com:80".into(),
        }
    }

    /// 一次性探测（启动 + 周期刷新）。
    pub fn check(&self) -> (bool, bool) {
        let mut v4 = false;
        let mut v6 = false;
        if self.enabled == 0 || self.enabled & 1 != 0 {
            v4 = tcp_probe(&self.ipv4_target);
        }
        if self.enabled == 0 || self.enabled & 2 != 0 {
            v6 = tcp_probe(&self.ipv6_target);
        }
        (v4, v6)
    }
}

fn tcp_probe(target: &str) -> bool {
    // 解析所有地址（修复旧版仅取第一个地址）：任一可达即在线
    let addrs: Vec<_> = match target.to_socket_addrs() {
        Ok(it) => it.collect(),
        Err(_) => return false,
    };
    for addr in addrs {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(TIMEOUT_MS)).is_ok() {
            return true;
        }
    }
    false
}

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn net_quality_probes_are_opt_in() {
        assert!(net_quality_probes(false).is_empty());
        let enabled = net_quality_probes(true);
        assert_eq!(enabled.len(), 3);
        let carriers: Vec<_> = enabled.iter().map(|p| p.carrier).collect();
        assert_eq!(carriers, vec!["cu", "ct", "cm"]);
    }
}
