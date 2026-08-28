//! 平台采集（设计 §10）：`Collector` trait；sysinfo 0.39 跨平台（linux/macos/freebsd/windows），
//! TUPD 修正（Linux 真实线程数 /proc/<pid>/status 聚合；FreeBSD netstat|ps；其余 0）。

use glow_protocol::pb::{DiskInfo, ReportRequest, SysInfo};
use std::collections::HashSet;

#[derive(Debug, Clone, Default)]
pub struct SysSample {
    pub host_name: String,
    pub os_name: String,
    pub os_arch: String,
    pub os_release: String,
    pub kernel_version: String,
    pub cpu_num: u32,
    pub cpu_brand: String,
    pub cpu_vendor_id: String,
    pub boot_time: u64,
}

/// 平台采样器：持有跨采样状态（CPU/网络速率增量）。
pub struct Collector {
    sys: sysinfo::System,
    disks: sysinfo::Disks,
    networks: sysinfo::Networks,
    last_cpu: f64,
    last_net: (u64, u64),
    first_net: bool,
    sys_info: SysSample,
    iface: Vec<String>,
    exclude_iface: Vec<String>,
}

const EXPECT_FS: &[&str] = &[
    "apfs",
    "hfs",
    "ext4",
    "ext3",
    "ext2",
    "f2fs",
    "reiserfs",
    "jfs",
    "btrfs",
    "fuseblk",
    "zfs",
    "simfs",
    "ntfs",
    "fat32",
    "exfat",
    "xfs",
    "fuse.rclone",
];

impl Collector {
    pub fn new(iface: Vec<String>, exclude_iface: Vec<String>) -> Collector {
        let mut sys = sysinfo::System::new_with_specifics(
            sysinfo::RefreshKind::nothing()
                .with_memory(sysinfo::MemoryRefreshKind::everything())
                .with_cpu(sysinfo::CpuRefreshKind::nothing().with_cpu_usage()),
        );
        sys.refresh_cpu_usage();
        std::thread::sleep(std::time::Duration::from_millis(200));
        sys.refresh_cpu_usage();

        let cpus = sys.cpus();
        let cpu_brand = cpus.first().map(|c| c.brand().to_string()).unwrap_or_default();
        let cpu_vendor_id = cpus.first().map(|c| c.vendor_id().to_string()).unwrap_or_default();
        let sys_info = SysSample {
            host_name: sysinfo::System::host_name().unwrap_or_default(),
            os_name: std::env::consts::OS.to_string(),
            os_arch: std::env::consts::ARCH.to_string(),
            os_release: sysinfo::System::long_os_version().unwrap_or_default(),
            kernel_version: sysinfo::System::kernel_version().unwrap_or_default(),
            cpu_num: cpus.len() as u32,
            cpu_brand,
            cpu_vendor_id,
            boot_time: sysinfo::System::boot_time(),
        };
        Collector {
            sys,
            disks: sysinfo::Disks::new_with_refreshed_list(),
            networks: sysinfo::Networks::new_with_refreshed_list(),
            last_cpu: 0.0,
            last_net: (0, 0),
            first_net: true,
            sys_info,
            iface,
            exclude_iface,
        }
    }

    pub fn sys_info(&self) -> &SysSample {
        &self.sys_info
    }

    fn skip_iface(&self, name: &str) -> bool {
        if !self.iface.is_empty() {
            return !self.iface.iter().any(|i| i == name);
        }
        self.exclude_iface.iter().any(|sk| name.contains(sk.as_str()))
    }

    /// 采样一个完整报文（ts 由调用方填充；本函数不含 seq/签名）。
    pub fn collect(&mut self, sys_info_include: bool) -> ReportRequest {
        self.sys.refresh_memory();
        self.sys.refresh_cpu_usage();
        let cpu = self.sys.cpus().first().map(|c| c.cpu_usage() as f64).unwrap_or(0.0);
        self.last_cpu = cpu;

        let unit: u64 = if cfg!(target_os = "macos") { 1000 } else { 1024 };
        let load = sysinfo::System::load_average();

        self.disks.refresh(false);
        let mut seen = HashSet::new();
        let mut disks = Vec::<DiskInfo>::new();
        for d in &self.disks {
            let fs = d.file_system().to_str().unwrap_or("").to_lowercase();
            if !EXPECT_FS.contains(&fs.as_str()) {
                continue;
            }
            let name = d.name().to_str().unwrap_or("").to_string();
            if !seen.insert(name.clone()) {
                continue;
            }
            disks.push(DiskInfo {
                mount: d.mount_point().to_str().unwrap_or("").to_string(),
                fs,
                total: d.total_space(),
                used: d.total_space().saturating_sub(d.available_space()),
                free: d.available_space(),
            });
        }

        self.networks.refresh(false);
        let (mut total_in, mut total_out) = (0_u64, 0_u64);
        for (name, data) in &self.networks {
            if self.skip_iface(name) {
                continue;
            }
            total_in += data.total_received();
            total_out += data.total_transmitted();
        }
        let (rx, tx) = if self.first_net {
            self.first_net = false;
            (0, 0)
        } else {
            (
                total_in.saturating_sub(self.last_net.0),
                total_out.saturating_sub(self.last_net.1),
            )
        };
        self.last_net = (total_in, total_out);

        let (tcp, udp, process, thread) = tupd();

        let sys_info = if sys_info_include {
            Some(SysInfo {
                host_name: self.sys_info.host_name.clone(),
                os_name: self.sys_info.os_name.clone(),
                os_arch: self.sys_info.os_arch.clone(),
                os_release: self.sys_info.os_release.clone(),
                kernel_version: self.sys_info.kernel_version.clone(),
                cpu_num: self.sys_info.cpu_num,
                cpu_brand: self.sys_info.cpu_brand.clone(),
                cpu_vendor_id: self.sys_info.cpu_vendor_id.clone(),
                boot_time: self.sys_info.boot_time,
                client_version: env!("CARGO_PKG_VERSION").to_string(),
            })
        } else {
            None
        };

        ReportRequest {
            cpu,
            load_1: load.one,
            load_5: load.five,
            load_15: load.fifteen,
            memory_total: self.sys.total_memory() / unit,
            memory_used: if cfg!(target_os = "macos") {
                (self.sys.total_memory() - self.sys.available_memory()) / unit
            } else {
                self.sys.used_memory() / unit
            },
            swap_total: self.sys.total_swap() / unit,
            swap_used: self.sys.total_swap().saturating_sub(self.sys.free_swap()) / unit,
            network_in: total_in,
            network_out: total_out,
            network_rx: rx,
            network_tx: tx,
            online4: false,
            online6: false,
            tcp_estab: tcp,
            udp,
            process,
            thread,
            disks,
            net_quality: vec![],
            custom: vec![],
            sys_info,
            ..Default::default()
        }
    }
}

/// 连接数/进程数/线程数（设计 §10：修复线程数 = 真实线程）。
fn tupd() -> (u32, u32, u32, u32) {
    #[cfg(target_os = "linux")]
    {
        let t = std::fs::read_to_string("/proc/net/tcp")
            .map(|s| s.lines().count().saturating_sub(1) as u32)
            .unwrap_or(0);
        let u = std::fs::read_to_string("/proc/net/udp")
            .map(|s| s.lines().count().saturating_sub(1) as u32)
            .unwrap_or(0);
        let mut procs = 0_u32;
        let mut threads = 0_u32;
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                if name.chars().all(|c| c.is_ascii_digit()) {
                    procs += 1;
                    if let Ok(st) = std::fs::read_to_string(format!("/proc/{name}/status")) {
                        if let Some(line) = st.lines().find(|l| l.starts_with("Threads:")) {
                            if let Some(n) = line.split_whitespace().nth(1).and_then(|v| v.parse::<u32>().ok()) {
                                threads += n;
                            }
                        }
                    }
                }
            }
        }
        (t, u, procs, threads)
    }
    #[cfg(target_os = "macos")]
    {
        // macOS：netstat 解析连接数；ps 统计进程/线程（每采集周期运行 3 个命令，与旧版客户端一致）
        let netstat = std::process::Command::new("netstat")
            .args(["-an"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).to_string())
            .unwrap_or_default();
        let tcp = netstat.lines().filter(|l| l.contains("ESTABLISHED")).count() as u32;
        let udp = netstat
            .lines()
            .filter(|l| l.starts_with("udp4") || l.starts_with("udp6"))
            .count() as u32;
        let procs = std::process::Command::new("ps")
            .args(["-ax", "-o", "pid="])
            .output()
            .map(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .count() as u32
            })
            .unwrap_or(0);
        let threads = std::process::Command::new("ps")
            .args(["-axM"])
            .output()
            .map(|o| {
                // 每线程一行 + 表头
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .count()
                    .saturating_sub(1) as u32
            })
            .unwrap_or(0);
        (tcp, udp, procs, threads)
    }
    #[cfg(target_os = "freebsd")]
    {
        let tcp = std::process::Command::new("netstat")
            .args(["-n", "-p", "tcp"])
            .output()
            .map(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .filter(|l| l.contains("ESTABLISHED"))
                    .count() as u32
            })
            .unwrap_or(0);
        let ps = std::process::Command::new("ps")
            .args(["-ax"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).lines().count().saturating_sub(1) as u32)
            .unwrap_or(0);
        (tcp, 0, ps, ps)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "freebsd")))]
    {
        (0, 0, 0, 0)
    }
}
