//! 平台采集（设计 §10）：`Collector` trait；sysinfo 0.39 跨平台（linux/macos/freebsd/windows），
//! TUPD 修正（Linux 真实线程数 /proc/<pid>/status 聚合；FreeBSD netstat|ps；其余 0）。

use glow_protocol::pb::DiskInfo;
#[cfg(not(target_os = "freebsd"))]
use glow_protocol::pb::{ReportRequest, SysInfo};
#[cfg(not(target_os = "freebsd"))]
use std::collections::HashSet;

#[derive(Debug, Clone, Default)]
pub struct SysSample {
    pub host_name: String,
    pub os_name: String,
    /// 发行版 ID（debian/ubuntu/arch/…；非 Linux 为 macos/freebsd/windows/android）
    pub os_distro: String,
    pub os_arch: String,
    pub os_release: String,
    pub kernel_version: String,
    pub cpu_num: u32,
    pub cpu_brand: String,
    pub cpu_vendor_id: String,
    pub boot_time: u64,
}

/// 内存/swap 上报单位：KiB（bytes/1024）；Linux/macOS/FreeBSD 统一口径。
pub(crate) const MEM_KIB: u64 = 1024;

/// 字节 → 上报用 KiB（向下取整）。
pub(crate) fn bytes_to_kib(bytes: u64) -> u64 {
    bytes / MEM_KIB
}

/// 平台采样器（Linux/macOS/Windows）：sysinfo 跨平台实现。
/// FreeBSD 使用 `platform_freebsd`（无系统库依赖，便于交叉编译）。
#[cfg(not(target_os = "freebsd"))]
pub struct Collector {
    sys: sysinfo::System,
    disks: sysinfo::Disks,
    networks: sysinfo::Networks,
    last_cpu: f64,
    last_net: (u64, u64),
    first_net: bool,
    last_rate_at: Option<std::time::Instant>,
    sys_info: SysSample,
    iface: Vec<String>,
    exclude_iface: Vec<String>,
}

pub(crate) const EXPECT_FS: &[&str] = &[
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
    "ufs",
    "msdosfs",
    "fusefs",
];

#[cfg(not(target_os = "freebsd"))]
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
            os_distro: detect_os_distro(),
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
            last_rate_at: None,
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

        // Linux 上若存在 ZFS：用 zpool 池级数据替换数据集挂载点（与 FreeBSD 口径一致）
        #[cfg(target_os = "linux")]
        {
            let has_zfs = disks.iter().any(|d| d.fs == "zfs");
            if has_zfs {
                let pools = zpool_pools();
                if !pools.is_empty() {
                    disks.retain(|d| d.fs != "zfs");
                    disks.splice(0..0, pools);
                }
            }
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
        // 速率 = 字节增量 / 实际经过秒数（此前直接报增量：interval=5 时虚高 5 倍）
        let dt = self.last_rate_at.map(|t| t.elapsed().as_secs_f64()).unwrap_or(0.0);
        self.last_rate_at = Some(std::time::Instant::now());
        let (rx, tx) = if self.first_net {
            self.first_net = false;
            (0, 0)
        } else {
            let d_in = total_in.saturating_sub(self.last_net.0);
            let d_out = total_out.saturating_sub(self.last_net.1);
            if dt > 0.0 {
                ((d_in as f64 / dt) as u64, (d_out as f64 / dt) as u64)
            } else {
                (0, 0)
            }
        };
        self.last_net = (total_in, total_out);

        // 进程数：sysinfo 库内刷新（无子进程）
        self.sys.refresh_processes(sysinfo::ProcessesToUpdate::All, true);
        let proc_count = self.sys.processes().len() as u32;
        let (tcp, udp, process, thread) = tupd(proc_count);

        let sys_info = if sys_info_include {
            Some(SysInfo {
                host_name: self.sys_info.host_name.clone(),
                os_name: self.sys_info.os_name.clone(),
                os_distro: self.sys_info.os_distro.clone(),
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

        // 内存/swap 统一按 KiB（bytes/1024）上报，所有平台一致（前端 kbToBytes ×1024 还原）。
        let used_bytes = if cfg!(target_os = "macos") {
            self.sys.total_memory().saturating_sub(self.sys.available_memory())
        } else {
            self.sys.used_memory()
        };
        let swap_total_bytes = self.sys.total_swap();

        ReportRequest {
            cpu,
            load_1: load.one,
            load_5: load.five,
            load_15: load.fifteen,
            memory_total: bytes_to_kib(self.sys.total_memory()),
            memory_used: bytes_to_kib(used_bytes),
            swap_total: bytes_to_kib(swap_total_bytes),
            swap_used: bytes_to_kib(swap_total_bytes.saturating_sub(self.sys.free_swap())),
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

/// 发行版识别：Linux 读 `/etc/os-release` 的 `ID`（如 debian/ubuntu/centos/arch），
/// 其他平台直接用 OS 名。前端据此选择 `/image/os/<distro>.svg`，避免所有 Linux 都显示成 penguin。
pub(crate) fn detect_os_distro() -> String {
    if cfg!(target_os = "macos") {
        "macos".into()
    } else if cfg!(target_os = "windows") {
        "windows".into()
    } else if cfg!(target_os = "freebsd") {
        "freebsd".into()
    } else if cfg!(target_os = "android") {
        "android".into()
    } else {
        std::fs::read_to_string("/etc/os-release")
            .ok()
            .and_then(|t| parse_os_release(&t))
            .unwrap_or_else(|| "linux".into())
    }
}

/// 从 os-release 文本提取 `ID=`（去引号、小写）；`ID_LIKE` 仅作兜底。
pub(crate) fn parse_os_release(text: &str) -> Option<String> {
    let mut like = None;
    for line in text.lines() {
        let line = line.trim();
        if let Some(v) = line.strip_prefix("ID=") {
            let id = v.trim().trim_matches('"').trim_matches('\'').to_lowercase();
            if !id.is_empty() {
                return Some(id);
            }
        } else if let Some(v) = line.strip_prefix("ID_LIKE=") {
            let id = v.trim().trim_matches('"').trim_matches('\'').to_lowercase();
            if !id.is_empty() {
                like = Some(id.split_whitespace().next().unwrap_or("linux").to_string());
            }
        }
    }
    like
}

/// zpool 池级容量（设计/旧版经验：ZFS 必须用 `zpool list` 统计**存储池**，
/// 不能用 getfsstat/sysinfo 的 **数据集** 挂载点，否则会显示一堆 `/mypool/xxx` 数据集且容量含义错误）。
///
/// 仅解析 `zpool list -Hp -o name,size,allocated,free,health`：
/// -H 无表头、-p 精确字节；size=池总容量，allocated=已分配，free=可用。
#[cfg(unix)]
#[cfg_attr(target_os = "macos", allow(dead_code))]
pub(crate) fn zpool_pools() -> Vec<DiskInfo> {
    let candidates: &[&str] = if cfg!(target_os = "freebsd") {
        &["/sbin/zpool", "/usr/local/sbin/zpool", "/usr/local/bin/zpool", "zpool"]
    } else {
        &["/sbin/zpool", "/usr/sbin/zpool", "/usr/local/sbin/zpool", "zpool"]
    };
    for cmd in candidates {
        if let Ok(out) = std::process::Command::new(cmd).args(ZPOOL_ARGS).output() {
            if out.status.success() && !out.stdout.is_empty() {
                let pools = parse_zpool_list(&String::from_utf8_lossy(&out.stdout));
                if !pools.is_empty() {
                    return pools;
                }
            }
        }
    }
    Vec::new()
}

/// **必须带 `list` 子命令**：FreeBSD 的 zpool 缺少 list 会打印 usage 并退出 2。
#[cfg(unix)]
pub(crate) const ZPOOL_ARGS: [&str; 4] = ["list", "-Hp", "-o", "name,size,allocated,free,health"];

/// 解析 `zpool list -Hp`（tab 分隔）。非法/全零行跳过。
#[cfg(unix)]
#[cfg_attr(target_os = "macos", allow(dead_code))]
pub(crate) fn parse_zpool_list(text: &str) -> Vec<DiskInfo> {
    let mut out = Vec::new();
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 4 {
            continue;
        }
        let (Ok(total), Ok(used), Ok(free)) = (cols[1].parse::<u64>(), cols[2].parse::<u64>(), cols[3].parse::<u64>())
        else {
            continue;
        };
        if total == 0 {
            continue;
        }
        out.push(DiskInfo {
            mount: cols[0].to_string(),
            fs: "zfs".to_string(),
            total,
            used,
            free,
        });
    }
    out
}

/// 连接数/进程数/线程数（设计 §10：修复线程数 = 真实线程）。
/// 平台策略：
/// - linux：/proc 文件解析（进程内读文件，无子进程）
/// - macOS：netstat2（libproc 系统调用，无子进程）+ sysctl(kern.num_threads)；进程数由 sysinfo 传入
///   - netstat2 按进程 fd 枚举 socket：以 root 运行时可全量；非 root 仅统计可见进程（语义差异）
///   - kern.num_threads 为含内核线程的总线程数（旧 ps -axM 仅用户态）
/// - FreeBSD：netstat2 不支持，保留传统命令（边缘平台，逐周期开销可接受）
pub(crate) fn tupd(proc_count: u32) -> (u32, u32, u32, u32) {
    #[cfg(target_os = "linux")]
    {
        let t = std::fs::read_to_string("/proc/net/tcp")
            .map(|s| s.lines().count().saturating_sub(1) as u32)
            .unwrap_or(0);
        let u = std::fs::read_to_string("/proc/net/udp")
            .map(|s| s.lines().count().saturating_sub(1) as u32)
            .unwrap_or(0);
        let mut threads = 0_u32;
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                if name.chars().all(|c| c.is_ascii_digit()) {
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
        (t, u, proc_count, threads)
    }
    #[cfg(target_os = "macos")]
    {
        use netstat2::{iterate_sockets_info, AddressFamilyFlags, ProtocolFlags, ProtocolSocketInfo, TcpState};

        let mut tcp = 0_u32;
        let mut udp = 0_u32;
        if let Ok(sockets) = iterate_sockets_info(AddressFamilyFlags::all(), ProtocolFlags::all()) {
            for s in sockets.flatten() {
                match s.protocol_socket_info {
                    ProtocolSocketInfo::Tcp(t) => {
                        if t.state == TcpState::Established {
                            tcp += 1;
                        }
                    }
                    ProtocolSocketInfo::Udp(_) => udp += 1,
                }
            }
        }
        (tcp, udp, proc_count, mac_threads())
    }
    #[cfg(target_os = "freebsd")]
    {
        let _ = proc_count; // FreeBSD 分支的进程/线程数由 ps 统计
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
        (0, 0, proc_count, 0)
    }
}

/// macOS 线程数：sysctlbyname("kern.num_threads") 单次系统调用（无子进程、无 fork/exec）。
/// 注意：该键在 macOS 只有名称形式（无旧式 MIB；KERN_NUM_THREADS 是 FreeBSD 的），
/// 返回含内核线程的总线程数（旧 `ps -axM` 只数用户态，二者量级不同属预期）。
#[cfg(target_os = "macos")]
fn mac_threads() -> u32 {
    let name = c"kern.num_threads";
    let mut value: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::size_t;
    let ret = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            &mut value as *mut libc::c_int as *mut libc::c_void,
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if ret == 0 && value > 0 {
        value as u32
    } else {
        0
    }
}

#[cfg(target_os = "freebsd")]
pub use crate::platform_freebsd::Collector;

#[cfg(test)]
mod zpool_tests {
    use super::*;

    #[test]
    fn parses_os_release_id_and_like() {
        assert_eq!(
            parse_os_release("NAME=Debian\nID=debian\nVERSION_ID=12\n").as_deref(),
            Some("debian")
        );
        assert_eq!(
            parse_os_release("ID=\"ubuntu\"\nID_LIKE=debian\n").as_deref(),
            Some("ubuntu")
        );
        assert_eq!(
            parse_os_release("NAME=Alpine\nID_LIKE=alpine linux\n").as_deref(),
            Some("alpine")
        );
        assert_eq!(parse_os_release("PRETTY_NAME=x\n"), None);
    }

    #[test]
    fn memory_uses_binary_kib_on_all_platforms() {
        // 24 GiB = 25769803776 bytes → 25165824 KiB（前端 ×1024 还原为 24 GiB）。
        assert_eq!(MEM_KIB, 1024);
        assert_eq!(bytes_to_kib(24 * 1024 * 1024 * 1024), 24 * 1024 * 1024);
        assert_eq!(bytes_to_kib(1000), 0);
        assert_eq!(bytes_to_kib(1024), 1);
    }

    #[test]
    fn zpool_argv_must_start_with_list() {
        assert_eq!(ZPOOL_ARGS[0], "list");
        assert!(ZPOOL_ARGS.contains(&"-Hp"));
    }

    #[test]
    fn parses_pool_rows_and_skips_bad_lines() {
        let text = "zroot\t500107862016\t1234567890\t480000000000\tONLINE\n\
                    mypool\t3999750066176\t2000000000000\t1999750066176\tONLINE\n\
                    broken\tnotanumber\t1\t2\tONLINE\n\
                    empty\t0\t0\t0\tONLINE\n";
        let pools = parse_zpool_list(text);
        assert_eq!(pools.len(), 2);
        assert_eq!(pools[0].mount, "zroot");
        assert_eq!(pools[0].fs, "zfs");
        assert_eq!(pools[0].total, 500107862016);
        assert_eq!(pools[0].used, 1234567890);
        assert_eq!(pools[1].mount, "mypool");
        assert_eq!(pools[1].free, 1999750066176);
    }
}
