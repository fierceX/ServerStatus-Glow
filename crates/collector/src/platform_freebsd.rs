//! FreeBSD 平台采集（无 `sysinfo` 依赖，避免交叉编译时链接 `-lkvm/-lgeom/-ldevstat/...`）。
//!
//! 实现来源：
//! - CPU：`kern.cp_time`（全核聚合 ticks，user/nice/sys/intr/idle）差分算 busy%；
//! - 负载：`getloadavg(3)`；
//! - 内存/swap：`hw.physmem`、`hw.pagesize`、`vm.stats.vm.v_{free,inactive,cache}_count`；
//!   swap 用 `swapinfo -k`（无 sysctl 汇总接口；失败则为 0）；
//! - 磁盘：`getfsstat(2)` + `statfs`（uinque mount，fstype 白名单与 Linux/macOS 一致）；
//! - 网络：`getifaddrs(3)` + `if_data.ifi_ibytes/ifi_obytes`（与 `iface/exclude_iface` 同一套过滤）；
//! - TUPD：沿用 `netstat -n -p tcp` / `ps -ax`（见 `platform::tupd`）。
//!
//! 单位与 Linux 实现一致：内存/swap 以 KiB 上报（bytes/1024），网络累计为字节、速率为 B/s。

use crate::platform::{SysSample, EXPECT_FS};
use glow_protocol::pb::{DiskInfo, ReportRequest, SysInfo};
use std::collections::HashSet;
use std::ffi::{CStr, CString};
use std::sync::Once;
use std::time::Instant;

static ZFS_WARN: Once = Once::new();

pub struct Collector {
    iface: Vec<String>,
    exclude_iface: Vec<String>,
    sys_info: SysSample,
    last_cpu: Option<(u64, u64)>, // (busy ticks, total ticks)
    last_net: (u64, u64),
    first_net: bool,
    last_rate_at: Option<Instant>,
}

impl Collector {
    pub fn new(iface: Vec<String>, exclude_iface: Vec<String>) -> Collector {
        let cpu_num = sysctl_u32("kern.smp.cpus").unwrap_or(1);
        let boot = sysctl_timeval("kern.boottime").unwrap_or(0.0);
        let sys_info = SysSample {
            host_name: sysctl_string("kern.hostname").unwrap_or_default(),
            os_name: std::env::consts::OS.to_string(),
            os_distro: "freebsd".to_string(),
            os_arch: std::env::consts::ARCH.to_string(),
            os_release: sysctl_string("kern.osrelease").unwrap_or_default(),
            kernel_version: sysctl_string("kern.version").unwrap_or_default(),
            cpu_num,
            cpu_brand: sysctl_string("hw.model").unwrap_or_default(),
            cpu_vendor_id: sysctl_string("hw.machine_arch").unwrap_or_default(),
            boot_time: boot as u64,
        };
        Collector {
            iface,
            exclude_iface,
            sys_info,
            last_cpu: None,
            last_net: (0, 0),
            first_net: true,
            last_rate_at: None,
        }
    }

    pub fn sys_info(&self) -> &SysSample {
        &self.sys_info
    }

    pub fn collect(&mut self, sys_info_include: bool) -> ReportRequest {
        let cpu = self.cpu_percent().unwrap_or(0.0);
        let (l1, l5, l15) = loadavg();

        let (mem_total, mem_used) = memory();
        let (swap_total, swap_used) = swap_kb();

        // 网络累计 + 速率
        let (total_in, total_out) = self.network_totals();
        let dt = self.last_rate_at.map(|t| t.elapsed().as_secs_f64()).unwrap_or(0.0);
        self.last_rate_at = Some(Instant::now());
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

        let (tcp, udp, process, thread) = crate::platform::tupd(0);
        let disks = disks();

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

        ReportRequest {
            cpu,
            load_1: l1,
            load_5: l5,
            load_15: l15,
            memory_total: mem_total,
            memory_used: mem_used,
            swap_total,
            swap_used,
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

    fn skip_iface(&self, name: &str) -> bool {
        if !self.iface.is_empty() {
            return !self.iface.iter().any(|i| i == name);
        }
        self.exclude_iface.iter().any(|sk| name.contains(sk.as_str()))
    }

    fn network_totals(&self) -> (u64, u64) {
        let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
        if unsafe { libc::getifaddrs(&mut head) } != 0 {
            return (0, 0);
        }
        let mut total_in = 0_u64;
        let mut total_out = 0_u64;
        let mut cur = head;
        while !cur.is_null() {
            let ifa = unsafe { &*cur };
            if !ifa.ifa_addr.is_null() && !ifa.ifa_data.is_null() {
                let family = unsafe { (*ifa.ifa_addr).sa_family as i32 };
                if family == libc::AF_LINK {
                    let name = unsafe { CStr::from_ptr(ifa.ifa_name) }.to_string_lossy().to_string();
                    if !self.skip_iface(&name) {
                        let data = unsafe { &*(ifa.ifa_data as *const libc::if_data) };
                        total_in = total_in.saturating_add(data.ifi_ibytes);
                        total_out = total_out.saturating_add(data.ifi_obytes);
                    }
                }
            }
            cur = unsafe { (*cur).ifa_next };
        }
        unsafe { libc::freeifaddrs(head) };
        (total_in, total_out)
    }

    /// `kern.cp_time` 差分 → busy%（首次采样返回 None，由下一次开始给值）。
    fn cpu_percent(&mut self) -> Option<f64> {
        let ticks = cp_time()?;
        let total: u64 = ticks.iter().sum();
        let busy: u64 = total - ticks.get(4).copied().unwrap_or(0); // CPUSTATES=5，最后一项 idle
        let out = self.last_cpu.map(|(pb, pt)| {
            let db = busy.saturating_sub(pb) as f64;
            let dt = total.saturating_sub(pt) as f64;
            if dt > 0.0 {
                (db / dt * 100.0).clamp(0.0, 100.0)
            } else {
                0.0
            }
        });
        self.last_cpu = Some((busy, total));
        out
    }
}

// ---------------- sysctl helpers ----------------

fn sysctl_bytes(name: &str) -> Option<Vec<u8>> {
    let cname = CString::new(name).ok()?;
    let mut len: libc::size_t = 0;
    let rc = unsafe { libc::sysctlbyname(cname.as_ptr(), std::ptr::null_mut(), &mut len, std::ptr::null_mut(), 0) };
    if rc != 0 || len == 0 {
        return None;
    }
    let mut buf = vec![0_u8; len];
    let rc = unsafe {
        libc::sysctlbyname(
            cname.as_ptr(),
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        return None;
    }
    buf.truncate(len);
    Some(buf)
}

fn sysctl_string(name: &str) -> Option<String> {
    let buf = sysctl_bytes(name)?;
    let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
    Some(String::from_utf8_lossy(&buf[..end]).trim().to_string())
}

fn sysctl_u32(name: &str) -> Option<u32> {
    let buf = sysctl_bytes(name)?;
    if buf.len() >= 4 {
        Some(u32::from_ne_bytes(buf[..4].try_into().ok()?))
    } else {
        None
    }
}

fn sysctl_u64(name: &str) -> Option<u64> {
    let buf = sysctl_bytes(name)?;
    if buf.len() >= 8 {
        Some(u64::from_ne_bytes(buf[..8].try_into().ok()?))
    } else {
        None
    }
}

/// `kern.boottime` 是 `struct timeval`。
fn sysctl_timeval(name: &str) -> Option<f64> {
    let buf = sysctl_bytes(name)?;
    if buf.len() < 8 {
        return None;
    }
    let sec = i64::from_ne_bytes(buf[0..8].try_into().ok()?);
    if buf.len() >= 12 {
        let usec = i32::from_ne_bytes(buf[8..12].try_into().ok()?);
        Some(sec as f64 + usec as f64 / 1_000_000.0)
    } else {
        Some(sec as f64)
    }
}

/// FreeBSD `CPUSTATES=5`：user, nice, sys, intr, idle（c_long 数组）。
fn cp_time() -> Option<Vec<u64>> {
    let buf = sysctl_bytes("kern.cp_time")?;
    let n = buf.len() / std::mem::size_of::<libc::c_long>();
    if n < 5 {
        return None;
    }
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let start = i * std::mem::size_of::<libc::c_long>();
        let raw = i64::from_ne_bytes(buf[start..start + 8].try_into().ok()?);
        out.push(raw.max(0) as u64);
    }
    Some(out)
}

fn loadavg() -> (f64, f64, f64) {
    let mut v = [0_f64; 3];
    let rc = unsafe { libc::getloadavg(v.as_mut_ptr(), 3) };
    if rc == 3 {
        (v[0], v[1], v[2])
    } else {
        (0.0, 0.0, 0.0)
    }
}

fn memory() -> (u64, u64) {
    let pagesize = sysctl_u64("hw.pagesize").unwrap_or(4096);
    let total = sysctl_u64("hw.physmem").unwrap_or(0);
    let free = sysctl_u32("vm.stats.vm.v_free_count").unwrap_or(0) as u64;
    let inactive = sysctl_u32("vm.stats.vm.v_inactive_count").unwrap_or(0) as u64;
    let cache = sysctl_u32("vm.stats.vm.v_cache_count").unwrap_or(0) as u64;
    let available = (free + inactive + cache) * pagesize;
    let used = total.saturating_sub(available);
    (total / 1024, used / 1024)
}

/// 解析 `swapinfo -k` 的 TOTAL 行（单位 KiB）。
fn swap_kb() -> (u64, u64) {
    let out = std::process::Command::new("swapinfo")
        .arg("-k")
        .output()
        .ok()
        .filter(|o| o.status.success());
    let Some(out) = out else { return (0, 0) };
    let text = String::from_utf8_lossy(&out.stdout);
    let mut total = 0_u64;
    let mut used = 0_u64;
    for line in text.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        // Device 1K-blocks Used Avail Capacity
        if cols.first().map(|c| c.eq_ignore_ascii_case("total")).unwrap_or(false) && cols.len() >= 3 {
            total = cols[1].parse().unwrap_or(0);
            used = cols[2].parse().unwrap_or(0);
            break;
        }
    }
    (total, used)
}

fn cstr_arr<const N: usize>(arr: &[libc::c_char; N]) -> String {
    let bytes: Vec<u8> = arr.iter().take_while(|c| **c != 0).map(|c| *c as u8).collect();
    String::from_utf8_lossy(&bytes).to_string()
}

/// 磁盘：ZFS 使用 `zpool list` 的**池级**容量；非 ZFS 使用 `getfsstat`。
/// 若存在 ZFS 但 `zpool` 不可用：**跳过数据集**（避免展示 /pool/xxx 数据集造成误导）并只告警一次。
fn disks() -> Vec<DiskInfo> {
    let mut out = crate::platform::zpool_pools();
    let mut zfs_datasets = false;
    // 先取数量，再分配缓冲
    let count = unsafe { libc::getfsstat(std::ptr::null_mut(), 0, libc::MNT_NOWAIT) };
    if count <= 0 {
        return Vec::new();
    }
    let mut buf: Vec<libc::statfs> = Vec::with_capacity(count as usize);
    let n = unsafe {
        libc::getfsstat(
            buf.as_mut_ptr(),
            (count as usize * std::mem::size_of::<libc::statfs>()) as libc::c_long,
            libc::MNT_NOWAIT,
        )
    };
    if n <= 0 {
        return Vec::new();
    }
    unsafe { buf.set_len(n as usize) };

    let mut seen = HashSet::new();
    for fs in buf {
        let fstype = cstr_arr(&fs.f_fstypename).to_lowercase();
        if fstype == "zfs" {
            zfs_datasets = true;
            continue; // ZFS 由 zpool 池级统计处理
        }
        if !EXPECT_FS.contains(&fstype.as_str()) {
            continue;
        }
        let mount = cstr_arr(&fs.f_mntonname);
        if !seen.insert(mount.clone()) {
            continue;
        }
        let total = fs.f_blocks as u64 * fs.f_bsize as u64;
        let free = fs.f_bavail as u64 * fs.f_bsize as u64;
        out.push(DiskInfo {
            mount,
            fs: fstype,
            total,
            used: total.saturating_sub(free),
            free,
        });
    }
    if zfs_datasets && !out.iter().any(|d| d.fs == "zfs") {
        ZFS_WARN.call_once(|| {
            tracing::warn!(
                "zfs datasets detected but `zpool list` unavailable/failed; datasets are skipped to avoid misleading per-dataset capacity (check /sbin/zpool in PATH/permissions)"
            );
        });
    }
    out
}
