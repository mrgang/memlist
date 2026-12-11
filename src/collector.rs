use anyhow::Result;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use sysinfo::{Disks, Networks, ProcessesToUpdate, System};

use crate::model::{Sample, rate};

pub struct Collector {
    sys: System,
    disks: Disks,
    networks: Networks,
    prev_disk: Option<(u64, u64)>,
    prev_net: Option<(u64, u64)>,
    prev_at: Option<Instant>,
}

impl Collector {
    pub fn new() -> Result<Self> {
        let mut sys = System::new_all()?;
        let disks = Disks::new_with_refreshed_list()?;
        let networks = Networks::new_with_refreshed_list()?;

        // sysinfo 需要两次 CPU 刷新之间有时间差，否则首采为 0
        sys.refresh_cpu_all();
        std::thread::sleep(Duration::from_millis(250));
        sys.refresh_cpu_all();

        Ok(Self {
            sys,
            disks,
            networks,
            prev_disk: None,
            prev_net: None,
            prev_at: None,
        })
    }

    pub fn collect(&mut self) -> Result<Sample> {
        self.sys.refresh_cpu_all();
        self.sys.refresh_memory();
        self.sys.refresh_processes(ProcessesToUpdate::All, true);
        self.disks.refresh(true);
        self.networks.refresh(true);

        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let at = Instant::now();
        let elapsed = self
            .prev_at
            .map(|p| at.duration_since(p))
            .unwrap_or(Duration::ZERO);
        let seconds = elapsed.as_secs_f64();

        let mut disk_read = 0u64;
        let mut disk_written = 0u64;
        for disk in &self.disks {
            let usage = disk.usage();
            disk_read = disk_read.saturating_add(usage.total_read_bytes);
            disk_written = disk_written.saturating_add(usage.total_written_bytes);
        }

        let mut net_rx = 0u64;
        let mut net_tx = 0u64;
        for (_, net) in &self.networks {
            net_rx = net_rx.saturating_add(net.total_received());
            net_tx = net_tx.saturating_add(net.total_transmitted());
        }

        let (disk_read_bps, disk_write_bps) = match self.prev_disk {
            Some((pr, pw)) => (
                rate(disk_read, pr, seconds),
                rate(disk_written, pw, seconds),
            ),
            None => (0.0, 0.0),
        };
        let (net_rx_bps, net_tx_bps) = match self.prev_net {
            Some((pr, pt)) => (rate(net_rx, pr, seconds), rate(net_tx, pt, seconds)),
            None => (0.0, 0.0),
        };

        self.prev_disk = Some((disk_read, disk_written));
        self.prev_net = Some((net_rx, net_tx));
        self.prev_at = Some(at);

        let mem_total = self.sys.total_memory();
        let mem_used = self.sys.used_memory();
        let load = System::load_average().ok();

        Ok(Sample {
            ts: now,
            cpu_pct: self.sys.global_cpu_usage(),
            cpu_cores: System::physical_core_count().unwrap_or_else(|_| self.sys.cpus().len()),
            mem_total,
            mem_used,
            mem_pct: if mem_total > 0 {
                mem_used as f32 * 100.0 / mem_total as f32
            } else {
                0.0
            },
            swap_total: self.sys.total_swap(),
            swap_used: self.sys.used_swap(),
            load1: load.as_ref().map(|l| l.one),
            load5: load.as_ref().map(|l| l.five),
            load15: load.as_ref().map(|l| l.fifteen),
            disk_read_bps,
            disk_write_bps,
            net_rx_bps,
            net_tx_bps,
            proc_count: self.sys.processes().len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collect_returns_sample() {
        let mut c = Collector::new().expect("collector init");
        let s = c.collect().expect("collect");
        assert!(s.ts > 0);
        assert!(s.mem_used <= s.mem_total || s.mem_total == 0);
        assert!(s.cpu_pct >= 0.0);
    }
}
