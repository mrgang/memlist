use chrono::{DateTime, Local};

#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub ts: i64,
    pub cpu_pct: f32,
    pub cpu_cores: usize,
    pub mem_total: u64,
    pub mem_used: u64,
    pub mem_pct: f32,
    pub swap_total: u64,
    pub swap_used: u64,
    pub load1: Option<f64>,
    pub load5: Option<f64>,
    pub load15: Option<f64>,
    pub disk_read_bps: f64,
    pub disk_write_bps: f64,
    pub net_rx_bps: f64,
    pub net_tx_bps: f64,
    pub proc_count: usize,
}

impl Sample {
    pub fn local_time(&self) -> Option<DateTime<Local>> {
        DateTime::from_timestamp(self.ts, 0).map(|dt| dt.with_timezone(&Local))
    }
}

pub fn rate(cur: u64, prev: u64, seconds: f64) -> f64 {
    if seconds <= 0.0 {
        return 0.0;
    }
    cur.saturating_sub(prev) as f64 / seconds
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_basic() {
        assert_eq!(rate(1000, 400, 2.0), 300.0);
    }

    #[test]
    fn rate_guard() {
        assert_eq!(rate(100, 200, 1.0), 0.0);
        assert_eq!(rate(100, 0, 0.0), 0.0);
    }

    #[test]
    fn local_time_valid() {
        let s = Sample {
            ts: 0,
            cpu_pct: 0.0,
            cpu_cores: 1,
            mem_total: 0,
            mem_used: 0,
            mem_pct: 0.0,
            swap_total: 0,
            swap_used: 0,
            load1: None,
            load5: None,
            load15: None,
            disk_read_bps: 0.0,
            disk_write_bps: 0.0,
            net_rx_bps: 0.0,
            net_tx_bps: 0.0,
            proc_count: 0,
        };
        assert!(s.local_time().is_some());
    }
}
