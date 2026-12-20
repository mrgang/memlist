use anyhow::Result;
use rusqlite::{Connection, Row, params};
use std::cell::Cell;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::jvm::JvmSample;
use crate::model::Sample;

const COLUMNS: &str = "ts, cpu_pct, cpu_cores, mem_total, mem_used, mem_pct, \
     swap_total, swap_used, load1, load5, load15, \
     disk_read_bps, disk_write_bps, net_rx_bps, net_tx_bps, proc_count";

const JVM_COLUMNS: &str = "ts, pid, rss_bytes, young_used_k, old_used_k, old_cap_k, \
     meta_used_k, meta_cap_k, fgc, fgct, gct, raw";

/// 至少每小时把 WAL 里的数据 checkpoint 回主库，避免只拷 .db 时数据滞后过久。
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(3600);

pub struct Store {
    conn: Connection,
    last_checkpoint: Cell<Instant>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA busy_timeout=5000;
             PRAGMA journal_size_limit=1048576;
             CREATE TABLE IF NOT EXISTS samples (
                 ts INTEGER PRIMARY KEY,
                 cpu_pct REAL NOT NULL,
                 cpu_cores INTEGER NOT NULL,
                 mem_total INTEGER NOT NULL,
                 mem_used INTEGER NOT NULL,
                 mem_pct REAL NOT NULL,
                 swap_total INTEGER NOT NULL,
                 swap_used INTEGER NOT NULL,
                 load1 REAL,
                 load5 REAL,
                 load15 REAL,
                 disk_read_bps REAL NOT NULL,
                 disk_write_bps REAL NOT NULL,
                 net_rx_bps REAL NOT NULL,
                 net_tx_bps REAL NOT NULL,
                 proc_count INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS jvm_samples (
                 ts INTEGER NOT NULL,
                 pid INTEGER NOT NULL,
                 rss_bytes INTEGER NOT NULL,
                 young_used_k REAL NOT NULL,
                 old_used_k REAL NOT NULL,
                 old_cap_k REAL NOT NULL,
                 meta_used_k REAL NOT NULL,
                 meta_cap_k REAL NOT NULL,
                 fgc INTEGER NOT NULL,
                 fgct REAL NOT NULL,
                 gct REAL NOT NULL,
                 raw TEXT NOT NULL,
                 PRIMARY KEY (ts, pid)
             );
             CREATE INDEX IF NOT EXISTS idx_jvm_samples_ts ON jvm_samples(ts);",
        )?;
        Ok(Self {
            conn,
            last_checkpoint: Cell::new(Instant::now()),
        })
    }

    /// PASSIVE 不阻塞其它读写；失败只记日志，不影响采样。
    fn maybe_checkpoint(&self) {
        if self.last_checkpoint.get().elapsed() < CHECKPOINT_INTERVAL {
            return;
        }
        if let Err(e) = self.conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);") {
            log::warn!("WAL checkpoint 失败: {e}");
        }
        self.last_checkpoint.set(Instant::now());
    }

    pub fn insert(&self, s: &Sample) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO samples (
                 ts, cpu_pct, cpu_cores, mem_total, mem_used, mem_pct,
                 swap_total, swap_used, load1, load5, load15,
                 disk_read_bps, disk_write_bps, net_rx_bps, net_tx_bps, proc_count
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
            params![
                s.ts,
                s.cpu_pct,
                s.cpu_cores as i64,
                s.mem_total as i64,
                s.mem_used as i64,
                s.mem_pct,
                s.swap_total as i64,
                s.swap_used as i64,
                s.load1,
                s.load5,
                s.load15,
                s.disk_read_bps,
                s.disk_write_bps,
                s.net_rx_bps,
                s.net_tx_bps,
                s.proc_count as i64,
            ],
        )?;
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn insert_jvm(&self, s: &JvmSample) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO jvm_samples (
                 ts, pid, rss_bytes, young_used_k, old_used_k, old_cap_k,
                 meta_used_k, meta_cap_k, fgc, fgct, gct, raw
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                s.ts,
                s.pid as i64,
                s.rss_bytes as i64,
                s.young_used_k,
                s.old_used_k,
                s.old_cap_k,
                s.meta_used_k,
                s.meta_cap_k,
                s.fgc as i64,
                s.fgct,
                s.gct,
                s.raw,
            ],
        )?;
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn latest_jvm(&self, limit: usize) -> Result<Vec<JvmSample>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {JVM_COLUMNS} FROM jvm_samples ORDER BY ts DESC, pid LIMIT ?1"
        ))?;
        let rows = stmt.query_map(params![limit as i64], map_jvm)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn latest(&self, limit: usize) -> Result<Vec<Sample>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {COLUMNS} FROM samples ORDER BY ts DESC LIMIT ?1"
        ))?;
        let rows = stmt.query_map(params![limit as i64], map_sample)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn range(&self, from: i64, to: i64) -> Result<Vec<Sample>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {COLUMNS} FROM samples WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts ASC"
        ))?;
        let rows = stmt.query_map(params![from, to], map_sample)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn export_csv<W: Write>(&self, from: i64, to: i64, out: &mut W) -> Result<usize> {
        writeln!(
            out,
            "time,ts,cpu_pct,cpu_cores,mem_total,mem_used,mem_pct,swap_total,swap_used,load1,load5,load15,disk_read_bps,disk_write_bps,net_rx_bps,net_tx_bps,proc_count"
        )?;
        let samples = self.range(from, to)?;
        for s in &samples {
            let time = s
                .local_time()
                .map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string())
                .unwrap_or_default();
            writeln!(
                out,
                "{},{},{:.2},{},{},{},{:.2},{},{},{},{},{},{:.0},{:.0},{:.0},{:.0},{}",
                time,
                s.ts,
                s.cpu_pct,
                s.cpu_cores,
                s.mem_total,
                s.mem_used,
                s.mem_pct,
                s.swap_total,
                s.swap_used,
                fmt_opt(s.load1),
                fmt_opt(s.load5),
                fmt_opt(s.load15),
                s.disk_read_bps,
                s.disk_write_bps,
                s.net_rx_bps,
                s.net_tx_bps,
                s.proc_count,
            )?;
        }
        Ok(samples.len())
    }

    pub fn export_jvm_csv<W: Write>(&self, from: i64, to: i64, out: &mut W) -> Result<usize> {
        writeln!(
            out,
            "time,ts,pid,rss_bytes,young_used_k,old_used_k,old_cap_k,meta_used_k,meta_cap_k,fgc,fgct,gct"
        )?;
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {JVM_COLUMNS} FROM jvm_samples WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts ASC, pid"
        ))?;
        let rows = stmt.query_map(params![from, to], map_jvm)?;
        let mut count = 0usize;
        for row in rows {
            let s = row?;
            let time = chrono::DateTime::from_timestamp(s.ts, 0)
                .map(|d| {
                    d.with_timezone(&chrono::Local)
                        .format("%Y-%m-%d %H:%M:%S")
                        .to_string()
                })
                .unwrap_or_default();
            writeln!(
                out,
                "{},{},{},{},{:.0},{:.0},{:.0},{:.0},{:.0},{},{},{}",
                time,
                s.ts,
                s.pid,
                s.rss_bytes,
                s.young_used_k,
                s.old_used_k,
                s.old_cap_k,
                s.meta_used_k,
                s.meta_cap_k,
                s.fgc,
                s.fgct,
                s.gct,
            )?;
            count += 1;
        }
        Ok(count)
    }

    pub fn purge_before(&self, cutoff: i64) -> Result<usize> {
        let n = self
            .conn
            .execute("DELETE FROM samples WHERE ts < ?1", params![cutoff])?;
        Ok(n)
    }
}

fn fmt_opt(v: Option<f64>) -> String {
    v.map(|x| x.to_string()).unwrap_or_default()
}

fn map_jvm(row: &Row<'_>) -> rusqlite::Result<JvmSample> {
    Ok(JvmSample {
        ts: row.get(0)?,
        pid: row.get::<_, i64>(1)? as u32,
        rss_bytes: row.get::<_, i64>(2)? as u64,
        young_used_k: row.get(3)?,
        old_used_k: row.get(4)?,
        old_cap_k: row.get(5)?,
        meta_used_k: row.get(6)?,
        meta_cap_k: row.get(7)?,
        fgc: row.get::<_, i64>(8)? as u64,
        fgct: row.get(9)?,
        gct: row.get(10)?,
        raw: row.get(11)?,
    })
}

fn map_sample(row: &Row<'_>) -> rusqlite::Result<Sample> {
    Ok(Sample {
        ts: row.get(0)?,
        cpu_pct: row.get(1)?,
        cpu_cores: row.get::<_, i64>(2)? as usize,
        mem_total: row.get::<_, i64>(3)? as u64,
        mem_used: row.get::<_, i64>(4)? as u64,
        mem_pct: row.get(5)?,
        swap_total: row.get::<_, i64>(6)? as u64,
        swap_used: row.get::<_, i64>(7)? as u64,
        load1: row.get(8)?,
        load5: row.get(9)?,
        load15: row.get(10)?,
        disk_read_bps: row.get(11)?,
        disk_write_bps: row.get(12)?,
        net_rx_bps: row.get(13)?,
        net_tx_bps: row.get(14)?,
        proc_count: row.get::<_, i64>(15)? as usize,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_store(name: &str) -> (Store, std::path::PathBuf) {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("memlist-test-{name}-{unique}"));
        let path = dir.join("test.db");
        (Store::open(&path).unwrap(), path)
    }

    fn sample(ts: i64) -> Sample {
        Sample {
            ts,
            cpu_pct: 12.5,
            cpu_cores: 8,
            mem_total: 1000,
            mem_used: 400,
            mem_pct: 40.0,
            swap_total: 100,
            swap_used: 10,
            load1: Some(1.0),
            load5: Some(2.0),
            load15: Some(3.0),
            disk_read_bps: 100.0,
            disk_write_bps: 200.0,
            net_rx_bps: 300.0,
            net_tx_bps: 400.0,
            proc_count: 42,
        }
    }

    #[test]
    fn insert_query_and_export() {
        let (store, path) = test_store("crud");
        store.insert(&sample(100)).unwrap();
        store.insert(&sample(200)).unwrap();

        let latest = store.latest(1).unwrap();
        assert_eq!(latest.len(), 1);
        assert_eq!(latest[0].ts, 200);
        assert_eq!(latest[0].proc_count, 42);

        let rows = store.range(100, 150).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts, 100);

        let mut buf = Vec::new();
        let count = store.export_csv(0, 300, &mut buf).unwrap();
        assert_eq!(count, 2);
        let text = String::from_utf8(buf).unwrap();
        assert!(text.starts_with("time,ts,cpu_pct"));
        assert_eq!(text.lines().count(), 3);

        std::fs::remove_dir_all(path.parent().unwrap()).ok();
    }

    #[test]
    fn insert_query_jvm() {
        let (store, path) = test_store("jvm");
        let sample = JvmSample {
            ts: 100,
            pid: 8,
            rss_bytes: 1024,
            young_used_k: 10.0,
            old_used_k: 20.0,
            old_cap_k: 100.0,
            meta_used_k: 5.0,
            meta_cap_k: 50.0,
            fgc: 2,
            fgct: 0.5,
            gct: 1.5,
            raw: "jstat".to_string(),
        };
        store.insert_jvm(&sample).unwrap();
        let rows = store.latest_jvm(10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].pid, 8);
        assert_eq!(rows[0].old_used_k, 20.0);
        assert_eq!(rows[0].fgc, 2);
        let mut buf = Vec::new();
        assert_eq!(store.export_jvm_csv(0, 200, &mut buf).unwrap(), 1);
        assert!(
            String::from_utf8(buf)
                .unwrap()
                .starts_with("time,ts,pid,rss_bytes")
        );
        std::fs::remove_dir_all(path.parent().unwrap()).ok();
    }

    #[test]
    fn checkpoint_after_interval() {
        let (store, path) = test_store("checkpoint");
        let old = Instant::now() - Duration::from_secs(7200);
        store.last_checkpoint.set(old);
        store.insert(&sample(100)).unwrap();
        assert!(store.last_checkpoint.get() > old);
        assert_eq!(store.latest(1).unwrap()[0].ts, 100);
        std::fs::remove_dir_all(path.parent().unwrap()).ok();
    }

    #[test]
    fn purge_old_rows() {
        let (store, path) = test_store("purge");
        store.insert(&sample(100)).unwrap();
        store.insert(&sample(900)).unwrap();
        assert_eq!(store.purge_before(500).unwrap(), 1);
        assert_eq!(store.latest(10).unwrap().len(), 1);
        std::fs::remove_dir_all(path.parent().unwrap()).ok();
    }
}
