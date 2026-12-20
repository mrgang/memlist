use anyhow::{Context, Result, bail};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use sysinfo::{Pid, ProcessesToUpdate, System};

/// 一次 JVM 快照。heap 数据来自 `jstat -gc`，单位 KB；RSS 来自系统进程表。
#[derive(Clone, Debug)]
pub struct JvmSample {
    pub ts: i64,
    pub pid: u32,
    pub rss_bytes: u64,
    pub young_used_k: f64,
    pub old_used_k: f64,
    pub old_cap_k: f64,
    pub meta_used_k: f64,
    pub meta_cap_k: f64,
    pub fgc: u64,
    pub fgct: f64,
    pub gct: f64,
    /// jstat 原始行 + jcmd GC.heap_info 原始输出，便于人工核对
    pub raw: String,
}

/// 从系统进程表里找出所有 java 进程 PID。
pub fn discover_java_pids() -> Result<Vec<u32>> {
    let mut sys = System::new()?;
    sys.refresh_processes(ProcessesToUpdate::All, true);
    let mut pids: Vec<u32> = sys
        .processes()
        .values()
        .filter(|p| {
            let name = p.name().to_string_lossy().to_lowercase();
            name.contains("java")
        })
        .map(|p| p.pid().as_u32())
        .collect();
    pids.sort_unstable();
    Ok(pids)
}

/// 采集指定 PID 的 JVM 状态。
pub fn collect(ts: i64, pid: u32, with_jcmd: bool) -> Result<JvmSample> {
    let mut sys = System::new()?;
    sys.refresh_processes(ProcessesToUpdate::All, true);
    let rss_bytes = sys
        .process(Pid::from_u32(pid))
        .map(|p| p.memory())
        .unwrap_or(0);

    let jstat = run_tool("jstat", &["-gc", &pid.to_string()], Duration::from_secs(5))?;
    // jcmd 需要 attach JVM，默认不调用；只有显式开启才抓取补充信息。
    let raw = if with_jcmd {
        let heap_info = run_tool(
            "jcmd",
            &[&pid.to_string(), "GC.heap_info"],
            Duration::from_secs(5),
        )
        .unwrap_or_else(|e| format!("(jcmd 不可用: {e:#})"));
        format!("{jstat}--- GC.heap_info ---\n{heap_info}")
    } else {
        jstat.clone()
    };

    parse_jstat_gc(&jstat, ts, pid, rss_bytes, raw)
}

/// `jstat -gc` 输出解析：S0C S1C S0U S1U EC EU OC OU MC MU CCSC CCSU YGC YGCT FGC FGCT GCT
pub fn parse_jstat_gc(
    text: &str,
    ts: i64,
    pid: u32,
    rss_bytes: u64,
    raw: String,
) -> Result<JvmSample> {
    let line = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .context("jstat -gc 没有输出")?;
    let cols: Vec<&str> = line.split_whitespace().collect();
    if cols.len() < 17 {
        bail!("jstat -gc 字段不足（{} 列）: {}", cols.len(), line);
    }
    let num = |i: usize| {
        cols[i]
            .parse::<f64>()
            .with_context(|| format!("第 {i} 列不是数字: {}", cols[i]))
    };
    Ok(JvmSample {
        ts,
        pid,
        rss_bytes,
        young_used_k: num(5)?,
        old_used_k: num(7)?,
        old_cap_k: num(6)?,
        meta_used_k: num(9)?,
        meta_cap_k: num(8)?,
        fgc: cols[14].parse::<u64>().context("FGC 列不是整数")?,
        fgct: num(15)?,
        gct: num(16)?,
        raw,
    })
}

fn run_tool(name: &str, args: &[&str], timeout: Duration) -> Result<String> {
    let program = tool_path(name);
    let mut child = Command::new(&program)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("无法执行 {program}，请确认安装了 JDK 并设置了 JAVA_HOME"))?;
    let start = Instant::now();
    loop {
        match child.try_wait()? {
            Some(_) => break,
            None if start.elapsed() >= timeout => {
                let _ = child.kill();
                bail!("{program} 执行超过 {} 秒", timeout.as_secs());
            }
            None => thread::sleep(Duration::from_millis(100)),
        }
    }
    let out = child.wait_with_output()?;
    if !out.status.success() {
        bail!(
            "{program} 失败: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn tool_path(name: &str) -> String {
    if let Ok(home) = std::env::var("JAVA_HOME") {
        let bin = PathBuf::from(home).join("bin");
        for candidate in [name.to_string(), format!("{name}.exe")] {
            let p = bin.join(candidate);
            if p.exists() {
                return p.to_string_lossy().into_owned();
            }
        }
    }
    name.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_jstat_gc_line() {
        let line = "  S0C    S1C    S0U    S1U      EC       EU        OC         OU       MC     MU    CCSC   CCSU   YGC    YGCT    FGC    FGCT     GCT\n 4096.0 4096.0  0.0   1024.0 204800.0 102400.0 8388608.0 4194304.0 131072.0 98304.0 16384.0 12288.0   123    1.234     2    0.567    1.801\n";
        let s = parse_jstat_gc(line, 100, 8, 12345, line.to_string()).unwrap();
        assert_eq!(s.pid, 8);
        assert_eq!(s.young_used_k, 102400.0);
        assert_eq!(s.old_used_k, 4194304.0);
        assert_eq!(s.old_cap_k, 8388608.0);
        assert_eq!(s.meta_used_k, 98304.0);
        assert_eq!(s.fgc, 2);
        assert_eq!(s.fgct, 0.567);
        assert_eq!(s.gct, 1.801);
    }

    #[test]
    fn reject_short_jstat_line() {
        assert!(parse_jstat_gc("1 2 3", 100, 8, 0, String::new()).is_err());
    }
}
