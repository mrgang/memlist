mod collector;
mod jvm;
mod model;
mod store;

use anyhow::{Context, Result, bail};
use chrono::{Local, NaiveDate};
use clap::{Parser, Subcommand};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use collector::Collector;
use store::Store;

#[derive(Parser)]
#[command(name = "memlist", version, about = "本地系统资源采样记录器")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// 前台常驻采样，Ctrl+C 退出
    Run {
        /// 采样间隔（秒），60 时对齐整分钟
        #[arg(long, default_value_t = 60)]
        interval: u64,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 查看最近 N 条记录
    Status {
        /// 显示的记录条数
        #[arg(short, long = "lines", default_value_t = 20)]
        n: usize,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 导出指定时间范围的 CSV
    Export {
        /// 起始时间，YYYY-MM-DD 或 unix 秒
        #[arg(long)]
        from: String,
        /// 结束时间，YYYY-MM-DD 或 unix 秒
        #[arg(long)]
        to: String,
        /// 输出 CSV 文件路径
        #[arg(short, long)]
        out: PathBuf,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 删除超过保留天数的旧记录
    Clean {
        /// 保留最近 N 天
        #[arg(long, default_value_t = 90)]
        retain_days: u64,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 采样 Java 进程 JVM 状态（需目标机器安装 JDK 的 jstat/jcmd）
    Jvm {
        /// 只采样一次就退出
        #[arg(long)]
        once: bool,
        /// 额外执行 jcmd GC.heap_info（需 attach JVM，可能短暂停顿；默认关闭）
        #[arg(long)]
        jcmd: bool,
        /// 指定 Java 进程 PID，默认自动发现所有 java 进程
        #[arg(long)]
        pid: Option<u32>,
        /// 采样间隔（秒），默认 60
        #[arg(long, default_value_t = 60)]
        interval: u64,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 导出 JVM 采样 CSV，用于和系统内存曲线对照
    JvmExport {
        /// 起始时间，YYYY-MM-DD 或 unix 秒
        #[arg(long)]
        from: String,
        /// 结束时间，YYYY-MM-DD 或 unix 秒
        #[arg(long)]
        to: String,
        /// 输出 CSV 文件路径
        #[arg(short, long)]
        out: PathBuf,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 查看最近 N 条 JVM 采样（老年代/元空间/FGC 与系统内存对照）
    JvmLog {
        /// 显示的记录条数
        #[arg(short, long = "lines", default_value_t = 20)]
        n: usize,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// 生成后台自启配置（不自动加载）
    Install {
        /// 采样间隔（秒），默认 60
        #[arg(long, default_value_t = 60)]
        interval: u64,
        /// 数据库路径，默认与可执行文件同目录的 memlist.db
        #[arg(long)]
        db: Option<PathBuf>,
    },
}

fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cli = Cli::parse();
    match cli.cmd {
        Command::Run { interval, db } => run(interval, db),
        Command::Status { n, db } => status(n, db),
        Command::Export { from, to, out, db } => export(&from, &to, &out, db),
        Command::Clean { retain_days, db } => clean(retain_days, db),
        Command::Jvm {
            once,
            jcmd,
            pid,
            interval,
            db,
        } => jvm(once, jcmd, pid, interval, db),
        Command::JvmLog { n, db } => jvm_log(n, db),
        Command::JvmExport { from, to, out, db } => jvm_export(&from, &to, &out, db),
        Command::Install { interval, db } => install(interval, db),
    }
}

fn db_path(explicit: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(p) = explicit {
        return Ok(p);
    }
    let exe = std::env::current_exe().context("无法定位可执行文件")?;
    let dir = exe.parent().context("可执行文件没有父目录")?;
    Ok(dir.join("memlist.db"))
}

fn run(interval: u64, db: Option<PathBuf>) -> Result<()> {
    let path = db_path(db)?;
    let store = Store::open(&path)?;
    let mut collector = Collector::new()?;
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst))?;

    let aligned = interval == 60;
    log::info!("采样间隔 {}s，数据库 {}", interval, path.display());

    loop {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        if aligned {
            let wait = 60 - (unix_now() % 60);
            sleep_until(Duration::from_secs(wait), &stop);
        }
        if stop.load(Ordering::SeqCst) {
            break;
        }

        let sample = collector.collect()?;
        store.insert(&sample)?;
        let t = sample
            .local_time()
            .map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string())
            .unwrap_or_default();
        println!(
            "{} cpu={:5.1}% mem={:5.1}% disk={:.0}/{:.0} B/s net={:.0}/{:.0} B/s procs={}",
            t,
            sample.cpu_pct,
            sample.mem_pct,
            sample.disk_read_bps,
            sample.disk_write_bps,
            sample.net_rx_bps,
            sample.net_tx_bps,
            sample.proc_count,
        );

        if !aligned {
            sleep_until(Duration::from_secs(interval), &stop);
        }
    }
    log::info!("已退出");
    Ok(())
}

fn status(n: usize, db: Option<PathBuf>) -> Result<()> {
    let path = db_path(db)?;
    if !path.exists() {
        bail!("数据库不存在: {}，先运行 memlist run", path.display());
    }
    let store = Store::open(&path)?;
    let rows = store.latest(n)?;
    println!(
        "{:<19} {:>6} {:>6} {:>10} {:>13} {:>13} {:>6}",
        "time", "cpu%", "mem%", "mem_M", "disk_r_B/s", "disk_w_B/s", "procs"
    );
    for s in rows {
        let t = s
            .local_time()
            .map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string())
            .unwrap_or_default();
        println!(
            "{:<19} {:>6.1} {:>6.1} {:>10} {:>13.0} {:>13.0} {:>6}",
            t,
            s.cpu_pct,
            s.mem_pct,
            mib(s.mem_used),
            s.disk_read_bps,
            s.disk_write_bps,
            s.proc_count,
        );
    }
    Ok(())
}

fn export(from: &str, to: &str, out: &Path, db: Option<PathBuf>) -> Result<()> {
    let path = db_path(db)?;
    if !path.exists() {
        bail!("数据库不存在: {}，先运行 memlist run", path.display());
    }
    let store = Store::open(&path)?;
    let start = parse_boundary(from, false)?;
    let end = parse_boundary(to, true)?;
    if let Some(parent) = out.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let mut file = fs::File::create(out)?;
    let n = store.export_csv(start, end, &mut file)?;
    file.flush()?;
    println!("已导出 {} 条到 {}", n, out.display());
    Ok(())
}

fn clean(retain_days: u64, db: Option<PathBuf>) -> Result<()> {
    let path = db_path(db)?;
    if !path.exists() {
        bail!("数据库不存在: {}", path.display());
    }
    let store = Store::open(&path)?;
    let cutoff = unix_now() as i64 - retain_days as i64 * 86400;
    let n = store.purge_before(cutoff)?;
    println!("已删除 {} 条早于 {} 天的记录", n, retain_days);
    Ok(())
}

fn jvm(
    once: bool,
    with_jcmd: bool,
    pid: Option<u32>,
    interval: u64,
    db: Option<PathBuf>,
) -> Result<()> {
    let path = db_path(db)?;
    let store = Store::open(&path)?;
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst))?;
    log::info!("JVM 采样间隔 {}s，数据库 {}", interval, path.display());

    loop {
        let ts = unix_now() as i64;
        let t = chrono::DateTime::from_timestamp(ts, 0)
            .map(|d| {
                d.with_timezone(&Local)
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string()
            })
            .unwrap_or_default();
        let pids = match pid {
            Some(p) => vec![p],
            None => jvm::discover_java_pids()?,
        };
        if pids.is_empty() {
            log::warn!("未发现 java 进程");
        }
        for p in pids {
            match jvm::collect(ts, p, with_jcmd) {
                Ok(s) => {
                    store.insert_jvm(&s)?;
                    println!(
                        "{} pid={:<6} rss={:>6.0}M old={:>6.0}/{:.0}M meta={:>5.0}M FGC={:<4} FGCT={:.2}s",
                        t,
                        s.pid,
                        s.rss_bytes as f64 / 1024.0 / 1024.0,
                        kib(s.old_used_k),
                        kib(s.old_cap_k),
                        kib(s.meta_used_k),
                        s.fgc,
                        s.fgct,
                    );
                }
                Err(e) => log::warn!("pid {p} 采样失败: {e:#}"),
            }
        }
        if once || stop.load(Ordering::SeqCst) {
            break;
        }
        sleep_until(Duration::from_secs(interval), &stop);
    }
    Ok(())
}

fn jvm_log(n: usize, db: Option<PathBuf>) -> Result<()> {
    let path = db_path(db)?;
    if !path.exists() {
        bail!("数据库不存在: {}，先运行 memlist jvm", path.display());
    }
    let store = Store::open(&path)?;
    let rows = store.latest_jvm(n)?;
    println!(
        "{:<19} {:>7} {:>9} {:>18} {:>10} {:>6} {:>10}",
        "time", "pid", "rss_M", "old_used/cap_M", "meta_M", "fgc", "fgct_s"
    );
    for s in rows {
        let t = chrono::DateTime::from_timestamp(s.ts, 0)
            .map(|d| {
                d.with_timezone(&Local)
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string()
            })
            .unwrap_or_default();
        println!(
            "{:<19} {:>7} {:>9.0} {:>18} {:>10.0} {:>6} {:>10.2}",
            t,
            s.pid,
            s.rss_bytes as f64 / 1024.0 / 1024.0,
            format!("{:.0}/{:.0}", kib(s.old_used_k), kib(s.old_cap_k)),
            kib(s.meta_used_k),
            s.fgc,
            s.fgct,
        );
    }
    Ok(())
}

fn jvm_export(from: &str, to: &str, out: &Path, db: Option<PathBuf>) -> Result<()> {
    let path = db_path(db)?;
    if !path.exists() {
        bail!("数据库不存在: {}", path.display());
    }
    let store = Store::open(&path)?;
    let start = parse_boundary(from, false)?;
    let end = parse_boundary(to, true)?;
    if let Some(parent) = out.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let mut file = fs::File::create(out)?;
    let n = store.export_jvm_csv(start, end, &mut file)?;
    file.flush()?;
    println!("已导出 {} 条 JVM 记录到 {}", n, out.display());
    Ok(())
}

fn install(interval: u64, db: Option<PathBuf>) -> Result<()> {
    let exe_path = std::env::current_exe()?;
    let exe = exe_path.to_string_lossy().into_owned();

    #[cfg(target_os = "macos")]
    {
        let mut args = vec![
            format!("<string>{exe}</string>"),
            "<string>run</string>".to_string(),
            "<string>--interval</string>".to_string(),
            format!("<string>{interval}</string>"),
        ];
        if let Some(p) = db {
            args.push("<string>--db</string>".to_string());
            args.push(format!(
                "<string>{}</string>",
                xml_escape(&p.to_string_lossy())
            ));
        }
        let program_args = args.join("\n        ");
        let home = std::env::var("HOME").context("HOME 未设置")?;
        let agents = Path::new(&home).join("Library/LaunchAgents");
        let logs = Path::new(&home).join("Library/Logs");
        fs::create_dir_all(&agents)?;
        fs::create_dir_all(&logs)?;
        let plist = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
             <plist version=\"1.0\"><dict>\n  \
             <key>Label</key><string>com.ligang.memlist</string>\n  \
             <key>ProgramArguments</key>\n  <array>\n        {program_args}\n  </array>\n  \
             <key>RunAtLoad</key><true/>\n  \
             <key>KeepAlive</key><true/>\n  \
             <key>StandardOutPath</key><string>{log}</string>\n  \
             <key>StandardErrorPath</key><string>{errlog}</string>\n\
             </dict></plist>\n",
            log = logs.join("memlist.out.log").display(),
            errlog = logs.join("memlist.err.log").display(),
        );
        let target = agents.join("com.ligang.memlist.plist");
        fs::write(&target, plist)?;
        println!("已生成 {}", target.display());
        println!("加载: launchctl load {}", target.display());
        println!("卸载: launchctl unload {}", target.display());
    }

    #[cfg(target_os = "windows")]
    {
        let mut arguments = format!("run --interval {interval}");
        if let Some(p) = db {
            arguments.push_str(&format!(" --db \"{}\"", p.to_string_lossy()));
        }
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
<Task version=\"1.2\" xmlns=\"http://schemas.microsoft.com/windows/2004/02/mit/task\">\n\
  <RegistrationInfo>\n    <Description>memlist resource monitor</Description>\n  </RegistrationInfo>\n\
  <Triggers>\n    <LogonTrigger><Enabled>true</Enabled></LogonTrigger>\n  </Triggers>\n\
  <Principals>\n    <Principal id=\"Author\">\n      <LogonType>InteractiveToken</LogonType>\n      <RunLevel>LeastPrivilege</RunLevel>\n    </Principal>\n  </Principals>\n\
  <Settings>\n\
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>\n\
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>\n\
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>\n\
    <AllowHardTerminate>true</AllowHardTerminate>\n\
    <StartWhenAvailable>true</StartWhenAvailable>\n\
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>\n\
    <RunOnlyIfIdle>false</RunOnlyIfIdle>\n\
    <Enabled>true</Enabled>\n\
    <Hidden>false</Hidden>\n\
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>\n\
    <Priority>7</Priority>\n\
    <RestartOnFailure>\n      <Interval>PT1M</Interval>\n      <Count>3</Count>\n    </RestartOnFailure>\n\
  </Settings>\n\
  <Actions Context=\"Author\">\n    <Exec>\n      <Command>{exe}</Command>\n      <Arguments>{args}</Arguments>\n    </Exec>\n  </Actions>\n\
</Task>\n",
            exe = xml_escape(&exe),
            args = xml_escape(&arguments),
        );
        let dir = exe_path.parent().context("可执行文件没有父目录")?;
        let target = dir.join("memlist-task.xml");
        fs::write(&target, xml)?;
        println!("已生成 {}", target.display());
        println!(
            "导入任务: schtasks /create /tn memlist /xml \"{}\" /f",
            target.display()
        );
        println!("启动: schtasks /run /tn memlist");
        println!("停止: schtasks /end /tn memlist");
        println!("删除: schtasks /delete /tn memlist /f");
    }

    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        let mut exec_start = format!("{exe} run --interval {interval}");
        if let Some(p) = db {
            exec_start.push_str(&format!(" --db {}", p.to_string_lossy()));
        }
        println!(
            "# 保存到 ~/.config/systemd/user/memlist.service 后执行 systemctl --user enable --now memlist"
        );
        println!(
            "[Unit]\nDescription=memlist resource monitor\n\n[Service]\nExecStart={exec_start}\nRestart=always\n\n[Install]\nWantedBy=default.target"
        );
    }
    Ok(())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn sleep_until(duration: Duration, stop: &AtomicBool) {
    let mut left = duration;
    while left > Duration::ZERO && !stop.load(Ordering::SeqCst) {
        let step = left.min(Duration::from_millis(250));
        std::thread::sleep(step);
        left = left.saturating_sub(step);
    }
}

fn parse_boundary(s: &str, end: bool) -> Result<i64> {
    if let Ok(ts) = s.parse::<i64>() {
        return Ok(ts);
    }
    if let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        let (h, m, sec) = if end { (23, 59, 59) } else { (0, 0, 0) };
        let naive = date.and_hms_opt(h, m, sec).context("日期时间无效")?;
        let local = naive
            .and_local_timezone(Local)
            .single()
            .context("本地时间不唯一")?;
        return Ok(local.timestamp());
    }
    bail!("时间格式不支持: {s}，请用 YYYY-MM-DD 或 unix 秒")
}

fn mib(bytes: u64) -> String {
    format!("{:.0}M", bytes as f64 / 1024.0 / 1024.0)
}

fn kib(kb: f64) -> f64 {
    kb / 1024.0
}

#[cfg(any(target_os = "macos", target_os = "windows"))]
fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_unix_and_date() {
        assert_eq!(parse_boundary("1700000000", false).unwrap(), 1700000000);
        let start = parse_boundary("2024-01-01", false).unwrap();
        let end = parse_boundary("2024-01-01", true).unwrap();
        assert_eq!(end - start, 86399);
        assert!(parse_boundary("nope", false).is_err());
    }

    #[cfg(any(target_os = "macos", target_os = "windows"))]
    #[test]
    fn escape_plist_text() {
        assert_eq!(xml_escape("a&b<c>\"d\""), "a&amp;b&lt;c&gt;&quot;d&quot;");
    }

    #[test]
    fn db_path_next_to_executable() {
        let path = db_path(None).unwrap();
        let exe = std::env::current_exe().unwrap();
        assert_eq!(path.parent().unwrap(), exe.parent().unwrap());
        assert_eq!(path.file_name().unwrap(), "memlist.db");
    }
}
