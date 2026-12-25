//! Host resource usage for the `PostgreSQL` process group.
//!
//! Aggregates CPU and memory for every OS process whose name starts with
//! `postgres` (the postmaster plus all backends, background workers, autovacuum,
//! checkpointer, WAL writer, ...) into a single low-cardinality series labeled
//! `group="postgres"`. This answers a question the host-wide panels cannot: *is
//! `PostgreSQL` itself eating the box, or is it a co-located neighbour?*
//!
//! - **CPU** is a cumulative counter, `pg_system_process_group_cpu_seconds_total`
//!   (`utime + stime`). It is built by accumulating per-PID deltas, and on Linux
//!   what the postmaster accumulated for the processes that exited, so process
//!   churn (backends coming and going) is counted and never makes the group
//!   counter go backwards; use `rate()` to get "cores consumed by `PostgreSQL`".
//! - **Memory** is `pg_system_process_group_memory_bytes`. On Linux this defaults
//!   to the group's **private resident memory**: `resident − shared` from
//!   `/proc/<pid>/statm`, one cheap read per process. Shared pages are excluded
//!   precisely because summing raw RSS charged `shared_buffers` to every backend
//!   that had touched it, so the group total reached several times the machine's
//!   physical RAM and moved with connection count instead of memory pressure
//!   (issue #36). What remains is the memory that actually grows with `work_mem`,
//!   sorts and hash joins; `shared_buffers` itself is static configuration,
//!   already exported via `pg_settings`. `--system.process-memory=pss` switches to
//!   **PSS** (`/proc/<pid>/smaps_rollup`), which divides shared pages
//!   proportionally — but it makes the kernel walk every page-table entry of
//!   every mapping and cost `O(processes × resident pages)` (see
//!   [`ProcessMemorySource`] for the production measurements behind issue #35).
//!   PSS also requires the exporter to run as the `postgres` user or root;
//!   unreadable processes fall back to the `statm` read. On FreeBSD there is no
//!   cheap PSS or per-process shared split, so this is always the summed **RSS**,
//!   which still over-counts shared memory.
//! - **Count** is `pg_system_process_group_count`, the number of matched
//!   processes.
//!
//! All sampling here is **blocking, synchronous** OS I/O and must be run on the
//! blocking pool via `blocking::offload_coalesced` — never inline on a Tokio
//! worker, which would stall every other collector sharing the runtime.
//!
//! Like the rest of `--collector.system` this only makes sense when the exporter
//! is co-located with `PostgreSQL` and never touches the database.

use crate::collectors::{Collected, Collector, blocking};
use anyhow::Result;
use futures::future::BoxFuture;
use prometheus::{CounterVec, IntGaugeVec, Opts, Registry};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tracing::{debug, instrument, warn};

#[cfg(target_os = "freebsd")]
use crate::collectors::host_system::LazySystem;

#[cfg(any(target_os = "linux", target_os = "freebsd"))]
use super::cpu::ticks_to_seconds;

/// Process-name prefix that defines the group, and the value of the `group`
/// label. `PostgreSQL` sets every backend's `comm` to `postgres`.
const GROUP: &str = "postgres";

/// Which `/proc` source the process-group memory gauge is built from (Linux only).
///
/// This exists because the two sources differ in cost by orders of magnitude, not just in
/// accuracy. See [`ProcessMemorySource::Pss`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ProcessMemorySource {
    /// **Default.** Private resident memory: `resident − shared` from `/proc/<pid>/statm`.
    ///
    /// One short, world-readable line per process that the kernel answers from already
    /// maintained counters, so cost is `O(processes)` and independent of how much memory
    /// each backend has touched. Subtracting the `shared` field keeps `shared_buffers`
    /// out of the group total: raw RSS charged it to every backend that had faulted it
    /// in, so the summed gauge reported 3.3× physical RAM on a 208-backend primary and
    /// tracked connection count instead of memory pressure (issue #36). What remains is
    /// each backend's own memory — the quantity that grows with `work_mem`, sorts, hash
    /// joins and leaks.
    ///
    /// The result is anonymous RSS: copy-on-write pages inherited from the postmaster
    /// are still charged to every backend, but that residual is bounded by the
    /// postmaster's own footprint rather than by `shared_buffers`. `shared` also covers
    /// genuinely private file-backed mappings, so a backend that maps a large file
    /// privately is under-counted by at most that mapping. Both errors are bounded and
    /// small; the pre-#36 over-count was unbounded and grew linearly with
    /// `max_connections`.
    #[default]
    Rss,
    /// Proportional set size, read from `/proc/<pid>/smaps_rollup`. **Opt-in: expensive.**
    ///
    /// PSS divides each shared page by the number of processes mapping it, so summing it
    /// across backends counts `shared_buffers` once instead of once per connection. The
    /// kernel can only produce that number by walking **every PTE of every VMA** of the
    /// process and checking each page's mapcount, which makes the cost
    /// `O(processes × resident pages)`.
    ///
    /// Measured on the production primary in issue #35 — 253 `postgres` processes,
    /// `shared_buffers = 15939MB` — reading `smaps_rollup` for the group took **13.851 s**
    /// versus **0.016 s** for `stat`, or ~866x. That consumed 92% of the default 15 s
    /// scrape budget in one sub-collector. The cost scales with how much of the buffer
    /// pool the backends have actually faulted in, so it is mild on an idle instance and
    /// worst on a busy production primary.
    ///
    /// Enable with `--system.process-memory=pss` only on instances with a small
    /// `shared_buffers` and a low connection count.
    Pss,
}

impl ProcessMemorySource {
    /// CLI/env spelling of this variant.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rss => "rss",
            Self::Pss => "pss",
        }
    }

    /// Parses the CLI/env spelling, case-insensitively.
    ///
    /// # Errors
    ///
    /// Returns a message naming the accepted values if `value` is neither.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "rss" => Ok(Self::Rss),
            "pss" => Ok(Self::Pss),
            other => Err(format!(
                "process memory source must be 'rss' or 'pss', got '{other}'"
            )),
        }
    }
}

/// Whether per-process sampling is implemented for the current platform.
#[cfg(any(target_os = "linux", target_os = "freebsd"))]
const SUPPORTED: bool = true;
#[cfg(not(any(target_os = "linux", target_os = "freebsd")))]
const SUPPORTED: bool = false;

/// Converts a `u64` byte count into the `i64` a Prometheus `IntGauge` stores,
/// saturating instead of wrapping on the (practically impossible) overflow.
#[inline]
fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// One sampled process: its PID, cumulative CPU seconds, and memory bytes.
struct ProcSample {
    pid: u32,
    /// When the process started, in the unit of the platform. Tells a process apart from an
    /// earlier one with the same PID. `None` when it could not be read.
    started: Option<u64>,
    parent: Option<u32>,
    /// `None` when the process is there but its CPU time could not be read.
    cpu_seconds: Option<f64>,
    /// CPU time of its children that exited. `None` where the platform does not tell.
    reaped_cpu_seconds: Option<f64>,
    /// `None` when the process is there but its memory could not be read.
    mem_bytes: Option<u64>,
}

/// Parses the summed `utime + stime` clock ticks from a `/proc/<pid>/stat` line.
///
/// The `comm` field (2) is wrapped in parentheses and may itself contain spaces
/// or parentheses, so fields are read after the **last** `)`: the first token
/// after it is `state` (field 3), making `utime` (field 14) index 11 and `stime`
/// (field 15) index 12.
#[cfg(target_os = "linux")]
fn parse_stat_cpu_ticks(stat: &str) -> Option<u64> {
    let rparen = stat.rfind(')')?;
    let rest = stat.get(rparen + 1..)?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let utime = fields.get(11)?.parse::<u64>().ok()?;
    let stime = fields.get(12)?.parse::<u64>().ok()?;
    Some(utime.saturating_add(stime))
}

/// Reads the numeric field `number` (counted from 1, as in proc(5)) of a `/proc/<pid>/stat`
/// line. Only for the fields after `comm`.
#[cfg(target_os = "linux")]
fn parse_stat_field(stat: &str, number: usize) -> Option<u64> {
    let rparen = stat.rfind(')')?;
    stat.get(rparen + 1..)?
        .split_whitespace()
        .nth(number.checked_sub(3)?)?
        .parse()
        .ok()
}

/// What is remembered of a process until the next sample.
#[derive(Clone, Copy, Debug)]
struct Baseline {
    started: Option<u64>,
    parent: Option<u32>,
    /// `None` when the process was seen but its CPU time never read.
    cpu_seconds: Option<f64>,
    reaped_cpu_seconds: Option<f64>,
}

/// CPU accounting of the group between two samples.
#[derive(Debug, Default)]
struct CpuState {
    /// Every live process, by PID.
    baselines: HashMap<u32, Baseline>,
    /// Processes that are gone but whose CPU time their parent does not account for yet.
    exited: Vec<Baseline>,
    /// What the counter stands for. Kept here because the series is removed while a sample is
    /// incomplete, and has to come back with its value.
    total: f64,
}

/// Clock ticks are rounded down for every process, so the CPU time of an exited process can
/// be a little more than what its parent gained.
const REAPED_TOLERANCE_SECONDS: f64 = 0.05;

impl CpuState {
    /// Adds the CPU time used since the previous sample to `total`, which never decreases.
    ///
    /// Comparing the live processes alone misses most of the work of short sessions and
    /// parallel workers: they start, or end, between two samples. Two more things are known:
    ///
    /// - A new process whose parent was there before was started since, so all its CPU time
    ///   is new. Any other new process is a server seen for the first time, with a past.
    /// - On Linux a parent accumulates the CPU time of the children that exited. What it
    ///   gained, minus what was already counted for them while they lived, is new.
    fn advance(&mut self, samples: &[ProcSample]) {
        let old = std::mem::take(&mut self.baselines);
        let current: HashMap<u32, &ProcSample> =
            samples.iter().map(|sample| (sample.pid, sample)).collect();
        // Still the same process. When it cannot be read there is no start time to compare.
        let survived = |pid: u32| {
            old.get(&pid).is_some_and(|baseline| {
                current.get(&pid).is_some_and(|sample| {
                    sample.cpu_seconds.is_none() || sample.started == baseline.started
                })
            })
        };

        // What every parent gained from children that exited.
        let mut reaped: HashMap<u32, f64> = HashMap::new();
        for sample in samples {
            let known = old.get(&sample.pid).copied();
            let Some(cpu_seconds) = sample.cpu_seconds else {
                // Unknown, not 0: that would be a reset, and the next reading would add
                // everything the process ever used.
                let unread = Baseline {
                    started: sample.started,
                    parent: sample.parent,
                    cpu_seconds: None,
                    reaped_cpu_seconds: None,
                };
                self.baselines.insert(sample.pid, known.unwrap_or(unread));
                continue;
            };

            // The baseline of an earlier process with the same PID does not count.
            let same = known.filter(|baseline| baseline.started == sample.started);
            let never_read = known.is_some_and(|baseline| baseline.cpu_seconds.is_none());
            let since = if let Some(baseline) = same {
                baseline.cpu_seconds.zip(baseline.reaped_cpu_seconds.or(Some(0.0)))
            } else if !never_read && sample.parent.is_some_and(survived) {
                Some((0.0, 0.0))
            } else {
                None
            };
            if let Some((cpu_before, reaped_before)) = since {
                self.total += (cpu_seconds - cpu_before).max(0.0);
                if let Some(now) = sample.reaped_cpu_seconds {
                    reaped.insert(sample.pid, (now - reaped_before).max(0.0));
                }
            }
            self.baselines.insert(
                sample.pid,
                Baseline {
                    started: sample.started,
                    parent: sample.parent,
                    cpu_seconds: Some(cpu_seconds),
                    reaped_cpu_seconds: sample.reaped_cpu_seconds,
                },
            );
        }

        let gone = old
            .iter()
            .filter(|(pid, _)| !survived(**pid))
            .map(|(_, baseline)| *baseline);
        let exited: Vec<Baseline> = self.exited.drain(..).chain(gone).collect();
        for process in exited {
            // Without these the parent does not say what its children used, or is gone too.
            let (Some(cpu), Some(own_reaped)) = (process.cpu_seconds, process.reaped_cpu_seconds)
            else {
                continue;
            };
            let Some(parent) = process.parent.filter(|parent| survived(*parent)) else {
                continue;
            };
            let counted = cpu + own_reaped;
            match reaped.get_mut(&parent) {
                Some(gained) if *gained + REAPED_TOLERANCE_SECONDS >= counted => {
                    *gained = (*gained - counted).max(0.0);
                }
                // Not reaped yet, or the parent could not be read: settle it later.
                _ => self.exited.push(process),
            }
        }
        self.total += reaped.values().sum::<f64>();
    }
}

/// Extracts the `Pss:` value (in kB) from a `/proc/<pid>/smaps_rollup` dump.
#[cfg(target_os = "linux")]
fn parse_pss_kb(smaps_rollup: &str) -> Option<u64> {
    smaps_rollup
        .lines()
        .find_map(|line| line.strip_prefix("Pss:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
}

/// Extracts private resident pages from a `/proc/<pid>/statm` line: field 2
/// (`resident`) minus field 3 (`shared`), saturating at zero.
///
/// Raw resident pages charge every shared page to every process that maps it, so
/// summing them across backends counted `shared_buffers` once per connection and
/// the group gauge exceeded physical RAM several times over (issue #36).
#[cfg(target_os = "linux")]
fn parse_statm_private_pages(statm: &str) -> Option<u64> {
    let mut fields = statm.split_whitespace().skip(1);
    let resident: u64 = fields.next()?.parse().ok()?;
    let shared: u64 = fields.next()?.parse().ok()?;
    Some(resident.saturating_sub(shared))
}

/// Returns the clock-tick frequency (`_SC_CLK_TCK`) used to scale `/proc` CPU
/// counters, defaulting to the near-universal 100 Hz.
#[cfg(target_os = "linux")]
fn clk_tck() -> f64 {
    // SAFETY: `sysconf` is a pure, thread-safe query with no side effects.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    u32::try_from(ticks).map_or(100.0, f64::from)
}

/// Returns the system page size in bytes, defaulting to 4096.
#[cfg(target_os = "linux")]
fn page_size() -> u64 {
    // SAFETY: `sysconf` is a pure, thread-safe query with no side effects.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(size).unwrap_or(4096)
}

/// Reads PSS (bytes) for one PID, or `None` when `smaps_rollup` is unavailable
/// (older kernels) or unreadable (insufficient privileges for that process).
///
/// **This forces a full page-table walk in the kernel.** Only reachable via
/// `--system.process-memory=pss`; see [`ProcessMemorySource::Pss`].
#[cfg(target_os = "linux")]
fn read_pss_bytes(pid: u32) -> Option<u64> {
    let content = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok()?;
    parse_pss_kb(&content).map(|kb| kb.saturating_mul(1024))
}

/// Reads private resident memory (bytes) for one PID from the world-readable
/// `statm`. This is the default source, and the fallback when PSS is requested
/// but not readable.
#[cfg(target_os = "linux")]
fn read_private_bytes(pid: u32, page_size: u64) -> Option<u64> {
    let content = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    parse_statm_private_pages(&content).map(|pages| pages.saturating_mul(page_size))
}

/// Chooses between the two readers for `source`, and applies the PSS fallback.
///
/// Both readers are taken lazily and that is the whole point: in [`ProcessMemorySource::Rss`]
/// mode `pss` must never be called, because calling it is the `O(processes × resident pages)`
/// page-table walk of issue #35. Taking them as arguments also makes the dispatch testable
/// without reading a live process, whose footprint moves between reads.
#[cfg(target_os = "linux")]
fn select_memory_source<P, R>(source: ProcessMemorySource, pss: P, statm: R) -> Option<u64>
where
    P: FnOnce() -> Option<u64>,
    R: FnOnce() -> Option<u64>,
{
    match source {
        ProcessMemorySource::Rss => statm(),
        // PSS is unreadable without privileges on that process; fall back rather than
        // reporting nothing.
        ProcessMemorySource::Pss => pss().or_else(statm),
    }
}

/// Reads the memory figure for one PID from the configured source.
#[cfg(target_os = "linux")]
fn read_memory_bytes(pid: u32, page_size: u64, source: ProcessMemorySource) -> Option<u64> {
    select_memory_source(
        source,
        || read_pss_bytes(pid),
        || read_private_bytes(pid, page_size),
    )
}

/// Samples every `postgres*` process on Linux by reading `/proc` directly.
///
/// Blocking, synchronous I/O: callers must run this on the blocking pool via
/// `blocking::offload`, never inline on a runtime worker (issue #35).
///
/// A process that exits during the walk is left out. Fails when `/proc` cannot be listed, or
/// when no process matches and some could not be read: an empty list would read as "no
/// process is running".
#[cfg(target_os = "linux")]
fn sample_processes(prefix: &str, source: ProcessMemorySource) -> std::io::Result<Vec<ProcSample>> {
    let hz = clk_tck();
    let bytes_per_page = page_size();
    let mut out: Vec<ProcSample> = Vec::new();
    let mut unreadable = None;

    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(pid) = file_name.to_str().and_then(|name| name.parse::<u32>().ok()) else {
            continue;
        };

        let comm = match std::fs::read_to_string(format!("/proc/{pid}/comm")) {
            Ok(comm) => comm,
            Err(error) => {
                // Gone since the listing, or hidden from this user (`hidepid`).
                if error.kind() != std::io::ErrorKind::NotFound
                    && error.raw_os_error() != Some(libc::ESRCH)
                {
                    unreadable = Some(error);
                }
                continue;
            }
        };
        if !comm.trim_end().to_ascii_lowercase().starts_with(prefix) {
            continue;
        }

        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok();
        let field = |number| stat.as_deref().and_then(|stat| parse_stat_field(stat, number));
        let started = field(22);
        let parent = field(4).and_then(|pid| u32::try_from(pid).ok());
        let reaped_cpu_seconds = field(16)
            .zip(field(17))
            .map(|(user, system)| ticks_to_seconds(user.saturating_add(system), hz));
        let cpu_seconds = stat
            .as_deref()
            .and_then(parse_stat_cpu_ticks)
            .map(|ticks| ticks_to_seconds(ticks, hz));

        let mem_bytes = read_memory_bytes(pid, bytes_per_page, source);

        if (cpu_seconds.is_none() || mem_bytes.is_none())
            && !std::path::Path::new(&format!("/proc/{pid}")).exists()
        {
            continue;
        }

        out.push(ProcSample {
            pid,
            started,
            parent,
            cpu_seconds,
            reaped_cpu_seconds,
            mem_bytes,
        });
    }

    if out.is_empty()
        && let Some(error) = unreadable
    {
        return Err(error);
    }

    // A process that was read before its parent and exited in between would count twice: by
    // itself, and in what the parent accumulated.
    let position: HashMap<u32, usize> = out
        .iter()
        .enumerate()
        .map(|(index, sample)| (sample.pid, index))
        .collect();
    let mut index = 0;
    out.retain(|sample| {
        let read_before_parent = sample
            .parent
            .and_then(|parent| position.get(&parent))
            .is_some_and(|parent| *parent > index);
        index += 1;
        !read_before_parent
            || std::fs::read_to_string(format!("/proc/{}/stat", sample.pid)).is_ok()
    });

    Ok(out)
}

/// Samples every `postgres*` process on FreeBSD via `sysinfo`. There is no cheap
/// PSS, so memory is RSS (`Process::memory`), which over-counts shared memory.
#[cfg(target_os = "freebsd")]
fn sample_processes(
    system: &Mutex<LazySystem>,
    prefix: &str,
) -> std::io::Result<Vec<ProcSample>> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate};

    let mut guard = match system.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            warn!("system process mutex was poisoned, recovering");
            poisoned.into_inner()
        }
    };
    // Without a handle no process can be sampled, which is not the same as an empty group.
    let Some(system) = guard.get("system.process") else {
        return Err(std::io::Error::other("no handle to list the processes"));
    };

    let refreshed = system.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing().with_memory().with_cpu(),
    );
    // There is always a process, this one. `sysinfo` reports a failure as none at all.
    if refreshed == 0 {
        return Err(std::io::Error::other("the processes could not be listed"));
    }

    let mut out = Vec::new();
    for (pid, process) in system.processes() {
        let name = process.name().to_string_lossy().to_ascii_lowercase();
        if !name.starts_with(prefix) {
            continue;
        }
        out.push(ProcSample {
            pid: pid.as_u32(),
            started: Some(process.start_time()),
            parent: process.parent().map(sysinfo::Pid::as_u32),
            reaped_cpu_seconds: None,
            // accumulated_cpu_time() is in CPU-milliseconds.
            cpu_seconds: Some(ticks_to_seconds(process.accumulated_cpu_time(), 1000.0)),
            mem_bytes: Some(process.memory()),
        });
    }

    Ok(out)
}

/// Aggregate host CPU and memory for the `postgres` process group.
///
/// **Metrics (labeled `group="postgres"`):**
/// - `pg_system_process_group_cpu_seconds_total` (counter, seconds)
/// - `pg_system_process_group_memory_bytes` (gauge; private resident memory from
///   `statm` by default on Linux, PSS via `--system.process-memory=pss`)
/// - `pg_system_process_group_count` (gauge)
#[derive(Clone)]
pub struct ProcessGroupCollector {
    cpu_seconds: CounterVec,
    memory_bytes: IntGaugeVec,
    proc_count: IntGaugeVec,
    /// Where the memory gauge is read from; private resident memory from `statm`
    /// by default (issues #35, #36).
    ///
    /// Only Linux offers a choice: FreeBSD sampling goes through `sysinfo`, which exposes
    /// RSS alone, and every other platform collects nothing at all, so the field is inert
    /// there rather than genuinely dead.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    memory_source: ProcessMemorySource,
    /// CPU accounting of the previous sample, used to accumulate a
    /// monotonic group counter across process churn.
    ///
    /// Held across the whole sample-and-publish sequence. The outer `sample_slot` prevents
    /// normal scrape-driven overlap; `try_lock` makes direct or future internal callers
    /// skip safely rather than interleave baselines. See
    /// [`ProcessGroupCollector::collect_stats_with`].
    prev_cpu: Arc<Mutex<CpuState>>,
    /// Caps blocking process walks at one submitted task across overlapping scrapes.
    sample_slot: Arc<tokio::sync::Mutex<()>>,
    /// Persistent `sysinfo` state for FreeBSD sampling (unused on Linux, which
    /// reads `/proc` directly).
    #[cfg(target_os = "freebsd")]
    system: Arc<Mutex<LazySystem>>,
    /// Ensures the "unsupported platform" warning is logged at most once.
    unsupported_warned: Arc<AtomicBool>,
}

impl Default for ProcessGroupCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl ProcessGroupCollector {
    /// Creates a new `ProcessGroupCollector`.
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails, which only happens with an invalid
    /// metric name or label set and therefore never at runtime.
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn new() -> Self {
        Self::with_memory_source(ProcessMemorySource::default())
    }

    /// Creates a `ProcessGroupCollector` reading memory from `memory_source`.
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails, which only happens with an invalid
    /// metric name or label set and therefore never at runtime.
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn with_memory_source(memory_source: ProcessMemorySource) -> Self {
        let cpu_seconds = CounterVec::new(
            Opts::new(
                "pg_system_process_group_cpu_seconds_total",
                "Cumulative CPU time in seconds (user + system) consumed by host processes in the \
                 group, since the exporter started tracking; use rate() for cores consumed",
            ),
            &["group"],
        )
        .expect("pg_system_process_group_cpu_seconds_total");

        let memory_bytes = IntGaugeVec::new(
            Opts::new(
                "pg_system_process_group_memory_bytes",
                "Private resident memory of the host process group in bytes (Linux: resident \
                 minus shared pages from /proc/<pid>/statm by default, so shared_buffers is \
                 not multiplied by backend count; set --system.process-memory=pss for the \
                 shared-aware but far more expensive PSS. FreeBSD: summed RSS)",
            ),
            &["group"],
        )
        .expect("pg_system_process_group_memory_bytes");

        let proc_count = IntGaugeVec::new(
            Opts::new(
                "pg_system_process_group_count",
                "Number of host processes matched in the group",
            ),
            &["group"],
        )
        .expect("pg_system_process_group_count");

        Self {
            cpu_seconds,
            memory_bytes,
            proc_count,
            memory_source,
            prev_cpu: Arc::new(Mutex::new(CpuState::default())),
            sample_slot: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(target_os = "freebsd")]
            system: Arc::new(Mutex::new(LazySystem::new())),
            unsupported_warned: Arc::new(AtomicBool::new(false)),
        }
    }

    fn collect_stats(&self) {
        #[cfg(target_os = "linux")]
        self.collect_stats_with(|| sample_processes(GROUP, self.memory_source));
        #[cfg(target_os = "freebsd")]
        self.collect_stats_with(|| sample_processes(&self.system, GROUP));
        #[cfg(not(any(target_os = "linux", target_os = "freebsd")))]
        self.collect_stats_with(|| Ok(Vec::new()));
    }

    /// Samples via `sample` and publishes the per-PID CPU deltas and gauges, or skips
    /// the whole pass when a previous sample is still running.
    ///
    /// The lock spans the sample, not just the bookkeeping. The outer `sample_slot` prevents
    /// normal scrape-driven overlap, but direct/internal callers and future refactors must not
    /// be able to interleave sampling and baseline publication.
    ///
    /// Sampling outside the lock let those passes interleave. The newer sample could
    /// publish its per-PID baseline first; the older one then found every total lower
    /// than the baseline, counted no delta, and overwrote the baseline with its own
    /// older values — so the next pass re-counted the interval between them and
    /// `pg_system_process_group_cpu_seconds_total` climbed above the CPU actually
    /// consumed.
    ///
    /// `collect_once` acquires `sample_slot` before submitting blocking work, which is the
    /// hard queue bound. This *try* lock is a second line of defence for direct/internal
    /// callers: a collection that finds a sample already in flight skips instead of queueing
    /// behind it. The in-flight pass eventually publishes a newer sample than the skipped
    /// pass could have produced.
    ///
    /// What could not be read is not published: no count and no memory when the processes
    /// could not be listed, and no memory or CPU time when one of them is missing in the total
    /// or when there is none.
    fn collect_stats_with(&self, sample: impl FnOnce() -> std::io::Result<Vec<ProcSample>>) {
        if !SUPPORTED {
            if !self.unsupported_warned.swap(true, Ordering::Relaxed) {
                warn!(
                    "collector.system process-group metrics are not supported on this platform \
                     (Linux/FreeBSD only)"
                );
            }
            return;
        }

        let mut prev = match self.prev_cpu.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => {
                debug!("a previous process-group sample is still running; skipping this one");
                return;
            }
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                warn!("process-group cpu mutex was poisoned, recovering");
                poisoned.into_inner()
            }
        };

        let samples = match sample() {
            Ok(samples) => samples,
            Err(error) => {
                warn!(%error, "could not list the processes; no process-group count or memory");
                self.cpu_seconds.reset();
                self.memory_bytes.reset();
                self.proc_count.reset();
                return;
            }
        };

        prev.advance(&samples);
        // Without a process there is nothing to measure. The exporter may run on another host
        // or in another PID namespace, where 0 would read as an idle server.
        let cpu_complete =
            !samples.is_empty() && samples.iter().all(|sample| sample.cpu_seconds.is_some());
        let mem_total = if samples.is_empty() {
            None
        } else {
            samples.iter().try_fold(0_u64, |total, sample| {
                sample.mem_bytes.map(|bytes| total.saturating_add(bytes))
            })
        };
        let count = i64::try_from(samples.len()).unwrap_or(i64::MAX);

        // A counter that stands still reads as "no CPU used", so an incomplete one is removed.
        // It comes back with its total, and the rate over the gap is right again.
        if cpu_complete {
            let counter = self.cpu_seconds.with_label_values(&[GROUP]);
            let missing = prev.total - counter.get();
            if missing > 0.0 {
                counter.inc_by(missing);
            }
        } else {
            self.cpu_seconds.reset();
        }
        if let Some(mem_total) = mem_total {
            self.memory_bytes.with_label_values(&[GROUP]).set(to_i64(mem_total));
        } else {
            self.memory_bytes.reset();
        }
        self.proc_count.with_label_values(&[GROUP]).set(count);
        drop(prev);

        debug!(count, mem_bytes = ?mem_total, "updated postgres process-group metrics");
    }
}

impl Collector for ProcessGroupCollector {
    fn name(&self) -> &'static str {
        "system.process"
    }

    #[instrument(skip(self, registry), level = "info", err, fields(collector = "system.process"))]
    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.cpu_seconds.clone()))?;
        registry.register(Box::new(self.memory_bytes.clone()))?;
        registry.register(Box::new(self.proc_count.clone()))?;
        Ok(())
    }

    #[instrument(skip(self, _pool), level = "debug")]
    fn collect_once<'a>(&'a self, _pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            // Blocking /proc reads: never run these on a runtime worker (issue #35).
            let collector = self.clone();
            let _ = blocking::offload_coalesced(
                "system.process",
                &self.sample_slot,
                move || collector.collect_stats(),
            )
            .await?;
            Ok(Collected::Fresh)
        })
    }

    /// Removes every labeled series this collector owns.
    fn reset_metrics(&self) {
        self.cpu_seconds.reset();
        self.memory_bytes.reset();
        self.proc_count.reset();
    }

    fn enabled_by_default(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collector_name_is_system_process() {
        assert_eq!(ProcessGroupCollector::new().name(), "system.process");
    }

    #[test]
    fn collector_is_disabled_by_default() {
        assert!(!ProcessGroupCollector::new().enabled_by_default());
    }

    #[test]
    fn register_metrics_succeeds() {
        let registry = Registry::new();
        assert!(ProcessGroupCollector::new().register_metrics(&registry).is_ok());
    }

    #[test]
    fn collect_stats_runs_without_panic() {
        let collector = ProcessGroupCollector::new();
        // Two passes: the first establishes per-PID baselines, the second may
        // accumulate a CPU delta. Neither may panic regardless of what is running.
        collector.collect_stats();
        collector.collect_stats();

        #[cfg(any(target_os = "linux", target_os = "freebsd"))]
        {
            let count = collector.proc_count.with_label_values(&[GROUP]).get();
            assert!(count >= 0, "process count must be non-negative");
            let mem = collector.memory_bytes.with_label_values(&[GROUP]).get();
            assert!(mem >= 0, "memory bytes must be non-negative");
        }
    }

    #[test]
    fn cpu_counter_is_monotonic_across_collections() {
        let collector = ProcessGroupCollector::new();
        let mut last = 0.0;
        for _ in 0..3 {
            collector.collect_stats();
            let value = collector.cpu_seconds.with_label_values(&[GROUP]).get();
            assert!(value >= last, "cpu seconds counter must never decrease");
            last = value;
        }
    }

    /// Two collections can overlap in production: the scrape gate reopens as soon as a
    /// scrape times out (issue #34), and a `spawn_blocking` sample that has already started
    /// cannot be aborted, so an abandoned scrape's `/proc` walk keeps running alongside the
    /// next scrape's. `collect_stats` therefore holds the CPU-baseline lock across the
    /// sample.
    ///
    /// Two things must hold under that wider lock scope. It must not deadlock — on FreeBSD
    /// the sample takes a second mutex while this one is held — and the accumulated counter
    /// must stay within the physical ceiling of `elapsed x cores`, which is exactly the
    /// bound an out-of-order baseline overwrite breaks by re-counting an interval.
    #[test]
    fn concurrent_collections_do_not_deadlock_or_over_count() {
        let collector = Arc::new(ProcessGroupCollector::new());

        // Start the clock *before* the baseline pass: every delta counted below is bounded
        // by the interval between two samples, and the first of those samples happens
        // inside this call. Timing it from after the call would leave the walk's own
        // duration out of the budget and make the ceiling too tight.
        let start = std::time::Instant::now();

        // First pass only establishes per-PID baselines; deltas accrue from here on.
        collector.collect_stats();
        let baseline = collector.cpu_seconds.with_label_values(&[GROUP]).get();

        let handles: Vec<_> = (0..4)
            .map(|_| {
                let collector = Arc::clone(&collector);
                std::thread::spawn(move || {
                    for _ in 0..5 {
                        collector.collect_stats();
                    }
                })
            })
            .collect();
        for handle in handles {
            assert!(handle.join().is_ok(), "a concurrent collection panicked");
        }

        let elapsed = start.elapsed().as_secs_f64();
        let cores = std::thread::available_parallelism()
            .ok()
            .and_then(|count| u32::try_from(count.get()).ok())
            .map_or(1.0, f64::from);
        let growth = collector.cpu_seconds.with_label_values(&[GROUP]).get() - baseline;

        assert!(growth >= 0.0, "the group cpu counter went backwards: {growth}");
        assert!(
            growth <= elapsed * cores,
            "the group cpu counter grew by {growth}s over {elapsed}s on {cores} cores, which \
             is more CPU than the machine has: overlapping collections published their \
             per-PID baselines out of order and an interval was counted twice (issue #34)"
        );
    }

    /// Two collections can overlap in production: the scrape gate reopens as soon as a
    /// scrape times out (issue #34) and a `spawn_blocking` sample that has already started
    /// cannot be aborted, so an abandoned scrape's walk keeps running alongside the next
    /// one. The second collection must skip — never interleave its sample with the first.
    ///
    /// Scripted with an injected sampler so the interleaving is deterministic: the slow
    /// sample is held open *inside* the lock while a concurrent collection runs. On the
    /// pre-fix shape (sample outside the lock) the concurrent pass samples immediately
    /// and the call-count assertion fails; with a blocking lock it queues until the
    /// release and the elapsed/call-count assertions fail. Only the try-lock skip passes.
    #[cfg(target_os = "linux")]
    #[test]
    #[allow(clippy::expect_used)]
    fn a_concurrent_collection_skips_instead_of_interleaving_samples() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::{Barrier, mpsc};

        // Sampler script: the baseline returns cpu=10; the slow pass synchronises with
        // the test, blocks until released, then returns cpu=12; later calls return 18.
        let calls = Arc::new(AtomicUsize::new(0));
        let sample_started = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let script = {
            let calls = Arc::clone(&calls);
            let sample_started = Arc::clone(&sample_started);
            let release = Arc::clone(&release);
            Arc::new(move || {
                let cpu = match calls.fetch_add(1, Ordering::SeqCst) {
                    0 => 10.0,
                    1 => {
                        sample_started.wait();
                        release.wait();
                        12.0
                    }
                    _ => 18.0,
                };
                Ok(vec![ProcSample {
                    pid: 1,
                    started: Some(1),
                    parent: None,
                    cpu_seconds: Some(cpu),
                    reaped_cpu_seconds: Some(0.0),
                    mem_bytes: Some(0),
                }])
            })
        };

        let collector = ProcessGroupCollector::new();
        // Baseline: prev = {1: 10}, no delta counted.
        collector.collect_stats_with(|| (*script)());

        let slow_collector = collector.clone();
        let slow_script = Arc::clone(&script);
        let slow = std::thread::spawn(move || {
            slow_collector.collect_stats_with(|| (*slow_script)());
        });
        // Wait until the slow pass is inside its sample, holding the baseline lock.
        sample_started.wait();

        // While the slow sample holds the lock, a concurrent collection must skip: it
        // must neither sample nor queue behind the walk. Run it on its own thread so a
        // regression to a blocking lock fails the deadline instead of hanging the test.
        let (done_tx, done_rx) = mpsc::channel::<usize>();
        let concurrent_collector = collector.clone();
        let concurrent_script = Arc::clone(&script);
        let concurrent = std::thread::spawn(move || {
            concurrent_collector.collect_stats_with(|| (*concurrent_script)());
            let _ = done_tx.send(calls.load(Ordering::SeqCst));
        });
        let concurrent_calls = done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("a concurrent collection queued behind an in-flight sample: aborted \
                     scrapes would pile samples onto the blocking pool");
        assert_eq!(
            concurrent_calls, 2,
            "a concurrent collection sampled instead of skipping"
        );
        concurrent.join().expect("the concurrent collection panicked");

        // Let the slow pass finish: it publishes prev = {1: 12}, counting +2.
        release.wait();
        slow.join().expect("the slow collection panicked");

        // Next pass: prev = {1: 12}, counts 18-12 = 6. Total = 2 + 6 = 8 = 18 - 10:
        // exactly the CPU consumed since the baseline, no interval counted twice.
        collector.collect_stats_with(|| (*script)());
        let total = collector.cpu_seconds.with_label_values(&[GROUP]).get();
        assert!(
            (total - 8.0).abs() < f64::EPSILON,
            "overlapping collections mis-counted the CPU interval: got {total}, want 8.0"
        );
    }

    /// A read that fails must not count as 0: not in the memory total, not as a CPU baseline,
    /// and not as "no process is running" or "no CPU used".
    #[cfg(target_os = "linux")]
    #[test]
    fn unreadable_processes_are_unknown_and_not_zero() {
        // How many series of CPU, memory and count there are.
        fn series(collector: &ProcessGroupCollector) -> [usize; 3] {
            use prometheus::core::Collector as _;
            let count = |families: Vec<prometheus::proto::MetricFamily>| {
                families.iter().map(|family| family.get_metric().len()).sum()
            };
            [
                count(collector.cpu_seconds.collect()),
                count(collector.memory_bytes.collect()),
                count(collector.proc_count.collect()),
            ]
        }
        let process = |started, cpu_seconds, mem_bytes| {
            Ok(vec![
                ProcSample {
                    pid: 1,
                    started,
                    parent: None,
                    cpu_seconds,
                    reaped_cpu_seconds: cpu_seconds.map(|_| 0.0),
                    mem_bytes,
                },
                ProcSample {
                    pid: 2,
                    started: Some(1),
                    parent: None,
                    cpu_seconds: Some(1.0),
                    reaped_cpu_seconds: Some(0.0),
                    mem_bytes: Some(10),
                },
            ])
        };
        let collector = ProcessGroupCollector::new();
        let cpu_is = |expected: f64| {
            let cpu = collector.cpu_seconds.with_label_values(&[GROUP]).get();
            assert!((cpu - expected).abs() < 1e-9, "expected {expected} s, counted {cpu}");
        };

        collector.collect_stats_with(|| process(Some(1), Some(100.0), Some(5)));
        assert_eq!(collector.memory_bytes.with_label_values(&[GROUP]).get(), 15);
        cpu_is(0.0);

        collector.collect_stats_with(|| process(None, None, None));
        assert_eq!(series(&collector), [0, 0, 1], "the totals are incomplete");
        assert_eq!(collector.proc_count.with_label_values(&[GROUP]).get(), 2);

        collector.collect_stats_with(|| process(Some(1), Some(103.0), Some(5)));
        cpu_is(3.0);

        collector.collect_stats_with(|| Err(std::io::Error::other("no /proc")));
        assert_eq!(series(&collector), [0, 0, 0]);

        collector.collect_stats_with(|| process(Some(1), Some(104.0), Some(5)));
        cpu_is(4.0);

        // Another process got the PID. What it used before it was first seen is not known to
        // belong to this interval, and has nothing to do with the old process.
        collector.collect_stats_with(|| process(Some(7), Some(500.0), Some(5)));
        cpu_is(4.0);
        collector.collect_stats_with(|| process(Some(7), Some(501.0), Some(5)));
        cpu_is(5.0);
    }

    /// No process says "nothing to measure", not "an idle server".
    #[cfg(target_os = "linux")]
    #[test]
    fn an_empty_group_has_a_count_but_no_cpu_and_memory() {
        use prometheus::core::Collector as _;
        let collector = ProcessGroupCollector::new();
        collector.collect_stats_with(|| Ok(Vec::new()));
        let series = |families: Vec<prometheus::proto::MetricFamily>| {
            families.iter().map(|family| family.get_metric().len()).sum::<usize>()
        };
        assert_eq!(series(collector.cpu_seconds.collect()), 0);
        assert_eq!(series(collector.memory_bytes.collect()), 0);
        assert_eq!(series(collector.proc_count.collect()), 1);
    }

    /// Sessions and parallel workers that start or end between two samples.
    #[test]
    fn short_lived_processes_are_counted_once() {
        // PID, parent, own CPU time, CPU time of exited children. The start time is the PID.
        let sample = |processes: &[(u32, u32, f64, Option<f64>)]| -> Vec<ProcSample> {
            processes
                .iter()
                .map(|(pid, parent, cpu, reaped)| ProcSample {
                    pid: *pid,
                    started: Some(u64::from(*pid)),
                    parent: Some(*parent),
                    cpu_seconds: Some(*cpu),
                    reaped_cpu_seconds: *reaped,
                    mem_bytes: Some(0),
                })
                .collect()
        };
        let mut state = CpuState::default();
        let mut step = |processes: &[(u32, u32, f64, Option<f64>)], expected: f64, what: &str| {
            state.advance(&sample(processes));
            assert!(
                (state.total - expected).abs() < 1e-9,
                "{what}: expected {expected}, counted {}",
                state.total
            );
        };

        let zero = Some(0.0);
        step(&[(10, 1, 5.0, Some(1000.0)), (11, 10, 100.0, zero)], 0.0, "a server with a past");
        step(
            &[(10, 1, 6.0, Some(1000.0)), (11, 10, 102.0, zero), (12, 10, 4.0, zero)],
            7.0,
            "a new session counts from its start",
        );
        step(
            &[(10, 1, 6.0, Some(1003.0)), (11, 10, 102.0, zero), (12, 10, 4.0, zero)],
            10.0,
            "a session that was never seen",
        );
        step(
            &[(10, 1, 6.0, Some(1108.0)), (12, 10, 4.0, zero)],
            13.0,
            "session 11 used 3 more seconds before it ended",
        );
        step(&[(10, 1, 6.0, Some(1108.0))], 13.0, "session 12 is gone but not reaped yet");
        step(&[(10, 1, 6.0, Some(1113.0))], 14.0, "session 12 used 1 more second");
        step(&[(20, 1, 9.0, Some(50.0))], 14.0, "another server, with a past");

        // Without the CPU time of exited children (FreeBSD) nothing is left waiting.
        let mut state = CpuState::default();
        state.advance(&sample(&[(10, 1, 5.0, None), (11, 10, 1.0, None)]));
        state.advance(&sample(&[(10, 1, 5.0, None), (12, 10, 2.0, None)]));
        assert!((state.total - 2.0).abs() < 1e-9);
        assert!(state.exited.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_stat_field_counts_from_one_like_proc() {
        let stat = "1234 (pg pool) S 77 1 1 0 -1 0 0 0 0 0 100 50 30 20 20 0 1 0 98765 0";
        assert_eq!(parse_stat_field(stat, 4), Some(77));
        assert_eq!(parse_stat_field(stat, 16), Some(30));
        assert_eq!(parse_stat_field(stat, 17), Some(20));
        assert_eq!(parse_stat_field(stat, 22), Some(98765));
        assert_eq!(parse_stat_field(stat, 2), None);
        assert_eq!(parse_stat_field("1234 (postgres) S 1 1", 22), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_stat_cpu_ticks_handles_paren_in_comm() {
        // comm "(pg pool)" contains a space and parens; utime=100 stime=50 -> 150.
        let stat = "1234 (pg pool) S 1 1 1 0 -1 0 0 0 0 0 100 50 0 0 20 0 1 0 0";
        assert_eq!(parse_stat_cpu_ticks(stat), Some(150));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_stat_cpu_ticks_rejects_truncated_line() {
        assert_eq!(parse_stat_cpu_ticks("1234 (postgres) S 1 1"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_pss_kb_reads_pss_line() {
        let rollup = "Rss:               2048 kB\nPss:               1024 kB\nShared_Clean: 512 kB\n";
        assert_eq!(parse_pss_kb(rollup), Some(1024));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_pss_kb_returns_none_without_pss() {
        assert_eq!(parse_pss_kb("Rss: 2048 kB\n"), None);
    }

    /// Issue #36: the default read must subtract `statm`'s shared field, or the
    /// summed gauge charges `shared_buffers` once per backend and exceeds
    /// physical RAM several times over.
    #[cfg(target_os = "linux")]
    #[test]
    fn parse_statm_private_pages_subtracts_shared_from_resident() {
        // size resident shared text lib data dt
        assert_eq!(parse_statm_private_pages("1000 256 128 4 0 512 0"), Some(128));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_statm_private_pages_saturates_when_shared_exceeds_resident() {
        // `shared` is a subset of `resident` in normal kernel accounting, but the
        // difference must saturate rather than wrap if that ever fails to hold.
        assert_eq!(parse_statm_private_pages("1000 100 128 4 0 512 0"), Some(0));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_statm_private_pages_rejects_truncated_line() {
        assert_eq!(parse_statm_private_pages("1000 256"), None);
    }

    /// Issue #35: PSS must be opt-in. `smaps_rollup` forces a full page-table walk per
    /// process, which cost 13.9s of a 15s scrape budget on a production primary.
    #[test]
    fn default_memory_source_is_rss() {
        assert_eq!(ProcessMemorySource::default(), ProcessMemorySource::Rss);
        assert_eq!(
            ProcessGroupCollector::new().memory_source,
            ProcessMemorySource::Rss,
            "the process-group collector must default to the cheap statm read"
        );
    }

    #[test]
    fn memory_source_round_trips_through_its_cli_spelling() {
        for source in [ProcessMemorySource::Rss, ProcessMemorySource::Pss] {
            assert_eq!(ProcessMemorySource::parse(source.as_str()), Ok(source));
        }
        assert_eq!(ProcessMemorySource::parse("  PSS "), Ok(ProcessMemorySource::Pss));
        assert!(ProcessMemorySource::parse("smaps").is_err());
    }

    #[test]
    fn explicit_memory_source_is_honoured() {
        assert_eq!(
            ProcessGroupCollector::with_memory_source(ProcessMemorySource::Pss).memory_source,
            ProcessMemorySource::Pss
        );
    }

    /// Issue #35's core invariant: the default source must never touch `smaps_rollup`, and
    /// the opt-in must genuinely reach it.
    ///
    /// Driven through injected readers rather than this process's own `/proc` entries. The
    /// earlier version of these tests compared two live reads — `statm` against
    /// `smaps_rollup`, or `smaps_rollup` against itself — within a fixed 64-page tolerance,
    /// but a test binary's footprint moves by more than that between the two reads, so it
    /// failed 17 times in 25 runs. Injecting the readers removes the moving target: what is
    /// actually under test is which reader gets called, and that is exact.
    #[cfg(target_os = "linux")]
    #[test]
    fn rss_mode_never_pays_for_the_smaps_rollup_walk() {
        let pss_calls = std::cell::Cell::new(0_u32);

        let bytes = select_memory_source(
            ProcessMemorySource::Rss,
            || {
                pss_calls.set(pss_calls.get() + 1);
                Some(999)
            },
            || Some(4096),
        );

        assert_eq!(bytes, Some(4096), "rss mode must report the statm reader's value");
        assert_eq!(
            pss_calls.get(),
            0,
            "rss mode called the PSS reader: the O(processes x resident pages) page-table \
             walk is back on the default path (issue #35)"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pss_mode_reads_pss_and_falls_back_to_statm_when_it_is_unreadable() {
        assert_eq!(
            select_memory_source(ProcessMemorySource::Pss, || Some(999), || Some(4096)),
            Some(999),
            "pss mode must report the smaps_rollup reader's value, or \
             --system.process-memory=pss silently does nothing"
        );

        // PSS needs privileges on the target process; an unreadable one falls back to the
        // statm read rather than dropping the process from the total.
        assert_eq!(
            select_memory_source(ProcessMemorySource::Pss, || None, || Some(4096)),
            Some(4096),
            "pss mode must fall back to statm when smaps_rollup is unreadable"
        );

        // Neither readable: unknown, not 0.
        for source in [ProcessMemorySource::Rss, ProcessMemorySource::Pss] {
            assert_eq!(select_memory_source(source, || None, || None), None);
        }
    }

    /// Smoke test over the real readers, asserting only what cannot drift: both sources
    /// answer for a process that certainly exists. No cross-source comparison — the two
    /// count shared pages differently by design, and a live footprint moves between reads,
    /// so there is nothing here to flake.
    #[cfg(target_os = "linux")]
    #[test]
    fn both_sources_answer_for_a_live_process() {
        let pid = std::process::id();
        let page = page_size();

        for source in [ProcessMemorySource::Rss, ProcessMemorySource::Pss] {
            assert!(
                read_memory_bytes(pid, page, source).is_some_and(|bytes| bytes > 0),
                "{source:?} reported no memory for this live process"
            );
        }
    }
}
