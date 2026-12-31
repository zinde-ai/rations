//! How much memory a node uses and how much it may use, as `ClusterStatus` reports it.
//!
//! A [`Node`] asks its [`MemoryProbe`]. The `rations-server` binary gives it a
//! [`SystemMemory`]; a node without a probe reports zeros, which mean "unknown". Tests inject
//! numbers with a [`MemoryUsage`], which is a probe that always answers itself, or with a probe
//! of their own.
//!
//! The same numbers decide whether a master takes new data
//! ([`Node::with_memory_guard`]): it refuses calls that add data
//! while its live bytes are above a share of the limit, so that the process is not killed. The
//! write log is left out on both sides.
//!
//! Before it comes to that a master warns, in its log and with a metric
//! ([`Node::with_memory_warning`]).

use std::fmt::Debug;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::watch;
use tonic::Status;

use crate::service::blocking;
use crate::Node;

/// How old a reading of [`SystemMemory`] may get before a call takes a new one.
const REFRESH_AFTER: Duration = Duration::from_millis(50);

/// How old a reading may be for a call that finds another one taking a new one: with an older one
/// it waits for the new one, so that no decision rests on the memory of an idle time ago.
const TOO_OLD: Duration = Duration::from_secs(1);

/// How far below the mark that closes the guard its other mark is, in percent of the limit.
const REOPEN_BELOW: u8 = 5;

/// How often a master looks whether it is nearly full.
const LOOK: Duration = Duration::from_secs(1);

/// How many looks in a row must find the data above the level before the warning begins: a full
/// sync takes up to a quarter more memory, for less time than that.
const LOOKS_ABOVE: u32 = 10;

/// How far below its level the warning ends, in percent of the guard's threshold.
const END_BELOW: u8 = 5;

/// What to do about a partition that is nearly full.
const ADVICE: &str = "raise `partitions` or the memory limit, or delete data";

/// The same while its memory is about to fall by itself.
const WAIT: &str = "memory is being freed: wait for that before you change anything";

/// Where Linux mounts the control groups; in a container, the container's own.
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// Limits from here on mean "no limit": version 1 of the control groups writes the largest
/// multiple of the page size that fits a signed 64-bit number.
const NO_LIMIT: u64 = 1 << 60;

/// The memory of one process, in bytes. 0 means unknown.
///
/// It is also a [`MemoryProbe`] that always gives these numbers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemoryUsage {
    /// Bytes the process has allocated and not freed. Falls when records are deleted.
    pub live_bytes: u64,
    /// Resident memory of the process: most of what the system counts against the limit (a
    /// container's count also has page cache and kernel memory). Does not fall at once, or at
    /// all, when records are deleted.
    pub process_bytes: u64,
    /// The most memory the process may use.
    pub limit_bytes: u64,
}

/// Tells a node its memory in use and its limit.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations_server::{MemoryUsage, Node};
///
/// // Fixed numbers, as a test wants them.
/// let usage = MemoryUsage { live_bytes: 10, process_bytes: 20, limit_bytes: 100 };
/// let node = Node::new(Database::new(Config::default()), "node-0").with_memory_probe(usage);
/// assert_eq!(node.memory(), usage);
/// ```
pub trait MemoryProbe: Debug + Send + Sync {
    /// The numbers now, or at most about a second ago. Must be cheap: it is called for every
    /// status, every report of a replica and, on a node with a guard, every call that adds data.
    fn usage(&self) -> MemoryUsage;

    /// The part of the live bytes that is freed already, but that threads keep for their next
    /// allocations, as of the last [`usage`](Self::usage). 0, the default, if that is not known.
    fn cached_bytes(&self) -> u64 {
        0
    }
}

impl MemoryProbe for MemoryUsage {
    fn usage(&self) -> MemoryUsage {
        *self
    }
}

/// The memory of this process: live bytes from the allocator, resident memory from the system.
///
/// A reading is kept for 50 ms, so [`usage`](MemoryProbe::usage) costs a clock read and a few
/// atomic loads. The first call after that takes a new reading; calls that arrive while it does
/// get the previous one, or wait for the new one if the previous one is older than a second.
#[derive(Debug)]
pub struct SystemMemory {
    allocator: fn() -> u64,
    cached: fn() -> u64,
    limit_bytes: u64,
    started: Instant,
    /// Held while a reading is taken.
    reading: Mutex<()>,
    /// When the reading below was begun, in milliseconds since `started`.
    read_at_ms: AtomicU64,
    live_bytes: AtomicU64,
    cached_bytes: AtomicU64,
    process_bytes: AtomicU64,
}

impl SystemMemory {
    /// Reports what `allocator` counts as live bytes (0: unknown), with `limit_bytes` as the
    /// limit (see [`memory_limit`]).
    pub fn new(allocator: fn() -> u64, limit_bytes: u64) -> Self {
        Self {
            allocator,
            cached: || 0,
            limit_bytes,
            started: Instant::now(),
            reading: Mutex::new(()),
            read_at_ms: AtomicU64::new(0),
            live_bytes: AtomicU64::new(allocator()),
            cached_bytes: AtomicU64::new(0),
            process_bytes: AtomicU64::new(process_bytes()),
        }
    }

    /// Also reports what `cached` counts as [`cached_bytes`](MemoryProbe::cached_bytes), read
    /// together with the live bytes.
    ///
    /// ```
    /// use rations_server::{MemoryProbe, SystemMemory};
    ///
    /// let memory = SystemMemory::new(|| 100, 500).with_cached(|| 30);
    /// assert_eq!((memory.usage().live_bytes, memory.cached_bytes()), (100, 30));
    /// ```
    #[must_use]
    pub fn with_cached(mut self, cached: fn() -> u64) -> Self {
        self.cached_bytes = AtomicU64::new(cached());
        self.cached = cached;
        self
    }

    /// Takes a new reading if the last one is at least `max_age` old. If another call is taking
    /// one, returns at once, or waits for it if the last one is at least `too_old`.
    fn refresh(&self, max_age: Duration, too_old: Duration) {
        let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        let age = || {
            // Pairs with the store below: whoever sees the time sees the numbers read then.
            let read_at = self.read_at_ms.load(Ordering::Acquire);
            millis(self.started.elapsed()).saturating_sub(read_at)
        };
        let last = age();
        if last < millis(max_age) {
            return;
        }
        let _reading = if last < millis(too_old) {
            match self.reading.try_lock() {
                Some(reading) => reading,
                None => return,
            }
        } else {
            self.reading.lock()
        };
        // Another call may have taken one meanwhile.
        if age() < millis(max_age) {
            return;
        }
        let now = millis(self.started.elapsed());
        self.cached_bytes.store((self.cached)(), Ordering::Relaxed);
        self.live_bytes.store((self.allocator)(), Ordering::Relaxed);
        self.process_bytes.store(process_bytes(), Ordering::Relaxed);
        self.read_at_ms.store(now, Ordering::Release);
    }
}

impl MemoryProbe for SystemMemory {
    fn usage(&self) -> MemoryUsage {
        self.refresh(REFRESH_AFTER, TOO_OLD);
        MemoryUsage {
            live_bytes: self.live_bytes.load(Ordering::Relaxed),
            process_bytes: self.process_bytes.load(Ordering::Relaxed),
            limit_bytes: self.limit_bytes,
        }
    }

    fn cached_bytes(&self) -> u64 {
        self.cached_bytes.load(Ordering::Relaxed)
    }
}

/// What the guard judges by: the memory of a node and the part of it that belongs to the write log.
///
/// The log is counted apart, because it fills with every write, deletes too, and only gives its
/// oldest entries back for newer ones: no delete would ever make room again. So its whole buffer is
/// set aside from the limit, and what it holds now is no memory in use.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Fill {
    pub(crate) usage: MemoryUsage,
    /// The memory the log takes now ([`rations::db::Database::log_memory_bytes`]), but no more than
    /// `usage` has: that may be read a moment earlier.
    pub(crate) log_bytes: u64,
    /// The size of its buffer ([`rations::db::Database::log_buffer_bytes`]).
    pub(crate) log_buffer: u64,
}

impl Fill {
    /// The live bytes without the log.
    pub(crate) fn used(&self) -> u64 {
        self.usage.live_bytes.saturating_sub(self.log_bytes)
    }

    /// What the limit leaves beside the log buffer. 0: nothing, or the limit is unknown.
    fn room(&self) -> u64 {
        self.usage.limit_bytes.saturating_sub(self.log_buffer)
    }
}

/// Decides from the memory of a master whether it takes new data: it closes above a share of the
/// room its limit leaves beside the write log, and opens again below a lower one, so that it does
/// not flap between the two.
///
/// It takes no lock: calls that race may judge by readings a moment apart.
#[derive(Debug)]
pub(crate) struct MemoryGuard {
    /// The share of the room ([`Fill::room`]) above which it closes, 1 to 100.
    percent: u8,
    closed: AtomicBool,
}

impl MemoryGuard {
    /// `None` for 0 percent: no guard. More than 100 counts as 100.
    pub(crate) fn new(percent: u8) -> Option<Self> {
        (percent > 0).then(|| Self {
            percent: percent.min(100),
            closed: AtomicBool::new(false),
        })
    }

    /// The bytes above which it closes and those below which it opens again. A threshold too low
    /// for a mark [`REOPEN_BELOW`] under it opens at half of it, or it would never open.
    fn marks(&self, room: u64) -> (u64, u64) {
        let close = share(room, self.percent);
        let reopen = share(room, self.percent.saturating_sub(REOPEN_BELOW));
        (close, reopen.max(close / 2))
    }

    /// The [`used`](Fill::used) bytes above which it closes; 0 if the limit leaves nothing, or is
    /// unknown.
    pub(crate) fn threshold(&self, fill: Fill) -> u64 {
        self.marks(fill.room()).0
    }

    /// Whether the guard is closed at `fill`, the memory now. Always open if the live bytes or
    /// the limit are unknown, or if the log buffer is as large as the limit: then nothing that is
    /// deleted could ever open it.
    pub(crate) fn closed(&self, fill: Fill) -> bool {
        let before = self.closed.load(Ordering::Relaxed);
        let (used, room) = (fill.used(), fill.room());
        let (close, reopen) = self.marks(room);
        let now = if fill.usage.live_bytes == 0 || room == 0 {
            false
        } else if before {
            used >= reopen
        } else {
            used > close
        };
        // Written only when it changes, so that the writers' cores can share it.
        if now != before {
            self.closed.store(now, Ordering::Relaxed);
        }
        now
    }

    /// Fails with `RESOURCE_EXHAUSTED` if the guard is closed at `fill`.
    pub(crate) fn check(&self, partition: u32, fill: Fill) -> Result<(), Status> {
        if !self.closed(fill) {
            return Ok(());
        }
        let (close, reopen) = self.marks(fill.room());
        Err(Status::resource_exhausted(format!(
            "partition {partition} is nearly full and takes no new data: {} bytes of memory in \
             use without the write log, the threshold is {close} bytes ({}% of the limit of {} \
             bytes less the log buffer of {} bytes); delete data or raise the memory limit, it \
             takes data again below {reopen} bytes",
            fill.used(),
            self.percent,
            fill.usage.limit_bytes,
            fill.log_buffer,
        )))
    }
}

/// Tells when a master is nearly full, before its [`MemoryGuard`] refuses new data.
///
/// The state begins when the data was above the level at [`LOOKS_ABOVE`] looks in a row, or at once
/// when the guard is closed, and ends [`END_BELOW`] points below the level.
#[derive(Debug)]
pub(crate) struct Warning {
    /// The level in percent of the guard's threshold, 1 to 100.
    percent: u8,
    /// `None`: nothing to tell, as on a replica.
    state: Mutex<Option<Warned>>,
}

/// What the last look of a master found.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Warned {
    /// The term in which the master led.
    pub(crate) term: u64,
    /// Whether the partition is nearly full.
    pub(crate) nearly_full: bool,
    /// Whether memory is being freed ([`Node::has_data_to_shed`]).
    pub(crate) cleaning: bool,
    /// How many looks in a row found the data above the level.
    above: u32,
    /// Whether the guard was closed.
    closed: bool,
    /// Whether the last line said to wait, so that one with the advice is still due.
    said_to_wait: bool,
}

impl Warning {
    /// `None` for 0 percent: no warning. More than 100 counts as 100.
    pub(crate) fn new(percent: u8) -> Option<Self> {
        (percent > 0).then(|| Self {
            percent: percent.min(100),
            state: Mutex::new(None),
        })
    }

    /// Looks at the memory of `partition` and returns the line for the log, if there is one.
    ///
    /// `lead` is the term in which this node leads, `None` if it does not or still restores: that
    /// forgets everything, and so does another term than that of the last look.
    fn look(
        &self,
        partition: u32,
        lead: Option<u64>,
        guard: &MemoryGuard,
        fill: Fill,
        cleaning: bool,
    ) -> Option<String> {
        let mut state = self.state.lock();
        let threshold = guard.threshold(fill);
        let term = lead.filter(|_| fill.usage.live_bytes > 0 && threshold > 0);
        let Some(term) = term else {
            *state = None;
            return None;
        };
        let before = state.filter(|state| state.term == term).unwrap_or(Warned {
            term,
            ..Warned::default()
        });
        let used = fill.used();
        let level = share(threshold, self.percent);
        // A level too low for a mark below it ends at half of it, as with the guard.
        let end = share(threshold, self.percent.saturating_sub(END_BELOW)).max(level / 2);
        let above = if used > level {
            before.above.saturating_add(1)
        } else {
            0
        };
        let closed = guard.closed(fill);
        let nearly_full = closed || above >= LOOKS_ABOVE || (before.nearly_full && used >= end);

        let news = if closed != before.closed {
            match (closed, nearly_full) {
                (true, _) => Some("is full and refuses new data"),
                (false, true) => Some("takes new data again, but is still nearly full"),
                (false, false) => Some("takes new data again and is no longer nearly full"),
            }
        } else if nearly_full != before.nearly_full {
            Some(if nearly_full {
                "is nearly full"
            } else {
                "is no longer nearly full"
            })
        } else if before.said_to_wait && !cleaning {
            Some(if closed {
                "is still full and refuses new data"
            } else {
                "is still nearly full"
            })
        } else {
            None
        };
        let line = news.map(|news| {
            let percent = u128::from(used) * 100 / u128::from(threshold);
            let what_to_do = match (nearly_full, cleaning) {
                (false, _) => String::new(),
                (true, true) => format!("; {WAIT}"),
                (true, false) => format!("; {ADVICE}"),
            };
            format!(
                "partition {partition} {news}: its data takes {used} bytes, {percent}% of the \
                 threshold of {threshold} bytes above which it refuses new data{what_to_do}"
            )
        });
        *state = Some(Warned {
            term,
            nearly_full,
            cleaning,
            above,
            closed,
            said_to_wait: nearly_full
                && if line.is_some() {
                    cleaning
                } else {
                    before.said_to_wait
                },
        });
        line
    }
}

impl Node {
    /// What the last look found; `None` if there is nothing to tell, as on a replica, without a
    /// guard or a known limit, or before the first look. The caller compares the term with that of
    /// the lead now.
    pub(crate) fn warned(&self) -> Option<Warned> {
        *self.memory_warning.as_ref()?.state.lock()
    }

    /// The term in which this node is the master and serves; also while its lease is only late.
    fn term_served(&self) -> Option<u64> {
        let cluster = self.cluster.read();
        (cluster.master && !cluster.restoring).then_some(cluster.term)
    }

    /// One look of the [`Warning`], and the line that it has for the log. It takes a read lock on
    /// every shard.
    fn look_at_memory(&self) -> Option<String> {
        let (warning, guard) = (self.memory_warning.as_ref()?, self.memory_guard.as_ref()?);
        let lead = self.term_served();
        // Before the memory: when it is freed, the reading must not be one from before that.
        let cleaning = lead.is_some() && self.has_data_to_shed();
        let fill = self.fill();
        // That may have waited for writes, while another pod took the lead.
        let lead = lead.filter(|_| self.term_served() == lead);
        warning.look(self.partition, lead, guard, fill, cleaning)
    }
}

/// Looks once a second whether this node, as a master, is nearly full, and says so in its log,
/// until `stop` turns `true`.
pub(crate) async fn tend(node: Arc<Node>, mut stop: watch::Receiver<bool>) {
    if node.memory_warning.is_none() || node.memory_guard.is_none() {
        return;
    }
    let work = async {
        loop {
            let worker = Arc::clone(&node);
            if let Ok(Some(line)) = blocking(move || Ok(worker.look_at_memory())).await {
                eprintln!("rations-server: {line}");
            }
            tokio::time::sleep(LOOK).await;
        }
    };
    tokio::select! {
        () = work => {}
        _ = stop.wait_for(|stopped| *stopped) => {}
    }
}

/// `percent` percent of `bytes`.
fn share(bytes: u64, percent: u8) -> u64 {
    let share = u128::from(bytes) * u128::from(percent) / 100;
    u64::try_from(share).unwrap_or(u64::MAX)
}

/// What the server says at start about its guard: from how many bytes on it refuses new data, or
/// why it never does.
pub(crate) fn guard_note(guard: Option<&MemoryGuard>, fill: Fill) -> String {
    let usage = fill.usage;
    let Some(guard) = guard else {
        return "the memory guard is off (--memory-guard-percent is 0)".to_owned();
    };
    if usage.limit_bytes == 0 {
        return "warning: the memory guard is off, because the memory limit is unknown; set \
                --memory-limit-bytes or a memory limit on the container"
            .to_owned();
    }
    if usage.live_bytes == 0 {
        return "warning: the memory guard is off, because the allocator does not tell how much \
                memory is in use"
            .to_owned();
    }
    if fill.room() == 0 {
        return format!(
            "warning: the memory guard is off, because the log buffer of {} bytes leaves nothing \
             of the memory limit of {} bytes; set a smaller --log-buffer-bytes or raise the limit",
            fill.log_buffer, usage.limit_bytes
        );
    }
    format!(
        "the memory guard is on: a master refuses new data above {} bytes of memory in use without \
         the write log ({}% of the limit of {} bytes less the log buffer of {} bytes)",
        guard.threshold(fill),
        guard.percent,
        usage.limit_bytes,
        fill.log_buffer
    )
}

/// The memory limit of this process in bytes: `flag` if set, else the limit of the container it
/// runs in, else 0 (unknown).
pub fn memory_limit(flag: Option<u64>) -> u64 {
    limit_in(flag, Path::new(CGROUP_ROOT))
}

/// [`memory_limit`] with the control groups mounted at `root`.
fn limit_in(flag: Option<u64>, root: &Path) -> u64 {
    flag.or_else(|| cgroup_limit(&root.join("memory.max")))
        .or_else(|| cgroup_limit(&root.join("memory/memory.limit_in_bytes")))
        .unwrap_or(0)
}

/// The limit a control group file holds; `None` if there is no such file or it sets no limit.
fn cgroup_limit(file: &Path) -> Option<u64> {
    // Version 2 writes `max` for no limit, which is not a number.
    let limit = std::fs::read_to_string(file).ok()?.trim().parse().ok()?;
    (limit < NO_LIMIT).then_some(limit)
}

/// The resident memory of this process; 0 where there is no `/proc` (macOS).
fn process_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| resident_bytes(&status))
        .unwrap_or(0)
}

/// The resident memory in the text of a `/proc/<pid>/status` file (`VmRSS:   1234 kB`).
fn resident_bytes(status: &str) -> Option<u64> {
    let value = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = value.trim().strip_suffix("kB")?.trim_end().parse().ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    /// A directory that stands for `/sys/fs/cgroup`, removed at the end of the test.
    struct Cgroup(PathBuf);

    impl Cgroup {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("rations-cgroup-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(dir.join("memory")).unwrap();
            Self(dir)
        }

        fn v2(self, text: &str) -> Self {
            std::fs::write(self.0.join("memory.max"), text).unwrap();
            self
        }

        fn v1(self, text: &str) -> Self {
            std::fs::write(self.0.join("memory/memory.limit_in_bytes"), text).unwrap();
            self
        }

        fn limit(&self, flag: Option<u64>) -> u64 {
            limit_in(flag, &self.0)
        }
    }

    impl Drop for Cgroup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn the_flag_wins_over_the_container() {
        let both = Cgroup::new("flag").v2("2000\n").v1("3000\n");
        assert_eq!(both.limit(Some(1000)), 1000);
        // Also a flag that says "unknown".
        assert_eq!(both.limit(Some(0)), 0);
    }

    #[test]
    fn cgroup_v2_comes_before_v1() {
        assert_eq!(
            Cgroup::new("v2-v1").v2("2000\n").v1("3000\n").limit(None),
            2000
        );
        assert_eq!(Cgroup::new("v2").v2("1073741824\n").limit(None), 1 << 30);
    }

    #[test]
    fn cgroup_v1_is_used_without_v2() {
        assert_eq!(Cgroup::new("v1").v1("3000\n").limit(None), 3000);
    }

    #[test]
    fn no_limit_is_zero() {
        assert_eq!(Cgroup::new("none").limit(None), 0);
        assert_eq!(Cgroup::new("max").v2("max\n").limit(None), 0);
        // What version 1 writes with pages of 4 KiB and of 64 KiB.
        for text in ["9223372036854771712\n", "9223372036854710272\n"] {
            assert_eq!(Cgroup::new("huge").v1(text).limit(None), 0, "{text}");
        }
        assert_eq!(Cgroup::new("junk").v2("").v1("x").limit(None), 0);
    }

    #[test]
    fn resident_memory_is_read_from_the_status_file() {
        let status =
            "Name:\trations-server\nVmHWM:\t    9999 kB\nVmRSS:\t    1234 kB\nThreads:\t4\n";
        assert_eq!(resident_bytes(status), Some(1234 * 1024));
        assert_eq!(resident_bytes("Name:\tx\n"), None);
        assert_eq!(resident_bytes("VmRSS:\t many\n"), None);
    }

    #[test]
    fn a_reading_is_kept_until_it_is_old() {
        static CALLS: AtomicU64 = AtomicU64::new(0);
        let probe = SystemMemory::new(|| CALLS.fetch_add(1, Ordering::Relaxed) + 1, 500);
        assert_eq!(probe.live_bytes.load(Ordering::Relaxed), 1);
        let hour = Duration::from_secs(3600);
        // Young enough: the first reading stays.
        probe.refresh(hour, hour);
        assert_eq!(probe.live_bytes.load(Ordering::Relaxed), 1);
        // Old: read again.
        probe.refresh(Duration::ZERO, hour);
        assert_eq!(probe.live_bytes.load(Ordering::Relaxed), 2);
        std::thread::sleep(REFRESH_AFTER);
        let usage = probe.usage();
        assert_eq!((usage.live_bytes, usage.limit_bytes), (3, 500));
        #[cfg(target_os = "linux")]
        assert!(usage.process_bytes > 0);
    }
    /// While one call takes a reading, another goes on with the last one, unless that is too old:
    /// then it waits and gets the new one.
    #[test]
    fn a_call_waits_for_a_new_reading_only_if_the_last_one_is_too_old() {
        static LIVE: AtomicU64 = AtomicU64::new(1);
        let probe = SystemMemory::new(|| LIVE.load(Ordering::Relaxed), 500);
        let hour = Duration::from_secs(3600);
        let reading = probe.reading.lock();
        LIVE.store(2, Ordering::Relaxed);
        probe.refresh(Duration::ZERO, hour);
        assert_eq!(probe.live_bytes.load(Ordering::Relaxed), 1);
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                probe.refresh(Duration::ZERO, Duration::ZERO);
                probe.live_bytes.load(Ordering::Relaxed)
            });
            std::thread::sleep(Duration::from_millis(50));
            assert!(!waiting.is_finished());
            drop(reading);
            assert_eq!(waiting.join().unwrap(), 2);
        });
    }

    /// A node with a limit of 1000 bytes and no log.
    fn at(live_bytes: u64) -> Fill {
        fill(live_bytes, 1000)
    }

    fn fill(live_bytes: u64, limit_bytes: u64) -> Fill {
        Fill {
            usage: MemoryUsage {
                live_bytes,
                process_bytes: 0,
                limit_bytes,
            },
            log_bytes: 0,
            log_buffer: 0,
        }
    }

    /// The same data with a log beside it that holds `log_bytes`, on a limit larger by its buffer.
    fn with_log(data: u64, log_bytes: u64) -> Fill {
        Fill {
            log_bytes,
            log_buffer: 300,
            ..fill(data + log_bytes, 1300)
        }
    }

    #[test]
    fn the_guard_closes_above_one_mark_and_opens_below_the_other() {
        let guard = MemoryGuard::new(45).unwrap();
        for (live, closed) in [
            (449, false),
            (450, false),
            (451, true),
            // Between the marks it stays as it is.
            (430, true),
            (400, true),
            (399, false),
            (430, false),
            (450, false),
            (900, true),
        ] {
            assert_eq!(guard.closed(at(live)), closed, "{live}");
        }
    }

    #[test]
    fn the_log_neither_closes_the_guard_nor_keeps_it_closed() {
        let guard = MemoryGuard::new(45).unwrap();
        // The same marks as without a log, whether it is empty, full or, with short entries that
        // take more memory than their bytes, above its size.
        for log_bytes in [0, 150, 300, 700] {
            assert!(!guard.closed(with_log(450, log_bytes)), "{log_bytes}");
            assert!(guard.closed(with_log(451, log_bytes)), "{log_bytes}");
            assert!(guard.closed(with_log(400, log_bytes)), "{log_bytes}");
            assert!(!guard.closed(with_log(399, log_bytes)), "{log_bytes}");
            // Everything deleted, and only the log left.
            assert!(guard.closed(with_log(900, log_bytes)), "{log_bytes}");
            assert!(!guard.closed(with_log(1, log_bytes)), "{log_bytes}");
        }
        // A count of the log that is ahead of the reading of the memory.
        let ahead = Fill {
            log_bytes: 500,
            ..with_log(100, 300)
        };
        assert!(!guard.closed(ahead));
    }

    #[test]
    fn a_log_as_large_as_the_limit_is_no_guard() {
        let guard = MemoryGuard::new(45).unwrap();
        assert!(guard.closed(at(900)));
        for log_buffer in [1000, 2000] {
            let fill = Fill {
                log_buffer,
                ..at(900)
            };
            assert!(!guard.closed(fill), "{log_buffer}");
        }
    }

    #[test]
    fn a_very_low_threshold_can_open_again() {
        for percent in 1..=5 {
            let guard = MemoryGuard::new(percent).unwrap();
            assert!(guard.closed(fill(90_000, 100_000)));
            assert!(!guard.closed(fill(1, 100_000)), "{percent}");
        }
    }

    #[test]
    fn an_unknown_number_or_zero_percent_is_no_guard() {
        assert!(MemoryGuard::new(0).is_none());
        let guard = MemoryGuard::new(45).unwrap();
        assert!(guard.closed(at(900)));
        assert!(!guard.closed(at(0)));
        assert!(!guard.closed(fill(900, 0)));
        // The largest limit does not overflow.
        assert_eq!(share(u64::MAX, 100), u64::MAX);
    }

    #[test]
    fn the_refusal_names_the_partition_the_numbers_and_what_to_do() {
        let guard = MemoryGuard::new(45).unwrap();
        assert!(guard.check(3, at(450)).is_ok());
        let status = guard.check(3, at(460)).unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        for part in [
            "partition 3",
            "460 bytes",
            "450 bytes (45%",
            "below 400 bytes",
            "delete data or raise the memory limit",
        ] {
            assert!(status.message().contains(part), "{part}: {status}");
        }
        // With a log it says what is left out.
        let status = guard.check(3, with_log(460, 200)).unwrap_err();
        for part in [
            "460 bytes of memory in use without the write log",
            "450 bytes (45% of the limit of 1300 bytes less the log buffer of 300 bytes)",
        ] {
            assert!(status.message().contains(part), "{part}: {status}");
        }
    }

    #[test]
    fn the_note_at_start_says_whether_the_guard_is_on() {
        let guard = MemoryGuard::new(45);
        let note = |fill| guard_note(guard.as_ref(), fill);
        assert!(note(at(1)).contains("is on: a master refuses new data above 450 bytes"));
        assert!(note(at(0)).contains("warning: the memory guard is off, because the allocator"));
        assert!(note(fill(1, 0)).contains("because the memory limit is unknown"));
        assert!(note(with_log(1, 0)).contains("above 450 bytes"));
        let no_room = Fill {
            log_buffer: 1000,
            ..at(1)
        };
        let warning = "warning: the memory guard is off, because the log buffer of 1000 bytes";
        assert!(note(no_room).contains(warning), "{}", note(no_room));
        assert!(guard_note(None, at(1)).contains("--memory-guard-percent is 0"));
    }

    /// Looks at a partition 3 whose guard closes above 1000 bytes and opens below 800. The level
    /// of the warning is 700, and it ends below 650.
    struct Looks {
        warning: Warning,
        guard: MemoryGuard,
        lead: Option<u64>,
        cleaning: bool,
    }

    impl Looks {
        fn new() -> Self {
            Self {
                warning: Warning::new(70).unwrap(),
                guard: MemoryGuard::new(25).unwrap(),
                lead: Some(1),
                cleaning: false,
            }
        }

        /// The lines of `times` looks that find `data` bytes.
        fn look(&self, data: u64, times: usize) -> Vec<String> {
            let look = |_| {
                let fill = fill(data, 4000);
                self.warning
                    .look(3, self.lead, &self.guard, fill, self.cleaning)
            };
            (0..times).filter_map(look).collect()
        }

        /// The only line of `times` looks.
        fn line(&self, data: u64, times: usize) -> String {
            let mut lines = self.look(data, times);
            assert_eq!(lines.len(), 1, "{lines:?}");
            lines.remove(0)
        }

        /// The two metrics: nearly full, and cleaning.
        fn metrics(&self) -> Option<(bool, bool)> {
            let state = *self.warning.state.lock();
            state.map(|state| (state.nearly_full, state.cleaning))
        }
    }

    /// Fails unless `line` has all of `parts`.
    #[track_caller]
    fn says(line: &str, parts: &[&str]) {
        for part in parts {
            assert!(line.contains(part), "{part}: {line}");
        }
    }

    const NOTHING: [String; 0] = [];

    #[test]
    fn the_warning_begins_and_ends_once() {
        let looks = Looks::new();
        assert_eq!(looks.look(750, 9), NOTHING);
        assert_eq!(looks.metrics(), Some((false, false)));
        let begins = looks.line(750, 1);
        says(
            &begins,
            &[
                "partition 3 is nearly full",
                "takes 750 bytes, 75% of the threshold of 1000 bytes",
                ADVICE,
            ],
        );
        assert_eq!(looks.metrics(), Some((true, false)));
        for data in [750, 700, 650, 720, 1000] {
            assert_eq!(looks.look(data, 20), NOTHING, "{data}");
        }
        assert_eq!(looks.metrics(), Some((true, false)));
        let ends = looks.line(649, 20);
        says(&ends, &["partition 3 is no longer nearly full", "64%"]);
        assert!(!ends.contains(ADVICE), "{ends}");
        assert_eq!(looks.metrics(), Some((false, false)));
        // Not above the level, but at it.
        assert_eq!(looks.look(700, 20), NOTHING);
        says(&looks.line(701, 10), &["is nearly full"]);
    }

    #[test]
    fn a_very_low_level_ends_too() {
        let looks = Looks {
            warning: Warning::new(4).unwrap(),
            ..Looks::new()
        };
        says(&looks.line(41, 10), &["is nearly full"]);
        assert_eq!(looks.look(20, 10), NOTHING);
        says(&looks.line(19, 1), &["is no longer nearly full"]);
    }

    /// The end of the warning is above the mark that opens the guard: it waits for that.
    #[test]
    fn a_high_level_does_not_end_while_the_guard_is_closed() {
        let looks = Looks {
            warning: Warning::new(100).unwrap(),
            ..Looks::new()
        };
        says(&looks.line(1001, 1), &["refuses new data"]);
        assert_eq!(looks.look(800, 20), NOTHING);
        assert_eq!(looks.metrics(), Some((true, false)));
        let both = "takes new data again and is no longer nearly full";
        says(&looks.line(799, 20), &[both]);
    }

    #[test]
    fn a_short_peak_is_no_warning() {
        let looks = Looks::new();
        for peak in [1, 9, 9] {
            assert_eq!(looks.look(600, 5), NOTHING);
            assert_eq!(looks.look(750, peak), NOTHING, "{peak}");
        }
        assert_eq!(looks.look(600, 1), NOTHING);
        assert_eq!(looks.metrics(), Some((false, false)));
        assert_eq!(looks.look(750, 9), NOTHING);
        looks.line(750, 1);
    }

    #[test]
    fn there_is_no_warning_while_restoring() {
        // What the look of a master that restores is given.
        let config = rations::db::Config::default();
        let node = Node::new(rations::db::Database::new(config), "n");
        assert_eq!(node.term_served(), Some(0));
        node.cluster.write().restoring = true;
        let mut looks = Looks {
            lead: node.term_served(),
            ..Looks::new()
        };
        for data in [750, 1100] {
            assert_eq!(looks.look(data, 30), NOTHING);
            assert_eq!(looks.metrics(), None);
        }
        node.cluster.write().restoring = false;
        looks.lead = node.term_served();
        assert_eq!(looks.look(750, 9), NOTHING);
        assert_eq!(looks.metrics(), Some((false, false)));
        says(&looks.line(750, 1), &["is nearly full"]);
    }

    #[test]
    fn the_guard_closes_and_opens_with_one_line_each() {
        let looks = Looks::new();
        looks.line(750, 10);
        let closes = looks.line(1001, 20);
        says(
            &closes,
            &["partition 3 is full and refuses new data", "100%", ADVICE],
        );
        assert_eq!(looks.look(800, 20), NOTHING);
        let opens = looks.line(750, 20);
        says(
            &opens,
            &["takes new data again, but is still nearly full", ADVICE],
        );
        looks.line(1001, 1);
        // Both end at once.
        let ends = looks.line(500, 20);
        says(
            &ends,
            &["takes new data again and is no longer nearly full"],
        );
        assert!(!ends.contains(ADVICE), "{ends}");
    }

    #[test]
    fn a_jump_above_the_guard_warns_at_once() {
        let looks = Looks::new();
        assert_eq!(looks.look(600, 20), NOTHING);
        says(&looks.line(1100, 1), &["is full and refuses", "110%"]);
        assert_eq!(looks.metrics(), Some((true, false)));
        assert_eq!(looks.look(1100, 20), NOTHING);
    }

    #[test]
    fn a_new_lead_says_it_again() {
        let mut looks = Looks::new();
        let first = looks.line(750, 10);
        looks.cleaning = true;
        assert_eq!(looks.look(750, 1), NOTHING);
        assert_eq!(looks.metrics(), Some((true, true)));
        looks.lead = None;
        looks.cleaning = false;
        assert_eq!(looks.look(750, 20), NOTHING);
        assert_eq!(looks.metrics(), None);
        looks.lead = Some(3);
        assert_eq!(looks.look(750, 9), NOTHING);
        assert_eq!(looks.line(750, 1), first);
        // Lost and won again between two looks.
        looks.lead = Some(5);
        assert_eq!(looks.look(750, 9), NOTHING);
        assert_eq!(looks.metrics(), Some((false, false)));
        assert_eq!(looks.line(750, 1), first);
    }

    #[test]
    fn memory_that_is_being_freed_is_no_reason_for_a_partition() {
        let waits = |line: &str| {
            says(line, &["memory is being freed"]);
            assert!(!line.contains("partitions"), "{line}");
        };
        let mut looks = Looks::new();
        looks.cleaning = true;
        waits(&looks.line(750, 20));
        assert_eq!(looks.metrics(), Some((true, true)));
        waits(&looks.line(1100, 20));
        waits(&looks.line(750, 20));
        // It is over, and did not help.
        looks.cleaning = false;
        says(&looks.line(750, 20), &["is still nearly full", ADVICE]);
        assert_eq!(looks.metrics(), Some((true, false)));
        for _ in 0..5 {
            for cleaning in [true, false] {
                looks.cleaning = cleaning;
                assert_eq!(looks.look(750, 3), NOTHING);
            }
        }
        // The guard closes in between: that is news, and so is what to do after it.
        looks.cleaning = true;
        waits(&looks.line(1100, 3));
        looks.cleaning = false;
        says(&looks.line(1100, 3), &["still full and refuses", ADVICE]);

        // It helped: only the end is said, whether the freeing is over by then or not.
        for over in [true, false] {
            let mut looks = Looks::new();
            looks.cleaning = true;
            waits(&looks.line(750, 10));
            looks.cleaning = !over;
            let ends = looks.line(500, 1);
            says(&ends, &["is no longer nearly full"]);
            assert!(!ends.contains("partitions"), "{ends}");
            looks.cleaning = false;
            assert_eq!(looks.look(500, 20), NOTHING);
        }
    }

    #[test]
    fn there_is_no_warning_without_a_guard_or_a_limit() {
        assert!(Warning::new(0).is_none());
        let looks = Looks::new();
        looks.line(1100, 1);
        // An unknown limit, unknown memory, and a log buffer as large as the limit.
        let no_room = Fill {
            log_buffer: 4000,
            ..fill(1100, 4000)
        };
        for unknown in [fill(1100, 0), fill(0, 4000), no_room] {
            let look = || looks.warning.look(3, Some(1), &looks.guard, unknown, false);
            assert!((0..20).all(|_| look().is_none()));
            assert_eq!(looks.metrics(), None);
        }
        // The node: with both, without a guard, and with a level of 0.
        for (guard, level, line) in [(25, 70, true), (0, 70, false), (25, 0, false)] {
            let config = rations::db::Config::default();
            let node = Node::new(rations::db::Database::new(config), "n")
                .with_memory_probe(fill(1100, 4000).usage)
                .with_memory_guard(guard)
                .with_memory_warning(level);
            assert_eq!(node.look_at_memory().is_some(), line, "{guard} {level}");
            assert_eq!(node.warned().is_some(), line, "{guard} {level}");
        }
    }
}
