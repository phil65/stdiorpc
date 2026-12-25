use std::collections::HashMap;
use std::ffi::OsString;
use std::io;
use std::path::PathBuf;
use std::process::Stdio;
#[cfg(unix)]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(unix)]
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;
use tokio::process::{Child, Command};

#[derive(Debug, Clone)]
pub struct SpawnConfig {
    pub program: OsString,
    pub args: Vec<OsString>,
    pub cwd: Option<PathBuf>,
    pub env: HashMap<OsString, OsString>,
    pub env_remove: Vec<OsString>,
    pub clear_env: bool,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub kill_on_exit: bool,
    pub reject_windows_batch: bool,
}

/// Returns true if `path` names a `.bat` or `.cmd` batch script component.
///
/// Mirrors the hardening in `clawd-code-sdk` (#1127): Win32 normalizes trailing dots/spaces
/// and NTFS stream specs (`claude.cmd:s`, `C:claude.cmd`), and `CreateProcess` routes batch
/// files through `cmd.exe /c`, enabling argument injection.
pub fn is_windows_batch_path(path: &str) -> bool {
    path.replace('\\', "/").split('/').any(|component| {
        component.split(':').any(|segment| {
            let normalized = segment.trim_end_matches(['.', ' ']).to_ascii_lowercase();
            normalized.ends_with(".bat") || normalized.ends_with(".cmd")
        })
    })
}

/// How long a process group gets after `SIGTERM` before it is `SIGKILL`ed, when no
/// `close()` timeout applies (the leader exited on its own, or at interpreter exit).
pub const DEFAULT_GROUP_GRACE: Duration = Duration::from_secs(2);

#[cfg(unix)]
const GROUP_POLL: Duration = Duration::from_millis(20);

pub struct ManagedChild {
    pub child: Child,
    pub pid: Option<u32>,
    /// The process group stdiorpc created for the child (`setsid`), until it has been swept.
    #[cfg(unix)]
    group: Option<GroupHandle>,
    /// The sweep `start_sweep` runs in the background, and the group it sweeps.
    #[cfg(unix)]
    sweep: Option<(libc::pid_t, tokio::task::JoinHandle<()>)>,
    /// The group already got `SIGTERM`: a second one makes many programs abort their cleanup.
    #[cfg(unix)]
    terminated: bool,
    /// Set once the child has been reaped: its pid may be reused from then on.
    #[cfg(unix)]
    reaped: bool,
    #[cfg(windows)]
    job: Option<WindowsJob>,
}

impl ManagedChild {
    /// Sends a graceful termination signal (`SIGTERM` to the child's own process group on
    /// Unix, or to the child alone without one; kill on Windows).
    pub fn terminate_graceful(&mut self) {
        #[cfg(unix)]
        {
            self.signal(libc::SIGTERM);
            self.terminated = true;
        }
        #[cfg(windows)]
        {
            let _ = self.child.start_kill();
        }
    }

    /// Force-kills the child (and its process group on Unix).
    pub fn force_kill(&mut self) {
        #[cfg(unix)]
        self.signal(libc::SIGKILL);
        let _ = self.child.start_kill();
    }

    #[cfg(unix)]
    fn signal(&self, sig: libc::c_int) {
        if self.reaped {
            return;
        }
        if let Some(group) = &self.group {
            signal_group(group.pgid, sig);
        } else if let Some(pid) = self.pid {
            // SAFETY: the child has not been reaped yet, so `pid` still names it.
            unsafe {
                libc::kill(pid as libc::pid_t, sig);
            }
        }
    }

    /// Call once the child has exited and been reaped (`child.wait()` returned): the rest of
    /// its process group (processes it started and left behind) gets `SIGTERM`, and
    /// `SIGKILL` after `grace` if it is still there. Runs once; later calls return at once.
    /// A sweep already running in the background (`start_sweep`) gets `grace` from now on.
    ///
    /// Never signals the caller's own process group, and only a group stdiorpc created
    /// with `setsid`. On Windows the child's job object is terminated (no graceful step).
    pub async fn sweep_group(&mut self, grace: Duration) {
        #[cfg(unix)]
        {
            self.reaped = true;
            if let Some((pgid, mut task)) = self.sweep.take() {
                if tokio::time::timeout(grace, &mut task).await.is_err() {
                    task.abort();
                    // `Err`: stopped halfway, so the group was still there a moment ago.
                    if task.await.is_err() {
                        kill_unix_group(pgid).await;
                    }
                }
            } else if let Some(group) = self.group.take() {
                sweep_unix_group(group.pgid, grace, self.terminated).await;
                drop(group);
            }
        }
        #[cfg(not(unix))]
        self.start_sweep(grace);
    }

    /// Like `sweep_group`, but in the background: for a child that exited by itself, so that
    /// leftovers ignoring `SIGTERM` don't hold up its EOF event or a `close()`.
    pub fn start_sweep(&mut self, grace: Duration) {
        #[cfg(unix)]
        {
            self.reaped = true;
            if let Some(group) = self.group.take() {
                let pgid = group.pgid;
                let terminated = self.terminated;
                let task = tokio::spawn(async move {
                    sweep_unix_group(pgid, grace, terminated).await;
                    drop(group);
                });
                self.sweep = Some((pgid, task));
            }
        }
        #[cfg(windows)]
        {
            let _ = grace;
            if let Some(job) = self.job.take() {
                job.terminate();
            }
        }
        #[cfg(not(any(unix, windows)))]
        let _ = grace;
    }
}

/// A process group stdiorpc created, listed in [`GROUPS`] while it may have members.
#[cfg(unix)]
struct GroupHandle {
    pgid: libc::pid_t,
    token: u64,
}

#[cfg(unix)]
impl GroupHandle {
    fn register(pgid: libc::pid_t) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let token = NEXT.fetch_add(1, Ordering::Relaxed);
        groups().lock().unwrap().push(GroupEntry {
            token,
            pgid,
            owner: std::process::id(),
        });
        Self { pgid, token }
    }
}

#[cfg(unix)]
impl Drop for GroupHandle {
    fn drop(&mut self) {
        groups()
            .lock()
            .unwrap()
            .retain(|entry| entry.token != self.token);
    }
}

#[cfg(unix)]
struct GroupEntry {
    token: u64,
    pgid: libc::pid_t,
    /// The process that created the group: a forked child inherits the list but must not
    /// terminate its parent's groups at its own exit.
    owner: u32,
}

#[cfg(unix)]
fn groups() -> &'static Mutex<Vec<GroupEntry>> {
    static GROUPS: OnceLock<Mutex<Vec<GroupEntry>>> = OnceLock::new();
    GROUPS.get_or_init(|| Mutex::new(Vec::new()))
}

/// Sends `sig` to process group `pgid`; `sig == 0` probes whether it still has members.
/// Returns false if nothing was signalled, and refuses the caller's own group (and the
/// pseudo groups 0 and 1) outright.
#[cfg(unix)]
fn signal_group(pgid: libc::pid_t, sig: libc::c_int) -> bool {
    if !may_signal_group(pgid) {
        return false;
    }
    // SAFETY: `kill` with a negative pid signals a process group; no memory is involved.
    unsafe { libc::kill(-pgid, sig) == 0 }
}

#[cfg(unix)]
fn may_signal_group(pgid: libc::pid_t) -> bool {
    // SAFETY: `getpgrp` cannot fail.
    pgid > 1 && pgid != unsafe { libc::getpgrp() }
}

/// `SIGTERM` to the group (unless it was `terminated` already), poll until it is empty, `SIGKILL` whatever is left after `grace`.
///
/// After the leader has been reaped, the group's id stays reserved as long as any member
/// is alive (POSIX), so the signals cannot reach an unrelated group; the only window is the
/// 20 ms between the last member's exit and the next probe.
#[cfg(unix)]
async fn sweep_unix_group(pgid: libc::pid_t, grace: Duration, terminated: bool) {
    if !group_is_alive(pgid) {
        return;
    }
    if !terminated {
        signal_group(pgid, libc::SIGTERM);
    }
    let deadline = Instant::now() + grace;
    let mut members = GroupMembers::new(pgid);
    while Instant::now() < deadline {
        tokio::time::sleep(GROUP_POLL).await;
        if !group_is_alive(pgid) {
            return;
        }
        if members.all_exited() {
            break;
        }
    }
    kill_unix_group(pgid).await;
}

#[cfg(unix)]
async fn kill_unix_group(pgid: libc::pid_t) {
    signal_group(pgid, libc::SIGKILL);
    // Give the kernel a moment so callers that check right after `close()` see them gone.
    let deadline = Instant::now() + Duration::from_millis(200);
    let mut members = GroupMembers::new(pgid);
    while Instant::now() < deadline && group_is_alive(pgid) && !members.all_exited() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Finds out whether a group has only members that have exited and wait to be reaped.
///
/// For orphans that is the job of PID 1, which in a container is often a program that doesn't
/// do it. Only for Linux: elsewhere the answer is always no.
#[cfg(unix)]
struct GroupMembers {
    pgid: libc::pid_t,
    /// A running member: as long as it is one, there is no need to look at all processes.
    #[cfg(target_os = "linux")]
    running: Option<libc::pid_t>,
}

#[cfg(unix)]
impl GroupMembers {
    fn new(pgid: libc::pid_t) -> Self {
        Self {
            pgid,
            #[cfg(target_os = "linux")]
            running: None,
        }
    }

    /// Also false if there are none: then `/proc` doesn't show them.
    #[cfg(target_os = "linux")]
    fn all_exited(&mut self) -> bool {
        let pgid = self.pgid;
        if self
            .running
            .is_some_and(|pid| exited_member(pid, pgid) == Some(false))
        {
            return false;
        }
        let mut found = false;
        for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let pid = entry.file_name().to_str().and_then(|s| s.parse().ok());
            let Some(pid) = pid else { continue };
            match exited_member(pid, pgid) {
                Some(true) => found = true,
                Some(false) => {
                    self.running = Some(pid);
                    return false;
                }
                None => {}
            }
        }
        found
    }

    #[cfg(not(target_os = "linux"))]
    fn all_exited(&mut self) -> bool {
        false
    }
}

/// Whether the process has exited, `None` if it isn't a member of the group.
#[cfg(target_os = "linux")]
fn exited_member(pid: libc::pid_t, pgid: libc::pid_t) -> Option<bool> {
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    // pid (name) state ppid pgrp ...: the name can contain anything, also `)`.
    let end = memchr::memrchr(b')', &stat)?;
    let fields = std::str::from_utf8(&stat[end + 1..]).ok()?;
    let fields: Vec<&str> = fields.split_ascii_whitespace().collect();
    if fields.get(2)?.parse() != Ok(pgid) {
        return None;
    }
    // A process whose first thread has ended is shown as a zombie while others are running.
    let threads: u32 = fields.get(17)?.parse().ok()?;
    Some(matches!(fields[0], "Z" | "X") && threads <= 1)
}

/// Whether the group still has members. Only for a group whose leader has been reaped.
///
/// Zombies count as members, see [`GroupMembers`]. Orphans are normally reaped by init, but if this process adopts
/// them (PID 1 of a container, or a subreaper) nobody else does, so reap them here.
#[cfg(unix)]
fn group_is_alive(pgid: libc::pid_t) -> bool {
    if !may_signal_group(pgid) {
        return false;
    }
    // SAFETY: a null status pointer is allowed; only children in the group are reaped, and
    // the one tokio waits for (the leader) already has been.
    while unsafe { libc::waitpid(-pgid, std::ptr::null_mut(), libc::WNOHANG) } > 0 {}
    signal_group(pgid, 0)
}

/// Terminates every process group this process created that may still have members:
/// `SIGTERM`, then `SIGKILL` for groups still there after `grace`. For interpreter exit,
/// when channels the program did not close would otherwise outlive it (Linux's
/// `PR_SET_PDEATHSIG` only sends `SIGTERM`, and only to the direct child; macOS has
/// nothing like it). Blocks the calling thread for at most `grace` plus a few ms.
/// Returns the number of groups that were signalled. A no-op on Windows, where the
/// job objects kill the trees when the process exits.
pub fn terminate_all_groups(grace: Duration) -> usize {
    #[cfg(unix)]
    {
        let me = std::process::id();
        let pgids: Vec<libc::pid_t> = groups()
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.owner == me)
            .map(|entry| entry.pgid)
            .collect();
        let mut live: Vec<GroupMembers> = pgids
            .into_iter()
            .filter(|&pgid| signal_group(pgid, libc::SIGTERM))
            .map(GroupMembers::new)
            .collect();
        let signalled = live.len();
        let deadline = Instant::now() + grace;
        while !live.is_empty() && Instant::now() < deadline {
            std::thread::sleep(GROUP_POLL);
            live.retain_mut(|group| signal_group(group.pgid, 0) && !group.all_exited());
        }
        for group in live {
            signal_group(group.pgid, libc::SIGKILL);
        }
        signalled
    }
    #[cfg(not(unix))]
    {
        let _ = grace;
        0
    }
}

/// Spawns a managed child process with piped stdin/stdout/stderr and OS-level orphan protection.
///
/// MUST be called from the long-lived `stdiorpc-io` runtime thread so Linux `PR_SET_PDEATHSIG`
/// tracks the lifetime of the host process rather than a short-lived worker thread.
pub fn spawn_child(cfg: &SpawnConfig) -> io::Result<ManagedChild> {
    #[cfg(windows)]
    if cfg.reject_windows_batch && is_windows_batch_path(&cfg.program.to_string_lossy()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "Refusing to execute Windows batch script '{}' (cmd.exe argument-injection hazard)",
                cfg.program.display()
            ),
        ));
    }

    let mut cmd = Command::new(&cfg.program);
    cmd.args(&cfg.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(cfg.kill_on_exit);

    if let Some(cwd) = &cfg.cwd {
        cmd.current_dir(cwd);
    }
    if cfg.clear_env {
        cmd.env_clear();
    }
    for key in &cfg.env_remove {
        cmd.env_remove(key);
    }
    if !cfg.env.is_empty() {
        cmd.envs(&cfg.env);
    }

    #[cfg(unix)]
    {
        if let Some(uid) = cfg.uid {
            cmd.uid(uid);
        }
        if let Some(gid) = cfg.gid {
            cmd.gid(gid);
        }
    }

    #[cfg(unix)]
    if cfg.kill_on_exit {
        // The child leads a new session and process group, so the whole tree it starts can
        // be signalled without touching the caller's group. A new session (rather than
        // `setpgid(0, 0)`) also detaches it from the terminal: it can't steal keystrokes or
        // get stopped by SIGTTIN, and terminal Ctrl+C reaches only the client, which then
        // closes its channels (or exits, see `terminate_all_groups`).
        #[cfg(target_os = "linux")]
        // SAFETY: `getpid` cannot fail.
        let parent = unsafe { libc::getpid() };
        // SAFETY: only async-signal-safe syscalls (`setsid`, `prctl`, `getppid`) run in
        // `pre_exec`, and the error path does not allocate.
        unsafe {
            cmd.pre_exec(move || {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                #[cfg(target_os = "linux")]
                {
                    libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                    // The parent may have died before `prctl`: then no signal would come.
                    if libc::getppid() != parent {
                        return Err(io::Error::from_raw_os_error(libc::ESRCH));
                    }
                }
                Ok(())
            });
        }
    }

    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let child = cmd.spawn()?;
    let pid = child.id();

    // `setsid` ran before `exec` (or `spawn` failed), and a session leader can't move to
    // another group, so the child's pid is its process group id from here on.
    #[cfg(unix)]
    let group = match pid {
        Some(pid) if cfg.kill_on_exit && may_signal_group(pid as libc::pid_t) => {
            Some(GroupHandle::register(pid as libc::pid_t))
        }
        _ => None,
    };

    #[cfg(windows)]
    let job = if cfg.kill_on_exit {
        child.raw_handle().and_then(|h| WindowsJob::assign(h).ok())
    } else {
        None
    };

    Ok(ManagedChild {
        child,
        pid,
        #[cfg(unix)]
        group,
        #[cfg(unix)]
        sweep: None,
        #[cfg(unix)]
        terminated: false,
        #[cfg(unix)]
        reaped: false,
        #[cfg(windows)]
        job,
    })
}

#[cfg(windows)]
struct WindowsJob {
    handle: windows_sys::Win32::Foundation::HANDLE,
}

#[cfg(windows)]
unsafe impl Send for WindowsJob {}
#[cfg(windows)]
unsafe impl Sync for WindowsJob {}

#[cfg(windows)]
impl WindowsJob {
    fn assign(proc_handle: *mut std::ffi::c_void) -> io::Result<Self> {
        use std::mem::{size_of, zeroed};
        use std::ptr::null_mut;
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };

        unsafe {
            let job = CreateJobObjectW(null_mut(), null_mut());
            if job.is_null() {
                return Err(io::Error::last_os_error());
            }
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = zeroed();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&raw const info).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            ) == 0
            {
                let err = io::Error::last_os_error();
                CloseHandle(job);
                return Err(err);
            }
            if AssignProcessToJobObject(job, proc_handle) == 0 {
                let err = io::Error::last_os_error();
                CloseHandle(job);
                return Err(err);
            }
            Ok(Self { handle: job })
        }
    }
}

#[cfg(windows)]
impl WindowsJob {
    /// Kills every process still in the job (the child's leftover descendants).
    fn terminate(&self) {
        unsafe {
            windows_sys::Win32::System::JobObjects::TerminateJobObject(self.handle, 1);
        }
    }
}

#[cfg(windows)]
impl Drop for WindowsJob {
    fn drop(&mut self) {
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(self.handle);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_windows_batch_paths() {
        assert!(is_windows_batch_path(r"C:\npm\claude.cmd"));
        assert!(is_windows_batch_path(r"C:\npm\claude.BAT. "));
        assert!(is_windows_batch_path("C:claude.cmd:stream"));
        assert!(!is_windows_batch_path("/usr/local/bin/claude"));
        assert!(!is_windows_batch_path(r"C:\bin\claude.exe"));
    }

    #[cfg(unix)]
    #[test]
    fn never_signals_the_callers_own_group() {
        // SAFETY: `getpgrp` cannot fail.
        let own = unsafe { libc::getpgrp() };
        assert!(!may_signal_group(own));
        assert!(!may_signal_group(0));
        assert!(!may_signal_group(1));
        assert!(!may_signal_group(-own));
        // A probe of our own group would succeed if it were sent; it must be refused.
        assert!(!signal_group(own, 0));
    }
}
