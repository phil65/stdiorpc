use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::process::Stdio;
use tokio::process::{Child, Command};

#[derive(Debug, Clone)]
pub struct SpawnConfig {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub env: HashMap<String, String>,
    pub env_remove: Vec<String>,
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

pub struct ManagedChild {
    pub child: Child,
    pub pid: Option<u32>,
    #[cfg(unix)]
    pub own_process_group: bool,
    #[cfg(windows)]
    _job: Option<WindowsJob>,
}

impl ManagedChild {
    /// Sends a graceful termination signal (`SIGTERM` to process group on Unix; kill on Windows).
    pub fn terminate_graceful(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            let target = if self.own_process_group {
                -(pid as libc::pid_t)
            } else {
                pid as libc::pid_t
            };
            // SAFETY: sending SIGTERM to a valid pid/pgid owned by us.
            unsafe {
                libc::kill(target, libc::SIGTERM);
            }
        }
        #[cfg(windows)]
        {
            let _ = self.child.start_kill();
        }
    }

    /// Force-kills the child (and its process group on Unix).
    pub fn force_kill(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            let target = if self.own_process_group {
                -(pid as libc::pid_t)
            } else {
                pid as libc::pid_t
            };
            // SAFETY: sending SIGKILL to a valid pid/pgid owned by us.
            unsafe {
                libc::kill(target, libc::SIGKILL);
            }
        }
        let _ = self.child.start_kill();
    }
}

/// Spawns a managed child process with piped stdin/stdout/stderr and OS-level orphan protection.
///
/// MUST be called from the long-lived `stdiorpc-io` runtime thread so Linux `PR_SET_PDEATHSIG`
/// tracks the lifetime of the host process rather than a short-lived worker thread.
pub fn spawn_child(cfg: &SpawnConfig) -> io::Result<ManagedChild> {
    #[cfg(windows)]
    if cfg.reject_windows_batch && is_windows_batch_path(&cfg.program) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "Refusing to execute Windows batch script '{}' (cmd.exe argument-injection hazard)",
                cfg.program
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
    let own_process_group = cfg.kill_on_exit;

    #[cfg(unix)]
    if cfg.kill_on_exit {
        // SAFETY: only async-signal-safe syscalls (`setsid`, `prctl`) are invoked in `pre_exec`.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                #[cfg(target_os = "linux")]
                {
                    libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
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

    #[cfg(windows)]
    let _job = if cfg.kill_on_exit {
        child.raw_handle().and_then(|h| WindowsJob::assign(h).ok())
    } else {
        None
    };

    Ok(ManagedChild {
        child,
        pid,
        #[cfg(unix)]
        own_process_group,
        #[cfg(windows)]
        _job,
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
}
