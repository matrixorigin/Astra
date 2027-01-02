//! Foreground Windows PowerShell. Never give the shell a chance to start
//! descendants before the kernel job owns the suspended process.
use super::{ScopedShellOutput, ShellRunConfig, ShellRunError, apply_env_overlay, sandbox_command};
use astra_core::ErrorKind;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::io::{self, Read};
use std::os::windows::{
    ffi::OsStringExt,
    io::{AsRawHandle, FromRawHandle, OwnedHandle},
    process::CommandExt,
};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};
use windows_sys::Win32::{
    Foundation::{ERROR_ALREADY_EXISTS, GetLastError, INVALID_HANDLE_VALUE},
    System::{
        Diagnostics::ToolHelp::*, JobObjects::*, SystemInformation::GetSystemDirectoryW,
        Threading::*,
    },
};

fn unavailable(e: impl std::fmt::Display) -> ShellRunError {
    ShellRunError::new(format!("PowerShell launch failed: {e}"))
}

// Use one conservative cross-session lease. A second Astra cannot run
// commands concurrently even through a different spelling of the same path.
fn reserve() -> Result<OwnedHandle, ShellRunError> {
    let name: Vec<u16> = "Global\\Astra.PowerShell.Foreground.v1\0"
        .encode_utf16()
        .collect();
    // SAFETY: NUL-terminated name, default non-inheritable security attributes.
    unsafe {
        let handle = CreateEventW(std::ptr::null(), 1, 0, name.as_ptr());
        if handle == 0 {
            return Err(unavailable(io::Error::last_os_error()));
        }
        let exists = GetLastError() == ERROR_ALREADY_EXISTS;
        let lease = OwnedHandle::from_raw_handle(handle as _);
        if exists {
            return Err(unavailable(
                "another foreground PowerShell command is active",
            ));
        }
        Ok(lease)
    }
}

fn new_job() -> io::Result<OwnedHandle> {
    // SAFETY: the handle is owned exactly once and the buffer matches the
    // information class and remains live through SetInformationJobObject.
    unsafe {
        let handle = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if handle == 0 {
            return Err(io::Error::last_os_error());
        }
        let job = OwnedHandle::from_raw_handle(handle as _);
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if SetInformationJobObject(
            handle,
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of_val(&limits) as u32,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }
}

fn start(job: &OwnedHandle, child: &Child) -> io::Result<()> {
    // SAFETY: child is still suspended. Its primary thread is the only
    // thread at creation. Validate ownership again after opening the handle.
    unsafe {
        if AssignProcessToJobObject(job.as_raw_handle() as _, child.as_raw_handle() as _) == 0 {
            return Err(io::Error::last_os_error());
        }
        let snap = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
        if snap == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        let _snapshot = OwnedHandle::from_raw_handle(snap as _);
        let mut entry: THREADENTRY32 = std::mem::zeroed();
        entry.dwSize = size_of_val(&entry) as u32;
        let mut more = Thread32First(snap, &mut entry);
        while more != 0 {
            if entry.th32OwnerProcessID == child.id() {
                let thread = OpenThread(
                    THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION,
                    0,
                    entry.th32ThreadID,
                );
                if thread == 0 {
                    return Err(io::Error::last_os_error());
                }
                let _thread = OwnedHandle::from_raw_handle(thread as _);
                if GetProcessIdOfThread(thread) != child.id() || ResumeThread(thread) != 1 {
                    return Err(io::Error::other("failed to resume owned PowerShell thread"));
                }
                return Ok(());
            }
            more = Thread32Next(snap, &mut entry);
        }
        Err(io::Error::other("PowerShell primary thread not found"))
    }
}

fn capture(mut pipe: impl Read) -> io::Result<Vec<u8>> {
    // Keep draining after reaching the preview limit, including stderr.
    const LIMIT: u64 = 2 * 1024 * 1024;
    let mut buf = Vec::new();
    pipe.by_ref().take(LIMIT).read_to_end(&mut buf)?;
    if io::copy(&mut pipe, &mut io::sink())? > 0 {
        buf.extend_from_slice(b"\n[output truncated]\n");
    }
    Ok(buf)
}

pub(super) fn run(
    config: ShellRunConfig,
    admission: Option<Instant>,
    deadline: Instant,
) -> Result<ScopedShellOutput, ShellRunError> {
    let _lease = reserve()?;
    let job = new_job().map_err(unavailable)?;
    let mut dir = [0u16; 32768];
    // SAFETY: writable buffer of the stated length.
    let len = unsafe { GetSystemDirectoryW(dir.as_mut_ptr(), dir.len() as u32) } as usize;
    if len == 0 || len >= dir.len() {
        return Err(unavailable("cannot resolve Windows system directory"));
    }
    let exe = std::path::PathBuf::from(std::ffi::OsString::from_wide(&dir[..len]))
        .join(r"WindowsPowerShell\v1.0\powershell.exe");
    let script = format!(
        "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)\n$OutputEncoding = [Console]::OutputEncoding\n{}",
        config.command
    );
    let bytes: Vec<_> = script.encode_utf16().flat_map(u16::to_le_bytes).collect();
    let mut cmd = Command::new(exe);
    cmd.args([
        "-NoLogo",
        "-NoProfile",
        "-NonInteractive",
        "-EncodedCommand",
    ])
    .arg(STANDARD.encode(bytes))
    .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW)
    .current_dir(&config.effective_project_root)
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    apply_env_overlay(&mut cmd);
    if let Some(policy) = &config.sandbox_policy {
        sandbox_command(policy, &mut cmd).map_err(unavailable)?;
    }
    // Windows uses a case-insensitive environment (often "Path"). The
    // Unix fallback PATH must never replace the permitted native search path.
    if let Some(path) = std::env::var_os("PATH")
        && config
            .sandbox_policy
            .as_ref()
            .is_some_and(|p| p.is_env_allowed("PATH"))
    {
        cmd.env("PATH", path);
    }
    let cancelled = || {
        config
            .cancel_token
            .as_ref()
            .is_some_and(|t| t.is_cancelled())
    };
    if astra_tools::dispatch_deadline_result(admission, false).is_some()
        || Instant::now() >= deadline
        || cancelled()
    {
        return Err(unavailable(
            "deadline expired or command cancelled before launch",
        ));
    }
    let mut child = cmd.spawn().map_err(unavailable)?;
    if let Err(e) = start(&job, &child) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(unavailable(e));
    }
    let unknown = |message: String| {
        ShellRunError::after_process_started(message, ErrorKind::ToolOutcomeUnknown, None)
    };
    std::thread::scope(|scope| {
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let out = scope.spawn(move || capture(stdout));
        let err = scope.spawn(move || capture(stderr));
        let result = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Err(e) => break Err(unknown(e.to_string())),
                Ok(None) => {}
            }
            if cancelled() || Instant::now() >= deadline {
                let (message, kind) = if cancelled() {
                    ("PowerShell cancelled", ErrorKind::Cancelled)
                } else {
                    ("PowerShell timed out", ErrorKind::ToolTimeout)
                };
                break Err(ShellRunError::after_process_started(message, kind, None));
            }
            std::thread::sleep(Duration::from_millis(15));
        };
        // Kill any remaining descendants before joining the readers: inherited
        // pipe handles otherwise keep both threads alive after the leader exits.
        drop(job);
        let _ = child.wait();
        let status = result?;
        let collect = |reader: std::thread::ScopedJoinHandle<'_, io::Result<Vec<u8>>>| {
            reader
                .join()
                .map_err(|_| unknown("capture worker failed".into()))?
                .map_err(|e| unknown(e.to_string()))
        };
        Ok(ScopedShellOutput {
            output: Output {
                status,
                stdout: collect(out)?,
                stderr: collect(err)?,
            },
            scope_ownership: None,
            descendants_terminated: false,
        })
    })
}
