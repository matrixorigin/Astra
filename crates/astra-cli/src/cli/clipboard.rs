//! Local clipboard process boundary for CLI commands and the TUI.

#[cfg(windows)]
pub(crate) fn windows_clipboard_text() -> Option<String> {
    use std::ffi::c_void;
    const CF_UNICODETEXT: u32 = 13;
    #[link(name = "user32")]
    unsafe extern "system" {
        fn OpenClipboard(owner: *mut c_void) -> i32;
        fn CloseClipboard() -> i32;
        fn GetClipboardData(format: u32) -> *mut c_void;
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalLock(handle: *mut c_void) -> *const u16;
        fn GlobalUnlock(handle: *mut c_void) -> i32;
        fn GlobalSize(handle: *mut c_void) -> usize;
    }
    // CF_UNICODETEXT is a NUL-terminated UTF-16 HGLOBAL owned by Windows.
    // Copy it while locked, bounding the scan by the allocation size.
    unsafe {
        if OpenClipboard(std::ptr::null_mut()) == 0 {
            return None;
        }
        let handle = GetClipboardData(CF_UNICODETEXT);
        let mut text = None;
        if !handle.is_null() {
            let ptr = GlobalLock(handle);
            if !ptr.is_null() {
                let units = GlobalSize(handle) / size_of::<u16>();
                if let Some(len) = (0..units).find(|&i| *ptr.add(i) == 0)
                    && len > 0
                {
                    text = Some(String::from_utf16_lossy(std::slice::from_raw_parts(
                        ptr, len,
                    )));
                }
                GlobalUnlock(handle);
            }
        }
        CloseClipboard();
        text.map(|value| value.replace("\r\n", "\n"))
    }
}

use std::{
    io::Write,
    process::{Command as SysCommand, Stdio},
};

fn present(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|value| !value.is_empty())
}

fn clipboard_commands() -> Vec<(&'static str, &'static [&'static str])> {
    let mut commands: Vec<(&str, &[&str])> = Vec::new();
    if present("WAYLAND_DISPLAY") || present("WAYLAND_SOCKET") {
        commands.push(("wl-copy", &[]));
    }
    if present("DISPLAY") {
        commands.push(("xclip", &["-selection", "clipboard"]));
        commands.push(("xsel", &["--clipboard", "--input"]));
    }
    if cfg!(target_os = "macos") {
        commands.push(("pbcopy", &[]));
    }
    commands
}

pub(crate) fn copy_to_clipboard(text: &str) -> Result<(), String> {
    let mut attempts = Vec::new();
    for (cmd, args) in clipboard_commands() {
        let mut child = match SysCommand::new(cmd)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            Ok(child) => child,
            Err(error) => {
                attempts.push(format!("{cmd}: failed to start: {error}"));
                continue;
            }
        };
        match child.stdin.take() {
            Some(mut stdin) => {
                if let Err(error) = stdin.write_all(text.as_bytes()) {
                    attempts.push(format!("{cmd}: failed to write clipboard payload: {error}"));
                    if let Err(wait_error) = child.wait() {
                        attempts.push(format!(
                            "{cmd}: failed to reap after write error: {wait_error}"
                        ));
                    }
                    continue;
                }
            }
            None => {
                attempts.push(format!("{cmd}: stdin pipe was unavailable"));
                if let Err(wait_error) = child.wait() {
                    attempts.push(format!(
                        "{cmd}: failed to reap after missing stdin: {wait_error}"
                    ));
                }
                continue;
            }
        }
        match child.wait() {
            Ok(status) if status.success() => return Ok(()),
            Ok(status) => attempts.push(format!("{cmd}: exited with status {status}")),
            Err(error) => attempts.push(format!("{cmd}: failed to wait for process: {error}")),
        }
    }
    if attempts.is_empty() {
        return Err("No desktop clipboard is available.".into());
    }
    Err(format!("clipboard unavailable ({})", attempts.join("; ")))
}

const CLIPBOARD_ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// A terminal request must be emitted between frames by the TUI. It has
/// no acknowledgement and must never be logged or rendered in the transcript.
pub(crate) enum ClipboardDelivery {
    Native,
    Terminal(String),
}

impl std::fmt::Debug for ClipboardDelivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Native => "Native",
            Self::Terminal(_) => "Terminal",
        })
    }
}

const OSC52_MAX_BYTES: usize = 100_000;

fn terminal_copy(text: &str, tmux: bool, screen: bool) -> Result<ClipboardDelivery, String> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    if text.len() > OSC52_MAX_BYTES {
        return Err(
            "Too much text for terminal copy. Select fewer lines or use /session export.".into(),
        );
    }
    let encoded = STANDARD.encode(text);
    let osc = format!("\x1b]52;c;{encoded}\x07");
    let sequence = if tmux {
        format!("\x1bPtmux;\x1b{osc}\x1b\\")
    } else if screen {
        // GNU Screen limits the size of individual DCS passthroughs.
        let mut wrapped = String::new();
        for start in (0..osc.len()).step_by(252) {
            wrapped.push_str("\x1bP");
            wrapped.push_str(&osc[start..(start + 252).min(osc.len())]);
            wrapped.push_str("\x1b\\");
        }
        wrapped
    } else {
        osc
    };
    Ok(ClipboardDelivery::Terminal(sequence))
}

/// Only an explicit TUI copy action can request OSC 52. The noninteractive
/// CLI keeps its native-only clipboard contract.
pub(crate) async fn copy_to_clipboard_async(text: String) -> Result<ClipboardDelivery, String> {
    use std::io::IsTerminal;

    if text.is_empty() {
        return Err("Nothing to copy.".into());
    }
    // Remote desktops can have a working clipboard on the wrong machine.
    // Address the interactive SSH client even if the host has a display.
    if !present("SSH_CONNECTION") && !present("SSH_TTY") {
        for (command, args) in clipboard_commands() {
            match run_clipboard_candidate(command, args, &text, CLIPBOARD_ATTEMPT_TIMEOUT).await {
                Ok(()) => return Ok(ClipboardDelivery::Native),
                Err(error) => tracing::debug!(command, %error, "clipboard helper unavailable"),
            }
        }
    }
    if !std::io::stdout().is_terminal() || std::env::var("TERM").as_deref() == Ok("dumb") {
        return Err("No clipboard available. Use wl-copy on Wayland or xclip/xsel on X11.".into());
    }
    terminal_copy(&text, present("TMUX"), present("STY"))
}

async fn run_clipboard_candidate(
    command: &str,
    args: &[&str],
    text: &str,
    timeout: std::time::Duration,
) -> Result<(), String> {
    use tokio::io::AsyncWriteExt;

    let mut child = tokio::process::Command::new(command)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("failed to start: {error}"))?;

    let attempt = async {
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| "stdin pipe was unavailable".to_string())?;
        stdin
            .write_all(text.as_bytes())
            .await
            .map_err(|error| format!("failed to write payload: {error}"))?;
        stdin
            .shutdown()
            .await
            .map_err(|error| format!("failed to close payload: {error}"))?;
        drop(stdin);
        child
            .wait()
            .await
            .map_err(|error| format!("failed to wait: {error}"))
    };

    match tokio::time::timeout(timeout, attempt).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(status)) => Err(format!("exited with status {status}")),
        Ok(Err(error)) => Err(error),
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(format!("timed out after {}ms", timeout.as_millis()))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClipboardImage {
    pub(crate) mime: &'static str,
    pub(crate) bytes: Vec<u8>,
}

#[derive(Clone, Copy)]
enum ClipboardOutputKind {
    Raw,
    MacOsHex,
    Base64,
}

struct ClipboardImageCommand {
    program: &'static str,
    args: Vec<&'static str>,
    output_kind: ClipboardOutputKind,
}

/// Read one image without blocking the caller's event loop. Every helper has
/// bounded stdout and a hard deadline, and is killed/reaped on every early
/// return that can leave a live child behind.
pub(crate) async fn read_clipboard_image_async() -> Result<ClipboardImage, String> {
    let max_image_bytes = astra_services::image_input::max_image_bytes()?
        .min(astra_services::image_input::MAX_MESSAGE_IMAGE_BYTES);
    let max_output_bytes = max_image_bytes.saturating_mul(2).saturating_add(64 * 1024);
    read_image_candidates(clipboard_image_commands(), max_output_bytes).await
}

pub(crate) async fn read_pasted_image_file(
    path: &std::path::Path,
) -> Result<ClipboardImage, String> {
    use tokio::io::AsyncReadExt;

    let limit = astra_services::image_input::max_image_bytes()?
        .min(astra_services::image_input::MAX_MESSAGE_IMAGE_BYTES);
    let unreadable =
        "Could not open the pasted image. Check that the file is available on this machine.";
    let metadata = tokio::fs::metadata(path).await.map_err(|_| unreadable)?;
    if !metadata.is_file() {
        return Err("The pasted image path must refer to a regular file.".into());
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    // A path can be replaced after the initial metadata check. In particular,
    // opening a FIFO must not wait for a writer before we can reject it.
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let file = options.open(path).await.map_err(|_| unreadable)?;
    if !file.metadata().await.map_err(|_| unreadable)?.is_file() {
        return Err("The pasted image path must refer to a regular file.".into());
    }

    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| "Could not read the pasted image file.")?;
    decode_supported_image_with_limit(bytes, limit)
}

async fn read_image_candidates(
    candidates: Vec<ClipboardImageCommand>,
    max_output_bytes: usize,
) -> Result<ClipboardImage, String> {
    if candidates.is_empty() {
        return Err("Clipboard image reading is unsupported on this platform.".into());
    }
    for candidate in candidates {
        let Some(output) = run_clipboard_output_candidate(
            candidate.program,
            &candidate.args,
            CLIPBOARD_ATTEMPT_TIMEOUT,
            max_output_bytes,
        )
        .await?
        else {
            continue;
        };
        // Once a helper delivered bytes, a failed validation belongs to
        // this paste. Never silently substitute another clipboard payload.
        return match candidate.output_kind {
            ClipboardOutputKind::Raw => decode_supported_image(output),
            ClipboardOutputKind::MacOsHex => parse_macos_image_output(&output),
            ClipboardOutputKind::Base64 => parse_base64_image_output(&output),
        };
    }
    Err("No supported clipboard image found. Copy a PNG, JPEG, WebP or GIF and try again.".into())
}

#[cfg(target_os = "macos")]
fn clipboard_image_commands() -> Vec<ClipboardImageCommand> {
    // AppleScript returns `«data PNGf<hex>»`; decoding that output avoids a
    // pngpaste dependency and keeps the image in the bounded stdout stream.
    const SCRIPT: &str = r#"on clipboardImage()
    try
        return the clipboard as «class PNGf»
    end try
    try
        return the clipboard as «class JPEG»
    end try
    try
        return the clipboard as «class GIFf»
    end try
    try
        return the clipboard as «class WEBP»
    end try
    error "clipboard does not contain a supported image"
end clipboardImage
return clipboardImage()"#;
    vec![ClipboardImageCommand {
        program: "osascript",
        args: vec!["-e", SCRIPT],
        output_kind: ClipboardOutputKind::MacOsHex,
    }]
}

#[cfg(target_os = "linux")]
fn clipboard_image_commands() -> Vec<ClipboardImageCommand> {
    linux_image_commands(std::env::var_os("WAYLAND_DISPLAY").is_some_and(|value| !value.is_empty()))
}

#[cfg(target_os = "linux")]
fn linux_image_commands(wayland: bool) -> Vec<ClipboardImageCommand> {
    // XWayland may hold a different selection. Only negotiate formats
    // within the desktop clipboard selected for this paste.
    ["image/png", "image/jpeg", "image/webp", "image/gif"]
        .into_iter()
        .map(|mime| ClipboardImageCommand {
            program: if wayland { "wl-paste" } else { "xclip" },
            args: if wayland {
                vec!["--no-newline", "--type", mime]
            } else {
                vec!["-selection", "clipboard", "-t", mime, "-o"]
            },
            output_kind: ClipboardOutputKind::Raw,
        })
        .collect()
}

#[cfg(target_os = "windows")]
fn clipboard_image_commands() -> Vec<ClipboardImageCommand> {
    const SCRIPT: &str = "Add-Type -AssemblyName System.Windows.Forms; Add-Type -AssemblyName System.Drawing; $image = [System.Windows.Forms.Clipboard]::GetImage(); if ($null -eq $image) { exit 2 }; $stream = New-Object System.IO.MemoryStream; $image.Save($stream, [System.Drawing.Imaging.ImageFormat]::Png); [Console]::Out.Write([Convert]::ToBase64String($stream.ToArray())); $stream.Dispose(); $image.Dispose()";
    ["pwsh", "powershell"]
        .into_iter()
        .map(|program| ClipboardImageCommand {
            program,
            args: vec!["-NoProfile", "-NonInteractive", "-Command", SCRIPT],
            output_kind: ClipboardOutputKind::Base64,
        })
        .collect()
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
fn clipboard_image_commands() -> Vec<ClipboardImageCommand> {
    Vec::new()
}

async fn run_clipboard_output_candidate(
    command: &str,
    args: &[&str],
    timeout: std::time::Duration,
    max_output: usize,
) -> Result<Option<Vec<u8>>, String> {
    use tokio::io::AsyncReadExt;

    let mut child = match tokio::process::Command::new(command)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
    {
        Ok(child) => child,
        #[cfg(target_os = "windows")]
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && command == "pwsh" => {
            return Ok(None);
        }
        Err(error) => return Err(format!("Could not start {command}: {error}")),
    };

    let attempt = async {
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| "stdout pipe was unavailable".to_string())?;
        let mut output = Vec::new();
        let mut buffer = [0_u8; 16 * 1024];
        loop {
            let read = stdout
                .read(&mut buffer)
                .await
                .map_err(|error| format!("failed to read stdout: {error}"))?;
            if read == 0 {
                break;
            }
            if output.len().saturating_add(read) > max_output {
                return Err(astra_services::image_input::MESSAGE_IMAGE_LIMIT_NOTICE.into());
            }
            output.extend_from_slice(&buffer[..read]);
        }
        let status = child
            .wait()
            .await
            .map_err(|error| format!("failed to wait: {error}"))?;
        if output.is_empty() {
            Ok(None)
        } else if status.success() {
            Ok(Some(output))
        } else {
            Err(format!(
                "{command} could not read the complete clipboard image ({status})."
            ))
        }
    };

    match tokio::time::timeout(timeout, attempt).await {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(error)) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(error)
        }
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(format!(
                "Reading the clipboard with {command} timed out. Try pasting again."
            ))
        }
    }
}

fn parse_macos_image_output(output: &[u8]) -> Result<ClipboardImage, String> {
    let text = std::str::from_utf8(output)
        .map_err(|_| "osascript returned non-UTF-8 image data".to_string())?;
    let data = text
        .trim()
        .strip_prefix("«data ")
        .and_then(|data| data.strip_suffix('»'))
        .and_then(|data| data.split_at_checked(4))
        .filter(|(kind, _)| kind.is_ascii())
        .map(|(_, data)| data)
        .ok_or_else(|| "osascript did not return image data".to_string())?;
    let mut hex = data.bytes().filter(|byte| !byte.is_ascii_whitespace());
    let mut bytes = Vec::with_capacity(data.len() / 2);
    while let Some(high) = hex.next() {
        let low = hex
            .next()
            .ok_or("osascript returned truncated hexadecimal image data")?;
        bytes.push((hex_nibble(high)? << 4) | hex_nibble(low)?);
    }
    decode_supported_image(bytes)
}

fn hex_nibble(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("osascript returned invalid hexadecimal image data".to_string()),
    }
}

fn parse_base64_image_output(output: &[u8]) -> Result<ClipboardImage, String> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let encoded: Vec<u8> = output
        .iter()
        .copied()
        .filter(|byte| !byte.is_ascii_whitespace())
        .collect();
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|error| format!("invalid base64 image data: {error}"))?;
    decode_supported_image(bytes)
}

fn decode_supported_image(bytes: Vec<u8>) -> Result<ClipboardImage, String> {
    decode_supported_image_with_limit(bytes, astra_services::image_input::max_image_bytes()?)
}

fn decode_supported_image_with_limit(
    bytes: Vec<u8>,
    max_image_bytes: usize,
) -> Result<ClipboardImage, String> {
    if bytes.len() > max_image_bytes {
        return Err(format!(
            "image is {} bytes; maximum is {max_image_bytes} bytes",
            bytes.len()
        ));
    }
    let mime = astra_services::image_input::detect_image_mime(&bytes)
        .ok_or_else(|| "Image data is not a PNG, JPEG, WebP, or GIF image.".to_string())?;
    Ok(ClipboardImage { mime, bytes })
}

#[cfg(test)]
mod tests {
    use super::{
        decode_supported_image, decode_supported_image_with_limit, parse_base64_image_output,
        parse_macos_image_output, run_clipboard_candidate, run_clipboard_output_candidate,
    };

    #[tokio::test]
    async fn pasted_image_rejects_directories_and_mislabeled_files() {
        let workspace = tempfile::tempdir().unwrap();
        let directory = workspace.path().join("folder.png");
        let text = workspace.path().join("notes.png");
        std::fs::create_dir(&directory).unwrap();
        std::fs::write(&text, b"notes").unwrap();

        let directory_error = super::read_pasted_image_file(&directory).await.unwrap_err();
        assert!(directory_error.contains("regular file"));
        let text_error = super::read_pasted_image_file(&text).await.unwrap_err();
        assert!(text_error.contains("not a PNG"));
    }

    #[test]
    fn terminal_copy_encodes_text_and_keeps_payloads_out_of_diagnostics() {
        use super::{ClipboardDelivery, OSC52_MAX_BYTES, terminal_copy};
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let text = "终端\n\x1b]52;c;injection\x07🛠".repeat(24);
        let encoded = STANDARD.encode(&text);
        let direct = format!("\x1b]52;c;{encoded}\x07");
        for (tmux, screen) in [(false, false), (true, false), (false, true)] {
            let delivery = terminal_copy(&text, tmux, screen).unwrap();
            assert!(!format!("{delivery:?}").contains(&encoded));
            let ClipboardDelivery::Terminal(sequence) = delivery else {
                panic!("expected OSC 52")
            };
            if tmux {
                assert_eq!(sequence, format!("\x1bPtmux;\x1b{direct}\x1b\\"));
            } else if screen {
                assert_eq!(sequence.replace("\x1bP", "").replace("\x1b\\", ""), direct);
                assert!(sequence.split("\x1b\\").all(|part| part.len() <= 254));
            } else {
                assert_eq!(sequence, direct);
            }
        }
        assert!(terminal_copy(&"x".repeat(OSC52_MAX_BYTES), false, false).is_ok());
        assert!(terminal_copy(&"x".repeat(OSC52_MAX_BYTES + 1), false, false).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn clipboard_candidate_has_a_hard_process_deadline() {
        let started = std::time::Instant::now();
        let result = run_clipboard_candidate(
            "sh",
            &["-c", "exec sleep 30"],
            "payload",
            std::time::Duration::from_millis(20),
        )
        .await;

        assert!(result.is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn clipboard_candidate_streams_payload_and_reaps_success() {
        run_clipboard_candidate(
            "sh",
            &["-c", "cat >/dev/null"],
            "payload",
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
    }

    #[test]
    fn parses_macos_hex_and_windows_base64_image_output() {
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        const PNG_HEX: &str = "89504E470D0A1A0A";
        let mac = parse_macos_image_output(format!("«data PNGf{PNG_HEX}»\n").as_bytes())
            .expect("macOS image");
        assert_eq!(mac.mime, "image/png");
        assert_eq!(mac.bytes, b"\x89PNG\r\n\x1a\n");

        for invalid in [
            "«data ",
            "«data P»",
            "«data PNG中»",
            "«data PNGf1»",
            "«data PNGf89504E470D0A1A0A",
        ] {
            assert!(
                parse_macos_image_output(invalid.as_bytes()).is_err(),
                "{invalid}"
            );
        }

        let windows = parse_base64_image_output(
            format!("{}\r\n", STANDARD.encode(b"\x89PNG\r\n\x1a\n")).as_bytes(),
        )
        .expect("Windows image");
        assert_eq!(windows, mac);
    }

    #[test]
    fn recognizes_all_supported_image_formats() {
        for (bytes, mime) in [
            (&b"\x89PNG\r\n\x1a\n"[..], "image/png"),
            (&b"\xff\xd8\xff\xe0"[..], "image/jpeg"),
            (&b"RIFF\x04\x00\x00\x00WEBP"[..], "image/webp"),
            (&b"GIF89a"[..], "image/gif"),
        ] {
            assert_eq!(decode_supported_image(bytes.to_vec()).unwrap().mime, mime);
        }
        assert!(decode_supported_image(b"plain text".to_vec()).is_err());
    }

    #[test]
    fn decoded_image_size_limit_is_exact() {
        const TEST_LIMIT: usize = 1024;

        let mut at_limit = b"\x89PNG\r\n\x1a\n".to_vec();
        at_limit.resize(TEST_LIMIT, 0);
        assert!(decode_supported_image_with_limit(at_limit, TEST_LIMIT).is_ok());

        let mut over_limit = b"\x89PNG\r\n\x1a\n".to_vec();
        over_limit.resize(TEST_LIMIT + 1, 0);
        let error = decode_supported_image_with_limit(over_limit, TEST_LIMIT).unwrap_err();
        assert!(error.contains("maximum"), "{error}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn clipboard_formats_stay_on_one_desktop() {
        for (wayland, program) in [(true, "wl-paste"), (false, "xclip")] {
            let candidates = super::linux_image_commands(wayland);
            assert_eq!(candidates.len(), 4);
            assert!(
                candidates
                    .iter()
                    .all(|candidate| candidate.program == program)
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn only_a_missing_format_allows_another_clipboard_read() {
        let read = |first| {
            super::read_image_candidates(
                [first, "printf GIF89a"]
                    .map(|script| super::ClipboardImageCommand {
                        program: "sh",
                        args: vec!["-c", script],
                        output_kind: super::ClipboardOutputKind::Raw,
                    })
                    .into(),
                8,
            )
        };
        assert_eq!(read("exit 1").await.unwrap().mime, "image/gif");
        assert!(read("printf bad").await.is_err());
        assert_eq!(
            read("printf 123456789").await.unwrap_err(),
            astra_services::image_input::MESSAGE_IMAGE_LIMIT_NOTICE
        );
        assert!(read("printf GIF89a && exit 1").await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_candidate_enforces_stdout_limit_and_process_deadline() {
        let limited = run_clipboard_output_candidate(
            "sh",
            &["-c", "printf 12345"],
            std::time::Duration::from_secs(1),
            4,
        )
        .await;
        assert_eq!(
            limited.unwrap_err(),
            astra_services::image_input::MESSAGE_IMAGE_LIMIT_NOTICE
        );

        let started = std::time::Instant::now();
        let timed_out = run_clipboard_output_candidate(
            "sh",
            &["-c", "exec sleep 30"],
            std::time::Duration::from_millis(20),
            1024,
        )
        .await;
        assert!(timed_out.unwrap_err().contains("timed out"));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
    }
}
