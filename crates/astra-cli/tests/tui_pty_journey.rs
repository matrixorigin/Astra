#![cfg(unix)]

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::OnceLock;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nix::pty::{Winsize, openpty};

const CPR_REQUEST: &[u8] = b"\x1b[6n";
const DA1_REQUEST: &[u8] = b"\x1b[c";
const DA1_RESPONSE_WITHOUT_SIXEL: &[u8] = b"\x1b[?1;2c";
// Full-workspace nextest runs contend for CPU and linker I/O even though each
// PTY and mock server is isolated. Keep UI transitions bounded, but do not use
// a sub-suite timing assumption as the product contract.
const UI_TRANSITION_TIMEOUT: Duration = Duration::from_secs(10);
const LIVE_API_URL_ENV: &str = "ASTRA_TUI_LIVE_API_URL";
const LIVE_MODEL_ENV: &str = "ASTRA_TUI_LIVE_MODEL";
const LIVE_MEMBER_MODEL_ENV: &str = "ASTRA_TUI_LIVE_MEMBER_MODEL";
const LIVE_ACCESS_TOKEN_ENV: &str = "ASTRA_TUI_LIVE_ACCESS_TOKEN";

/// A PTY journey owns a controlling terminal and flips the child into raw
/// mode. Keep those process-level terminal journeys serial even though their
/// homes and mock servers are isolated; parallel unit tests remain unaffected.
fn pty_journey_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// A real pseudoterminal around the shipped `astra` binary.
///
/// The harness answers the two terminal capability queries used before the
/// async input reader starts. Everything after that is driven as bytes through
/// the same TTY boundary a user has; no product-only test command or alternate
/// event loop is involved.
struct PtyAstra {
    child: Child,
    writer: File,
    output_rx: Receiver<Vec<u8>>,
    reader: Option<JoinHandle<()>>,
    output: Vec<u8>,
    screen: vt100::Parser,
    cpr_replies: usize,
    da1_replies: usize,
}

impl PtyAstra {
    fn seed_standalone_profile(home: &std::path::Path) {
        // The gateway supplies the bearer, but interactive startup also needs
        // an explicit account identity for this standalone profile.
        astra_credentials::CredentialStore::with_path(home.join(".astra/credentials.json"))
            .mutate(|credentials| {
                credentials
                    .profiles
                    .entry("pty-journey".into())
                    .or_insert_with(|| astra_credentials::Profile {
                        account_id: Some("pty-owner".into()),
                        ..Default::default()
                    });
            })
            .expect("seed standalone PTY profile");
    }

    fn spawn(home: &std::path::Path, api_url: &str) -> Self {
        Self::seed_standalone_profile(home);
        Self::spawn_with_config(home, api_url, "mock-model", "pty-journey-token", &[])
    }

    fn spawn_with_config(
        home: &std::path::Path,
        api_url: &str,
        model: &str,
        access_token: &str,
        launch_args: &[&str],
    ) -> Self {
        let mut args = launch_args.to_vec();
        args.extend(["--model", model]);
        Self::spawn_with_args(home, api_url, access_token, &args)
    }

    fn spawn_with_args(
        home: &std::path::Path,
        api_url: &str,
        access_token: &str,
        launch_args: &[&str],
    ) -> Self {
        Self::spawn_with_env(home, api_url, access_token, launch_args, &[])
    }

    fn spawn_with_env(
        home: &std::path::Path,
        api_url: &str,
        access_token: &str,
        launch_args: &[&str],
        extra_env: &[(&str, &std::ffi::OsStr)],
    ) -> Self {
        let size = Winsize {
            ws_row: 30,
            ws_col: 100,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let pty = openpty(Some(&size), None).expect("open pseudoterminal");
        let master = File::from(pty.master);
        let slave = File::from(pty.slave);
        let stdin = slave.try_clone().expect("clone PTY slave for stdin");
        let stdout = slave.try_clone().expect("clone PTY slave for stdout");

        let mut child = Command::new(env!("CARGO_BIN_EXE_astra"));
        child
            .args(launch_args)
            .args([
                "--api-url",
                api_url,
                "--profile",
                "pty-journey",
                "--no-instructions",
                "interactive",
            ])
            .current_dir(home)
            .env("HOME", home)
            .env("ASTRA_LOCAL_STATE_ROOT", home.join(".astra"))
            .env("XDG_CONFIG_HOME", home.join(".config"))
            .env("XDG_CACHE_HOME", home.join(".cache"))
            .env("XDG_DATA_HOME", home.join(".local/share"))
            // This is the documented gateway hand-off contract. It bypasses
            // interactive login validation but keeps normal request auth and
            // the full chat turn path intact.
            .env("ASTRA_ACCESS_TOKEN", access_token)
            .env("ASTRA_API_URL", api_url)
            .env("TERM", "xterm-256color")
            .env_remove("ASTRA_CLI_CREDENTIALS_DIR")
            .env_remove("STY")
            .env_remove("SSH_CONNECTION")
            .env_remove("SSH_TTY")
            .env_remove("WAYLAND_SOCKET")
            .env_remove("TMUX")
            .env_remove("ZELLIJ_SESSION_NAME")
            .envs(extra_env.iter().copied())
            .stdin(Stdio::from(stdin))
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(slave));
        // Connecting stdio to a PTY is not sufficient: crossterm reads from
        // the process controlling terminal. Start a fresh session and attach
        // fd 0 (already redirected to the slave) before exec.
        unsafe {
            child.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY as libc::c_ulong, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = child.spawn().expect("spawn Astra in PTY");

        let writer = master.try_clone().expect("clone PTY master for input");
        let (output_tx, output_rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut reader = master;
            let mut chunk = [0_u8; 8 * 1024];
            loop {
                match reader.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) if output_tx.send(chunk[..read].to_vec()).is_err() => break,
                    Ok(_) => {}
                }
            }
        });

        Self {
            child,
            writer,
            output_rx,
            reader: Some(reader),
            output: Vec::new(),
            screen: vt100::Parser::new(size.ws_row, size.ws_col, 0),
            cpr_replies: 0,
            da1_replies: 0,
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).expect("write PTY input");
        self.writer.flush().expect("flush PTY input");
    }

    fn resize(&mut self, rows: u16, cols: u16) {
        let size = Winsize {
            ws_row: rows,
            ws_col: cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let result = unsafe { libc::ioctl(self.writer.as_raw_fd(), libc::TIOCSWINSZ, &size) };
        assert_eq!(result, 0, "resize the controlling terminal");
        self.screen.screen_mut().set_size(rows, cols);
    }

    fn paste_and_submit(&mut self, text: &str) {
        // The journey is injecting a whole message, not simulating a human
        // typing one character at a time. Use the terminal's bracketed-paste
        // protocol so the application receives the same typed event as a
        // real terminal paste. Raw bulk bytes intentionally exercise the
        // fallback paste-burst detector, where Enter is briefly interpreted
        // as a pasted newline rather than a submit gesture.
        self.write(b"\x1b[200~");
        self.write(text.as_bytes());
        self.write(b"\x1b[201~");
        // Terminal input is ordered. Submit after the paste terminator and let
        // callers wait for the actual effect, not its possibly folded rendering.
        self.write(b"\r");
    }

    fn select_completed_conversation(&mut self, name: &str) {
        self.write(&[0x07]);
        self.wait_for("H ", UI_TRANSITION_TIMEOUT);
        if !self.current_screen().contains("H active only") {
            self.wait_for("H history", UI_TRANSITION_TIMEOUT);
            self.write(b"h");
        }
        let row = format!(". {name}");
        self.wait_for(&row, UI_TRANSITION_TIMEOUT);
        let choice = self
            .current_screen()
            .lines()
            .find_map(|line| {
                let (prefix, _) = line.split_once(&row)?;
                prefix.split_whitespace().last()?.parse::<usize>().ok()
            })
            .expect("conversation is selectable in the picker");
        self.write(choice.to_string().as_bytes());
        let selected_row = format!(" {choice}. {name}");
        self.wait_for_screen(&selected_row, UI_TRANSITION_TIMEOUT, |screen| {
            screen
                .lines()
                .any(|line| panel_row(line).starts_with('›') && line.contains(&selected_row))
        });
        self.write(b"\r");
    }

    fn select_conversation_run(&mut self, run_id: &str, ordinal: u8, control: Option<&str>) {
        assert!((1..=9).contains(&ordinal));
        // Select by the resolved run identity below the run list.
        let identity = run_id.chars().take(17).collect::<String>();
        let selected = |screen: &str| {
            let lines: Vec<_> = screen.lines().collect();
            let header = lines.iter().rposition(|line| {
                let line = panel_row(line);
                line.starts_with("Conversations") || line.starts_with("Agent runs")
            })?;
            lines[header + 1..].iter().rev().find_map(|line| {
                let (prefix, detail) = line.split_once("run ")?;
                if prefix.chars().any(char::is_alphanumeric) {
                    return None;
                }
                let (run, _) = detail.split_once(" · ")?;
                if run.chars().any(char::is_whitespace) {
                    return None; // The identity-unavailable placeholder is not a selection acknowledgement.
                }
                Some(run.to_owned())
            })
        };
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        self.wait_for_screen(
            "conversation picker identity",
            deadline.saturating_duration_since(Instant::now()),
            |screen| selected(screen).is_some(),
        );
        loop {
            if selected(&self.current_screen()).is_some_and(|run| run.starts_with(&identity)) {
                if let Some(control) = control {
                    self.wait_for_screen(
                        "selected conversation control",
                        deadline.saturating_duration_since(Instant::now()),
                        |screen| {
                            selected(screen).is_some_and(|run| run.starts_with(&identity))
                                && screen.contains(control)
                        },
                    );
                }
                return;
            }
            assert!(
                Instant::now() < deadline,
                "fixture missed the selectable member window; not a control pass"
            );
            self.write(&[b'0' + ordinal]);
            let next_key = Instant::now() + Duration::from_millis(25);
            while Instant::now() < next_key {
                self.receive(next_key.saturating_duration_since(Instant::now()));
            }
        }
    }

    fn signal(&self, signal: nix::sys::signal::Signal) {
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(self.child.id() as i32), signal)
            .expect("signal Astra PTY child");
    }

    fn wait_for(&mut self, needle: &str, timeout: Duration) {
        self.wait_for_screen(needle, timeout, |screen| screen.contains(needle));
    }

    fn wait_for_screen(&mut self, needle: &str, timeout: Duration, matches: impl Fn(&str) -> bool) {
        let deadline = Instant::now() + timeout;
        loop {
            if matches(&self.current_screen()) {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll Astra child") {
                panic!(
                    "Astra exited before rendering {needle:?} ({status})\n{}",
                    self.screen_diagnostic()
                );
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {needle:?}\n{}",
                self.screen_diagnostic()
            );
            self.receive(remaining.min(Duration::from_millis(100)));
        }
    }

    fn wait_for_absent(&mut self, needle: &str, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if !self.current_screen().contains(needle) {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll Astra child") {
                panic!(
                    "Astra exited before clearing {needle:?} ({status})\n{}",
                    self.screen_diagnostic()
                );
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {needle:?} to clear\n{}",
                self.screen_diagnostic()
            );
            self.receive(remaining.min(Duration::from_millis(100)));
        }
    }

    // Model separate human keystrokes, not a single unbracketed paste.
    // A PTY read returns on the first paint and cannot delimit an input burst.
    async fn write_distinct_key(&mut self, bytes: &[u8]) {
        tokio::time::sleep(Duration::from_millis(25)).await;
        self.write(bytes);
    }

    async fn drain_input_burst(&mut self) {
        // Drain all frames through the trailing Enter guard, including frames
        // that may have been queued before the last write.
        let end = Instant::now() + Duration::from_millis(150);
        while let Some(remaining) = end.checked_duration_since(Instant::now()) {
            self.receive(remaining);
        }
    }

    fn receive(&mut self, timeout: Duration) {
        match self.output_rx.recv_timeout(timeout) {
            Ok(chunk) => {
                self.screen.process(&chunk);
                self.output.extend_from_slice(&chunk);
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                // PTY EOF/EIO can race process reaping by a few milliseconds.
                // Wait briefly so failures report the real exit status and
                // terminal tail instead of a misleading "still running".
                let deadline = Instant::now() + Duration::from_millis(500);
                loop {
                    if self.child.try_wait().expect("poll Astra child").is_some() {
                        return;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "PTY output closed while Astra was still running\n{}",
                        self.output_tail()
                    );
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
        self.answer_terminal_queries();
    }

    fn answer_terminal_queries(&mut self) {
        let cpr_requests = count_bytes(&self.output, CPR_REQUEST);
        while self.cpr_replies < cpr_requests {
            let (row, col) = self.screen.screen().cursor_position();
            self.write(format!("\x1b[{};{}R", row + 1, col + 1).as_bytes());
            self.cpr_replies += 1;
        }
        let da1_requests = count_bytes(&self.output, DA1_REQUEST);
        while self.da1_replies < da1_requests {
            self.write(DA1_RESPONSE_WITHOUT_SIXEL);
            self.da1_replies += 1;
        }
    }

    fn wait_for_exit(&mut self, timeout: Duration) -> ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll Astra child") {
                self.drain_output_after_exit();
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "Astra did not exit\n{}",
                self.output_tail()
            );
            self.receive(Duration::from_millis(50));
        }
    }

    fn drain_output_after_exit(&mut self) {
        // Once the child has exited, PTY EOF is authoritative. Join the sole
        // reader first, then consume every chunk it published; a wall-clock
        // grace period can lose the final post-terminal resume line on a busy
        // test host.
        if let Some(reader) = self.reader.take() {
            reader
                .join()
                .expect("join PTY output reader after child exit");
        }
        while let Ok(chunk) = self.output_rx.try_recv() {
            self.screen.process(&chunk);
            self.output.extend_from_slice(&chunk);
        }
    }

    fn output_tail(&self) -> String {
        let text = String::from_utf8_lossy(&self.output).replace('\x1b', "<ESC>");
        text.chars()
            .rev()
            .take(6_000)
            .collect::<String>()
            .chars()
            .rev()
            .collect()
    }

    fn current_screen(&self) -> String {
        self.screen.screen().contents()
    }

    fn record_frame(&self, label: &str) {
        println!(
            "ASTRA PTY FRAME {label}\n{}\nASTRA PTY END",
            self.current_screen().trim_end()
        );
    }

    fn screen_diagnostic(&self) -> String {
        format!(
            "current screen:\n{}\n\nraw PTY tail:\n{}",
            self.current_screen(),
            self.output_tail()
        )
    }
}

impl Drop for PtyAstra {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            // Give the ordinary shutdown path time for local teardown before
            // forcing cleanup of this owned process.
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(self.child.id() as i32),
                nix::sys::signal::Signal::SIGHUP,
            );
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.child.try_wait().ok().flatten().is_none() {
                if Instant::now() >= deadline {
                    let _ = self.child.kill();
                    break;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn count_bytes(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .filter(|window| *window == needle)
        .count()
}

fn required_live_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("ignored live PTY journey requires {name}"))
}

// Ignore only the command panel's outer border. Keep row contents and
// selection markers exact so a neighboring row can never satisfy the test.
fn panel_row(line: &str) -> &str {
    line.trim().trim_matches('│').trim()
}

fn selected_task_slot(screen: &str) -> Option<usize> {
    screen.lines().find_map(|line| {
        let numbered = panel_row(line).strip_prefix('›')?.trim_start();
        let (_, slot) = numbered.split_once(". slot ")?;
        slot.split_once(':')?.0.parse().ok()
    })
}

fn select_task_slot(astra: &mut PtyAstra, target: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut previous = None;
    loop {
        // A PTY read may end after clearing the old selection but before
        // painting the new one. Only a visible slot acknowledges navigation.
        astra.wait_for_screen(
            &format!("selection moving toward slot {target}"),
            deadline.saturating_duration_since(Instant::now()),
            |screen| selected_task_slot(screen).is_some_and(|slot| Some(slot) != previous),
        );
        previous = selected_task_slot(&astra.current_screen());
        if previous == Some(target) {
            return;
        }
        astra.write(b"\x1b[B");
    }
}

fn seed_trusted_workspace(home: &std::path::Path) {
    let workspace = home
        .canonicalize()
        .expect("canonical temporary workspace")
        .to_string_lossy()
        .into_owned();
    let astra_home = home.join(".astra");
    std::fs::create_dir_all(&astra_home).expect("create isolated Astra home");
    let ledger = serde_json::json!({
        "version": 1,
        "workspaces": {
            workspace: {
                "trust": "trusted",
                "trusted_at": "2026-07-13T00:00:00Z"
            }
        }
    });
    std::fs::write(
        astra_home.join("trusted_workspaces.json"),
        serde_json::to_vec_pretty(&ledger).expect("serialize workspace trust ledger"),
    )
    .expect("write workspace trust ledger");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_turn_persists_background_completion_before_the_assistant_finishes() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start_with_held_orchestration(MockScenario::BackgroundThenQuestion)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the task and ask me what to do next.");
    astra.wait_for("Approval · Bash", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for_screen("detached shell callback", UI_TRANSITION_TIMEOUT, |_| {
        !mock.tool_results().is_empty()
    });
    std::fs::write(home.path().join("release-background"), "go").unwrap();
    // No turn-end flush is possible until we release the mock response.
    astra.wait_for_screen("terminal shell history in the first session", UI_TRANSITION_TIMEOUT, |_| {
        std::fs::read_dir(home.path().join(".astra/sessions/v1/users")).unwrap()
            .flatten()
            .filter_map(|owner| {
                let path = owner.path().join("sessions/mock-session/workspace.yaml");
                serde_yaml_ng::from_slice::<astra_services::session_workspace::WorkspaceMetadata>(
                    &std::fs::read(path).ok()?).ok()
            })
            .any(|workspace| workspace.background_shell_tasks.iter().any(|task| task.status == "completed"))
    });
    mock.release_held_response();
    astra.wait_for("Which option should I choose?", UI_TRANSITION_TIMEOUT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_turn_does_not_restart_when_background_shell_finishes() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start(
        astra_cli::cli::mock_llm::MockScenario::BackgroundThenQuestion,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the task and ask me what to do next.");
    astra.wait_for("Approval · Bash", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Which option should I choose?", UI_TRANSITION_TIMEOUT);
    astra.wait_for_absent("Working", UI_TRANSITION_TIMEOUT);

    astra.wait_for("Shift+↓ manage", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~background navigation draft\x1b[201~");
    astra.wait_for("│› background navigation draft", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[1;2B"); // Shift+Down opens the background manager.
    astra.wait_for_screen(
        "background task workspace",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Background tasks")
                && screen.contains("Enter details · Esc close")
                && !screen.contains("background navigation draft")
                && screen.lines().any(|line| {
                    line.contains("Task") && line.contains("State") && line.contains("Time")
                })
        },
    );
    astra.record_frame("Background tasks");
    astra.write(b"\x1b[1;2B"); // The same shortcut returns to the editor.
    astra.wait_for("│› background navigation draft", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x15]); // Ctrl+U clears this draft.
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.paste_and_submit("/tasks");
    astra.wait_for_screen(
        "running task in the background list",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Background tasks")
                && screen
                    .lines()
                    .any(|line| line.contains("gated background") && line.contains("running"))
                && screen.contains("Enter details")
        },
    );
    astra.write(b"\r");
    astra.wait_for_screen(
        "controls for the running task",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Esc list")
                && screen.contains("S stop")
                && screen.contains("gated background task")
        },
    );

    // Release the real process while its detail panel is open.
    std::fs::write(home.path().join("release-background"), "go").unwrap();
    astra.wait_for_screen(
        "retained task output and terminal state",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Latest output")
                && screen
                    .lines()
                    .any(|line| panel_row(line) == "background-task-finished")
                && screen
                    .lines()
                    .any(|line| line.contains("Esc list") && !line.contains("S stop"))
        },
    );
    astra.record_frame("Background task output");
    astra.write(b"v");
    astra.wait_for_screen("private shell streams", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Shell output")
            && screen.contains("private")
            && screen.contains("stdout")
            && screen.contains("Esc back · R refresh")
    });
    astra.record_frame("Private shell streams");
    astra.write(b"\x1b");
    astra.wait_for_screen(
        "return from shell streams to task details",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("Latest output") && screen.contains("Esc list"),
    );
    astra.write(b"\x1b");
    astra.wait_for_screen(
        "completed task remains selectable",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Background tasks")
                && screen
                    .lines()
                    .any(|line| line.contains("gated background") && line.contains("completed"))
        },
    );
    astra.write(b"\x1b");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~strt tsk\x1b[201~");
    astra.wait_for_screen("fuzzy prompt history", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("› Start the task and ask me what to do next.")
            && screen.contains("History · ↑↓ select · Tab insert")
    });
    astra.record_frame("Fuzzy history");
    astra.write(b"\t");
    astra.wait_for(
        "│› Start the task and ask me what to do next.",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write(&[0x15]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        astra.receive(Duration::from_millis(50));
        assert_eq!(
            mock.received_requests().len(),
            1,
            "a task update started a new turn"
        );
    }

    astra.paste_and_submit("Choose the first option.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().len() < 2 {
        assert!(
            Instant::now() < deadline,
            "the user's follow-up was not sent"
        );
        astra.receive(Duration::from_millis(50));
    }
    let requests = mock.received_requests();
    assert!(
        requests[1].to_string().contains("gated background task"),
        "the next user turn lost the background update: {}",
        requests[1]
    );

    // Both submitted messages match "the". Look only below the composer so
    // previous messages in scrollback cannot be mistaken for candidates.
    let candidate = |screen: &str| {
        let rows = screen.lines().skip_while(|row| !row.contains("│› the"));
        rows.skip(1)
            .take_while(|row| !row.contains("History ·"))
            .find_map(|row| row.strip_prefix("› ").map(str::to_owned))
    };
    for byte in b"the" {
        astra.write(&[*byte]);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    astra.wait_for_screen("two history choices", UI_TRANSITION_TIMEOUT, |screen| {
        candidate(screen).is_some() && screen.contains("History · ↑↓ select · Tab insert")
    });
    let initial = candidate(&astra.current_screen()).unwrap();
    astra.write(b"\x1b[A");
    astra.wait_for_screen(
        "Up selects the other history entry",
        UI_TRANSITION_TIMEOUT,
        |screen| candidate(screen).is_some_and(|selected| selected != initial),
    );
    let other = candidate(&astra.current_screen()).unwrap();
    astra.record_frame("History selection after Up");
    astra.write(b"\x1b[B");
    astra.wait_for_screen(
        "Down restores the first history entry",
        UI_TRANSITION_TIMEOUT,
        |screen| candidate(screen).is_some_and(|selected| selected == initial),
    );
    astra.write(b"\x1b[A");
    astra.wait_for_screen("selection before Tab", UI_TRANSITION_TIMEOUT, |screen| {
        candidate(screen).is_some_and(|selected| selected == other)
    });
    astra.write(b"\t");
    astra.wait_for(&format!("│› {other}"), UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 2, "Tab must not submit");

    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_turn_guidance_preserves_order_and_steers_queued_turns() {
    use axum::{
        Json,
        extract::Path,
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    let _journey = pty_journey_lock().lock().await;
    let received = Arc::new(Mutex::new(Vec::<(String, String, u64)>::new()));
    let sequence = Arc::new(AtomicUsize::new(0));
    let lookups = Arc::new(AtomicUsize::new(0));
    let release_first = Arc::new(tokio::sync::Notify::new());
    let release_rejection = Arc::new(tokio::sync::Notify::new());
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
    let routes = axum::Router::new()
        .route(
            "/chat/runs/{run_id}/intents",
            post({
                let received = received.clone();
                let sequence = sequence.clone();
                let release_first = release_first.clone();
                let release_rejection = release_rejection.clone();
                move |Path(run_id): Path<String>, headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                    let received = received.clone();
                    let sequence = sequence.clone();
                    let release_first = release_first.clone();
                    let release_rejection = release_rejection.clone();
                    let sent_tx = sent_tx.clone();
                    async move {
                        let n = sequence.fetch_add(1, Ordering::SeqCst);
                        let intent_id = body["intent_id"].as_str().unwrap().to_string();
                        let text = body["input"]["content"].as_str().unwrap().to_string();
                        let index = (n as u64) * 2 + 1;
                        let rejected = text == "needs correction";
                        if !rejected {
                            let mut received = received.lock().unwrap();
                            if !received.iter().any(|(id, _, _)| id == &intent_id) {
                                received.push((intent_id.clone(), text.clone(), index));
                            }
                        }
                        let bearer = headers.get("authorization").unwrap().to_str().unwrap().to_owned();
                        sent_tx.send((run_id.clone(), text.clone(), bearer)).unwrap();
                        if n == 0 {
                            release_first.notified().await;
                        }
                        if matches!(text.as_str(), "ambiguous instruction" | "discarded uncertain") {
                            (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({"detail":"ack unavailable"})))
                        } else if rejected {
                            release_rejection.notified().await;
                            (StatusCode::FORBIDDEN, Json(serde_json::json!({"detail": "Please correct this message"})))
                        } else {
                            (StatusCode::OK, Json(serde_json::json!({
                                "run_id": run_id, "intent_id": intent_id,
                                "status": "accepted_remote", "duplicate": false, "event_index": index
                            })))
                        }
                    }
                }
            }),
        )
        .route(
            "/chat/runs/{run_id}/intents/{intent_id}",
            get({
                let received = received.clone();
                let lookups = lookups.clone();
                move |Path((_run_id, intent_id)): Path<(String, String)>| {
                    let received = received.clone();
                    let lookups = lookups.clone();
                    async move {
                        lookups.fetch_add(1, Ordering::SeqCst);
                        if received.lock().unwrap().iter().any(|(id, _, _)| id == &intent_id) {
                            (StatusCode::OK, Json(serde_json::json!("applied")))
                        } else {
                            (StatusCode::NOT_FOUND, Json(serde_json::json!("unknown")))
                        }
                    }
                }
            }),
        );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        true,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("Start a review.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(Instant::now() < deadline, "turn did not reach the server");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    astra.paste_and_submit("first instruction");
    astra.wait_for("first instruction", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("second instruction");
    astra.wait_for("second instruction", UI_TRANSITION_TIMEOUT);
    assert!(
        sent_rx.try_recv().is_err(),
        "guidance cannot be sent before run binding"
    );
    mock.release_held_binding();
    let first = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        sent_rx.try_recv().is_err(),
        "second message overtook the delayed first acknowledgement"
    );
    // The disposition can beat the POST response. The queue must settle now
    // and must not be recreated by the later acceptance receipt.
    let (intent_id, content, event_index) = received.lock().unwrap()[0].clone();
    mock.send_held_stream_event(serde_json::json!({
        "type": "user_intent_applied", "run_id": "mock-run-agent-root",
        "intent_id": intent_id, "delivery": "guide_current_run",
        "status": "applied", "event_index": event_index, "content": content,
    }));
    astra.wait_for_screen(
        "first applied before POST ACK",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("› first instruction")
                && !screen.contains("Guidance received · current run")
        },
    );
    release_first.notify_one();
    let second = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        first,
        (
            "mock-run-agent-root".into(),
            "first instruction".into(),
            "Bearer gateway-token".into()
        )
    );
    assert_eq!(
        second,
        (
            "mock-run-agent-root".into(),
            "second instruction".into(),
            "Bearer gateway-token".into()
        )
    );
    astra.wait_for_screen("second POST accepted", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Guidance received · current run") && screen.contains("second instruction")
    });
    let (intent_id, content, event_index) = received.lock().unwrap()[1].clone();
    mock.send_held_stream_event(serde_json::json!({
        "type": "user_intent_applied", "run_id": "mock-run-agent-root",
        "intent_id": intent_id, "delivery": "guide_current_run",
        "status": "applied", "event_index": event_index, "content": content,
    }));
    astra.wait_for_screen(
        "live guidance settled before terminal",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("› first instruction")
                && screen.contains("› second instruction")
                && !screen.contains("Guidance received · current run")
        },
    );
    assert_eq!(
        lookups.load(Ordering::SeqCst),
        0,
        "live disposition must not wait for the terminal lookup"
    );
    assert_eq!(mock.received_requests().len(), 1, "the turn remains open");

    // The server admitted this input but both POST acknowledgements were
    // lost. A later stream disposition must unblock the same-turn FIFO.
    astra.paste_and_submit("ambiguous instruction");
    for _ in 0..2 {
        let sent = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sent.1, "ambiguous instruction");
    }
    astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("later live question");
    astra.wait_for("later live question", UI_TRANSITION_TIMEOUT);
    assert!(
        sent_rx.try_recv().is_err(),
        "an unknown prior message must retain FIFO order"
    );
    let (intent_id, content, event_index) = received
        .lock()
        .unwrap()
        .iter()
        .find(|(_, text, _)| text == "ambiguous instruction")
        .unwrap()
        .clone();
    mock.send_held_stream_event(serde_json::json!({
        "type": "user_intent_applied", "run_id": "mock-run-agent-root",
        "intent_id": intent_id, "delivery": "guide_current_run",
        "status": "applied", "event_index": event_index, "content": content,
    }));
    let later = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(later.1, "later live question");
    let (intent_id, content, event_index) = received
        .lock()
        .unwrap()
        .iter()
        .find(|(_, text, _)| text == "later live question")
        .unwrap()
        .clone();
    mock.send_held_stream_event(serde_json::json!({
        "type": "user_intent_applied", "run_id": "mock-run-agent-root",
        "intent_id": intent_id, "delivery": "guide_current_run",
        "status": "applied", "event_index": event_index, "content": content,
    }));
    assert_eq!(
        mock.received_requests().len(),
        1,
        "the original turn is still running"
    );

    astra.paste_and_submit("discarded uncertain");
    for _ in 0..2 {
        let sent = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sent.1, "discarded uncertain");
    }
    astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("after discard");
    astra.wait_for("after discard", UI_TRANSITION_TIMEOUT);
    assert!(sent_rx.try_recv().is_err());
    astra.write(b"\x1bu"); // Open the existing recovery view.
    astra.wait_for("Delivery unknown", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1bd"); // Ask to discard the local copy explicitly.
    astra.wait_for("Discard this local message?", UI_TRANSITION_TIMEOUT);
    astra.write(b"y");
    astra.wait_for("may still apply it", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let after_discard = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_discard.1, "after discard");
    let (intent_id, content, event_index) = received
        .lock()
        .unwrap()
        .iter()
        .find(|(_, text, _)| text == "after discard")
        .unwrap()
        .clone();
    mock.send_held_stream_event(serde_json::json!({
        "type": "user_intent_applied", "run_id": "mock-run-agent-root",
        "intent_id": intent_id, "delivery": "guide_current_run",
        "status": "applied", "event_index": event_index, "content": content,
    }));
    astra.paste_and_submit("needs correction");
    let rejected = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rejected.1, "needs correction");
    astra.paste_and_submit("later pending");
    astra.wait_for("later pending", UI_TRANSITION_TIMEOUT);
    assert!(
        sent_rx.try_recv().is_err(),
        "queued input must wait for the prior result"
    );
    release_rejection.notify_one();
    astra.wait_for("403", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen("both recovered messages", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("needs correction") && screen.contains("later pending")
    });
    assert!(
        sent_rx.try_recv().is_err(),
        "a rejected message must not let later input overtake it"
    );
    // Rejected input remains scoped to this session until explicitly recovered.
    astra.write(b"\x1bu");
    astra.wait_for_screen(
        "first returned message listed",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("/messages") && screen.contains("needs correction"),
    );
    astra.write(b"r");
    astra.wait_for(
        "Restore this message to the composer?",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write_distinct_key(b"y").await;
    astra.write(b"\x1b");
    astra.wait_for_screen("first message recovered", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("↳ needs correction")
    });
    astra.write(&[0x03]);
    astra.wait_for_absent("↳ needs correction", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1bu");
    astra.wait_for_screen(
        "later returned message listed",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("/messages") && screen.contains("later pending"),
    );
    astra.write(b"r");
    astra.wait_for(
        "Restore this message to the composer?",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write_distinct_key(b"y").await;
    astra.write(b"\x1b");
    astra.wait_for_screen("later message recovered", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("› later pending")
    });
    astra.write(&[0x03]); // Clear the recovered draft without stopping the task.
    astra.wait_for_absent("later pending", UI_TRANSITION_TIMEOUT);
    assert!(mock.cancellation_requests().is_empty());
    astra.paste_and_submit("corrected instruction");
    let corrected = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        corrected,
        (
            "mock-run-agent-root".into(),
            "corrected instruction".into(),
            "Bearer gateway-token".into()
        )
    );
    // Future turns retain their FIFO while Enter continues to guide whichever
    // task is running, including a task that itself came from the queue.
    astra.write(b"\x1b[200~task B\x1b[201~\x11");
    astra.wait_for("task B", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~task C\x1b[201~\x11");
    astra.wait_for_screen(
        "queued inputs and edge-aligned composer",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Message queued · next turn")
                && screen
                    .lines()
                    .any(|line| line.starts_with('▏') && line.trim_end().ends_with("task B"))
                && screen
                    .lines()
                    .any(|line| line.starts_with('▏') && line.trim_end().ends_with("task C"))
                && screen
                    .lines()
                    .any(|line| line.starts_with('╭') && line.ends_with('╮'))
                && screen.contains("│↳ Message Astra")
                && !screen.contains("Enter guide · Ctrl+Q queue")
        },
    );
    astra.record_frame("Queue and live composer");
    assert_eq!(
        lookups.load(Ordering::SeqCst),
        0,
        "an active primary stream must not start a second observer"
    );
    mock.release_held_response();
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().len() < 2 {
        assert!(
            Instant::now() < deadline,
            "task B did not start\n{}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.received_requests()[1]["message"], "task B");
    let owners = std::fs::read_dir(home.path().join(".astra/sessions/v1/users")).unwrap();
    let journal = owners
        .filter_map(Result::ok)
        .filter_map(|owner| {
            std::fs::read_to_string(owner.path().join("sessions/mock-session.jsonl")).ok()
        })
        .collect::<String>();
    let recorded = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|event| {
            event
                .pointer("/metadata/user_intents")
                .and_then(|items| items.as_array())
                .cloned()
        })
        .find(|items| {
            items
                .iter()
                .any(|item| item["content"] == "first instruction")
        })
        .expect("the first turn must include recovered guidance before the queued turn starts");
    let content: Vec<_> = recorded
        .iter()
        .filter_map(|item| item["content"].as_str())
        .collect();
    assert_eq!(
        content,
        [
            "first instruction",
            "second instruction",
            "ambiguous instruction",
            "later live question",
            "after discard",
            "corrected instruction"
        ]
    );
    astra.paste_and_submit("guide task B");
    mock.release_held_binding();
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    let guided = loop {
        if let Ok(guided) = sent_rx.try_recv() {
            break guided;
        }
        assert!(
            Instant::now() < deadline,
            "guidance did not reach task B; accepted={:?}\n{}",
            received.lock().unwrap(),
            astra.screen_diagnostic()
        );
        // Answer terminal capability/position queries while the new turn binds.
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    };
    assert_eq!(guided.1, "guide task B");
    assert_eq!(
        mock.received_requests().len(),
        2,
        "task C must remain queued"
    );

    mock.release_held_response();
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().len() < 3 {
        assert!(
            Instant::now() < deadline,
            "task C did not start\n{}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.received_requests()[2]["message"], "task C");
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

fn seed_account(home: &std::path::Path) {
    // Exercise the authenticated account binding used by production run controls.
    astra_credentials::CredentialStore::with_path(home.join(".astra/credentials.json"))
        .mutate(|credentials| {
            credentials.profiles.insert(
                "pty-journey".into(),
                astra_credentials::Profile {
                    account_id: Some("pty-owner".into()),
                    access_token: Some("pty-journey-token".into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credential_file_lock_keeps_the_composer_responsive() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::Slow).await.unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    // An empty environment bearer exercises the actual stored legacy profile.
    let mut astra = PtyAstra::spawn_with_config(home.path(), &mock.base_url, "mock-model", "", &[]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let lock = std::fs::File::open(home.path().join(".astra/credentials.json.lock")).unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    astra.paste_and_submit("first request");
    astra.write(b"second while locked");
    astra.wait_for_screen(
        "editable input while credentials are locked",
        Duration::from_secs(3),
        |screen| screen.contains("second while locked"),
    );
    assert!(mock.received_requests().is_empty());
    drop(lock);
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(
            Instant::now() < deadline,
            "request did not start after releasing the lock"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.received_requests()[0]["message"], "first request");
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_a_credential_wait_restores_input_without_sending() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::Slow).await.unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(home.path(), &mock.base_url, "mock-model", "", &[]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let lock = std::fs::File::open(home.path().join(".astra/credentials.json.lock")).unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    astra.paste_and_submit("do not send yet");
    astra.wait_for("Waiting for your sign-in", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x03");
    astra.wait_for("Stopped waiting", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen("restored message", UI_TRANSITION_TIMEOUT, |screen| {
        screen
            .lines()
            .any(|line| line.contains("│› do not send yet"))
    });
    assert!(mock.received_requests().is_empty());
    drop(lock);
    let deadline = Instant::now() + Duration::from_millis(750);
    while Instant::now() < deadline {
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert!(
        mock.received_requests().is_empty(),
        "cancelled message was sent later"
    );
    assert!(mock.cancellation_requests().is_empty());
    astra.write(b"\r");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(Instant::now() < deadline, "restored message did not send");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.received_requests()[0]["message"], "do not send yet");
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sign_in_connection_failure_retries_the_unsent_message_after_reconnect() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use axum::{Json, Router, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn proxy(listener: tokio::net::TcpListener, upstream: String) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            while let Ok((mut client, _)) = listener.accept().await {
                let upstream = upstream.clone();
                connections.spawn(async move {
                    if let Ok(mut server) = tokio::net::TcpStream::connect(upstream).await {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
            }
        })
    }

    let _journey = pty_journey_lock().lock().await;
    let refreshes = Arc::new(AtomicUsize::new(0));
    let seen = refreshes.clone();
    let routes = Router::new().route(
        "/auth/refresh",
        post(move || {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Json(serde_json::json!({
                    "user_id": "pty-owner",
                    "access_token": "renewed-access",
                    "refresh_token": "renewed-refresh"
                }))
            }
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::Slow, routes)
        .await
        .unwrap();
    let upstream = mock.base_url.trim_start_matches("http://").to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let proxy_task = proxy(listener, upstream.clone());
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let store =
        astra_credentials::CredentialStore::with_path(home.path().join(".astra/credentials.json"));
    store
        .mutate(|credentials| {
            let profile = credentials.profiles.get_mut("pty-journey").unwrap();
            profile.auth_generation = Some("original-login".into());
            profile.refresh_token = Some("refresh-token".into());
        })
        .unwrap();
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &format!("http://{address}"),
        "mock-model",
        "",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    proxy_task.abort();
    let _ = proxy_task.await;
    store
        .mutate(|credentials| {
            credentials
                .profiles
                .get_mut("pty-journey")
                .unwrap()
                .access_token = Some("header.eyJleHAiOjF9.signature".into());
        })
        .unwrap();
    astra.paste_and_submit("send after sign-in reconnects");
    astra.wait_for(
        "Waiting for the sign-in service to reconnect",
        UI_TRANSITION_TIMEOUT,
    );
    let waiting_count = count_bytes(
        &astra.output,
        b"Waiting for the sign-in service to reconnect",
    );
    astra.write(b"\x03");
    astra.wait_for("Stopped waiting", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen("restored message", UI_TRANSITION_TIMEOUT, |screen| {
        screen
            .lines()
            .any(|line| line.contains("│› send after sign-in reconnects"))
    });
    astra.wait_for("total", UI_TRANSITION_TIMEOUT);
    assert!(mock.received_requests().is_empty());
    assert!(mock.cancellation_requests().is_empty());
    let saved = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(credentials) = store.try_load()
                && let Some(profile) = credentials.profiles.get("pty-journey")
                && !profile.refresh_pending
            {
                break profile.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a failed connection left the refresh unconfirmed");
    assert_eq!(saved.refresh_token.as_deref(), Some("refresh-token"));
    astra.write(b"\r");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while count_bytes(
        &astra.output,
        b"Waiting for the sign-in service to reconnect",
    ) <= waiting_count
    {
        assert!(
            Instant::now() < deadline,
            "resubmitted message did not wait for sign-in"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    let listener = tokio::net::TcpListener::bind(address).await.unwrap();
    let proxy_task = proxy(listener, upstream);
    astra.wait_for(
        "I have finished the assigned work successfully",
        Duration::from_secs(25),
    );
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["message"], "send after sign-in reconnects");
    assert_eq!(refreshes.load(Ordering::SeqCst), 1);
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
    proxy_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn login_replacement_during_credential_wait_keeps_the_old_message() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::Slow).await.unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(home.path(), &mock.base_url, "mock-model", "", &[]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let store =
        astra_credentials::CredentialStore::with_path(home.path().join(".astra/credentials.json"));
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let replacement = std::thread::spawn(move || {
        store
            .mutate(|credentials| {
                let profile = credentials.profiles.get_mut("pty-journey").unwrap();
                profile.access_token = Some("new-login-token".into());
                profile.auth_generation = Some("new-login-generation".into());
                locked_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
    });
    locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    astra.paste_and_submit("message for original login");
    astra.wait_for("Waiting for your sign-in", UI_TRANSITION_TIMEOUT);
    release_tx.send(()).unwrap();
    replacement.join().unwrap();
    astra.wait_for("Sign-in changed", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen(
        "original message restored",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen
                .lines()
                .any(|line| line.contains("│› message for original login"))
        },
    );
    astra.wait_for("total", UI_TRANSITION_TIMEOUT);
    assert!(mock.received_requests().is_empty());
    // A deliberate resubmission captures the new login; it is never an
    // automatic continuation of the old login's pending message.
    astra.write(b"\r");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(
            Instant::now() < deadline,
            "deliberately resubmitted message did not send\n{}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(
        mock.received_requests()[0]["message"],
        "message for original login"
    );
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_plan_guidance_can_be_recovered_without_exiting_plan_mode() {
    use axum::{Json, extract::Path, http::StatusCode, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    let _journey = pty_journey_lock().lock().await;
    for scenario in ["active", "changed-mode", "closed", "permission-failure"] {
        let closed = scenario == "closed";
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let (permission_tx, mut permission_rx) = tokio::sync::mpsc::unbounded_channel();
        let submissions = Arc::new(AtomicU64::new(0));
        let revision = Arc::new(AtomicU64::new(0));
        let routes = axum::Router::new()
        .route("/chat/runs/{run_id}/intents", post(move |Path(run_id): Path<String>, Json(body): Json<serde_json::Value>| {
            let sent_tx = sent_tx.clone();
            let submissions = submissions.clone();
            async move {
                sent_tx.send(body.clone()).unwrap();
                    if submissions.fetch_add(1, Ordering::SeqCst) == 0 && scenario != "permission-failure" {
                    if closed {
                        (StatusCode::CONFLICT, Json(serde_json::json!({"error_code":"run_intent_run_terminal"})))
                    } else {
                        (StatusCode::FORBIDDEN, Json(serde_json::json!({"detail":"not admitted"})))
                    }
                } else {
                    (StatusCode::OK, Json(serde_json::json!({"run_id":run_id,
                        "intent_id":body["intent_id"], "status":"accepted_remote", "duplicate":false,
                        "event_index": 2})))
                }
            }
        }))
        .route("/chat/runs/{run_id}/permission-mode", post(move |Path(_run_id): Path<String>, Json(body): Json<serde_json::Value>| {
            let permission_tx = permission_tx.clone();
            let revision = revision.clone();
            async move {
                let revision = revision.fetch_add(1, Ordering::SeqCst) + 1;
                let mut observed = body.clone();
                observed["revision"] = revision.into();
                permission_tx.send(observed).unwrap();
                if scenario == "permission-failure" && revision == 1 {
                    (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"detail":"could not confirm"})))
                } else {
                    (StatusCode::OK, Json(serde_json::json!({"request_id":body["request_id"], "mode":body["mode"], "revision":revision})))
                }
            }
        }));
        let mock =
            astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
                astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
                true,
                routes,
            )
            .await
            .unwrap();
        let home = tempfile::tempdir().unwrap();
        seed_trusted_workspace(home.path());
        seed_account(home.path());
        let mut astra = PtyAstra::spawn_with_config(
            home.path(),
            &mock.base_url,
            "mock-model",
            "gateway-token",
            &[],
        );
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
        astra.paste_and_submit("Start a task.");
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        while mock.received_requests().is_empty() {
            assert!(Instant::now() < deadline);
            astra.receive(Duration::from_millis(25));
            tokio::task::yield_now().await;
        }
        mock.release_held_binding();
        astra.paste_and_submit("/plan");
        let first = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first["mode"], "plan");
        if scenario == "permission-failure" {
            astra.wait_for("could not confirm", UI_TRANSITION_TIMEOUT);
            astra.paste_and_submit("continue the current task");
            let sent = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(sent["input"]["content"], "continue the current task");
            mock.send_held_stream_event(serde_json::json!({
                "type":"permission_mode_applied", "session_id":"mock-session", "run_id":"mock-run-agent-root",
                "request_id":first["request_id"], "mode":"plan", "revision":1,
                "round_index":1, "owner_generation":1
            }));
            astra.wait_for_screen(
                "late permission application",
                UI_TRANSITION_TIMEOUT,
                |screen| {
                    screen
                        .lines()
                        .any(|line| line.contains("Read-only") && !line.contains("requested"))
                },
            );
            assert!(
                sent_rx.try_recv().is_err(),
                "failed plan must not be replayed automatically"
            );
            astra.signal(nix::sys::signal::Signal::SIGHUP);
            assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
            continue;
        }
        mock.send_held_stream_event(serde_json::json!({
        "type":"permission_mode_applied", "session_id":"mock-session", "run_id":"mock-run-agent-root",
        "request_id":first["request_id"], "mode":"plan", "revision":1,
        "round_index":1, "owner_generation":1
    }));
        let rejected = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            rejected["input"]["content"]
                .as_str()
                .unwrap()
                .contains("plan")
        );
        astra.wait_for("Alt+U", UI_TRANSITION_TIMEOUT);
        if scenario == "changed-mode" {
            astra.paste_and_submit("/allow auto");
            let changed = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(changed["mode"], "auto");
            mock.send_held_stream_event(serde_json::json!({
                "type":"permission_mode_applied", "session_id":"mock-session", "run_id":"mock-run-agent-root",
                "request_id":changed["request_id"], "mode":"auto", "revision":changed["revision"],
                "round_index":2, "owner_generation":1
            }));
        }
        if closed {
            mock.release_held_response();
            astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
        }
        astra.write(b"\x1bu");
        astra.wait_for_screen(
            "returned plan in messages",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen.contains("/messages")
                    && screen
                        .lines()
                        .any(|line| line.contains('›') && line.contains("plan"))
            },
        );
        astra.write(b"r");
        astra.wait_for(
            "Restore this message to the composer?",
            UI_TRANSITION_TIMEOUT,
        );
        astra.write_distinct_key(b"y").await;
        astra.write(b"\x1b");
        astra.wait_for_screen("recovered plan draft", UI_TRANSITION_TIMEOUT, |screen| {
            screen
                .lines()
                .any(|line| line.contains('›') && line.contains("/plan"))
        });
        astra.write(b"\r");
        if closed {
            let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
            while mock.received_requests().len() < 2 {
                assert!(
                    Instant::now() < deadline,
                    "recovered plan did not start a new turn\n{}",
                    astra.screen_diagnostic()
                );
                astra.receive(Duration::from_millis(25));
                tokio::task::yield_now().await;
            }
            let requests = mock.received_requests();
            let retry = &requests[1];
            assert_eq!(retry["message"], rejected["input"]["content"]);
            assert!(
                retry["context"]["edge_tools"]
                    .as_array()
                    .is_some_and(|tools| {
                        tools
                            .iter()
                            .any(|tool| tool["function"]["name"] == "exit_plan_mode")
                    }),
                "the new turn did not expose the Plan-mode tool surface: {retry}"
            );
            astra.wait_for("Read-only", UI_TRANSITION_TIMEOUT);
            assert!(permission_rx.try_recv().is_err());
            astra.signal(nix::sys::signal::Signal::SIGHUP);
            assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
            continue;
        }
        let retried = tokio::time::timeout(UI_TRANSITION_TIMEOUT, async {
        tokio::select! {
            permission = permission_rx.recv() => {
                let permission = permission.unwrap();
                assert_eq!(permission["mode"], "plan", "retry must never exit Plan mode");
                mock.send_held_stream_event(serde_json::json!({
                    "type":"permission_mode_applied", "session_id":"mock-session", "run_id":"mock-run-agent-root",
                    "request_id":permission["request_id"], "mode":"plan", "revision":permission["revision"],
                    "round_index":2, "owner_generation":1
                }));
                sent_rx.recv().await.unwrap()
            }
            sent = sent_rx.recv() => sent.unwrap(),
        }
    }).await.unwrap();
        assert!(
            retried["input"]["content"]
                .as_str()
                .unwrap()
                .contains("plan")
        );
        assert_eq!(retried["input"]["content"], rejected["input"]["content"]);
        assert!(permission_rx.try_recv().is_err());
        astra.signal(nix::sys::signal::Signal::SIGHUP);
        assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_plan_keeps_later_guidance_behind_earlier_messages() {
    use axum::{Json, extract::Path, http::StatusCode, routing::post};
    use std::sync::Arc;
    let _journey = pty_journey_lock().lock().await;
    for uncertain in [false, true] {
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let (permission_tx, mut permission_rx) = tokio::sync::mpsc::unbounded_channel();
        let permission_revision = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        let routes = axum::Router::new().route("/chat/runs/{run_id}/intents", post({
            let release = release.clone();
            move |Path(run_id): Path<String>, Json(body): Json<serde_json::Value>| {
                let release = release.clone();
                let sent_tx = sent_tx.clone();
                async move {
                    sent_tx.send(body.clone()).unwrap();
                    let first_message = body["input"]["content"] == "first instruction";
                    if uncertain && first_message {
                        (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({})))
                    } else {
                        if first_message {
                            release.notified().await;
                        }
                        let event_index = match body["input"]["content"].as_str() {
                            Some("first instruction") => 1,
                            Some("earlier guidance") => 3,
                            Some(text) if text.starts_with("Prepare a plan") => 5,
                            Some("continue after plan") => 9,
                            _ => 7,
                        };
                        (StatusCode::OK, Json(serde_json::json!({"run_id":run_id,
                            "intent_id":body["intent_id"], "status":"accepted_remote", "duplicate":false,
                            "event_index": event_index})))
                    }
                }
            }
        })).route("/chat/runs/{run_id}/permission-mode", post(
            move |Path(_run_id): Path<String>, Json(body): Json<serde_json::Value>| {
                let permission_tx = permission_tx.clone();
                let permission_revision = permission_revision.clone();
                async move {
                    let revision = permission_revision.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    let mut observed = body.clone();
                    observed["revision"] = revision.into();
                    permission_tx.send(observed).unwrap();
                    Json(serde_json::json!({"request_id":body["request_id"], "mode":body["mode"], "revision":revision}))
                }
            }
        ));
        let mock =
            astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
                astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
                true,
                routes,
            )
            .await
            .unwrap();
        let home = tempfile::tempdir().unwrap();
        seed_trusted_workspace(home.path());
        seed_account(home.path());
        let mut astra = PtyAstra::spawn_with_config(
            home.path(),
            &mock.base_url,
            "mock-model",
            "gateway-token",
            &[],
        );
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
        astra.paste_and_submit("Start a task.");
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        while mock.received_requests().is_empty() {
            assert!(Instant::now() < deadline);
            astra.receive(Duration::from_millis(25));
            tokio::task::yield_now().await;
        }
        mock.release_held_binding();
        astra.paste_and_submit("first instruction");
        let first = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        if uncertain {
            let retry = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retry, first);
            astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
        }
        astra.paste_and_submit("earlier guidance");
        astra.wait_for("earlier guidance", UI_TRANSITION_TIMEOUT);
        assert!(sent_rx.try_recv().is_err());
        astra.paste_and_submit("/plan inspect first");
        astra.wait_for("Plan queued behind earlier input", UI_TRANSITION_TIMEOUT);
        astra.write(b"\x1b[200~later question\x1b[201~");
        astra.wait_for("later question", UI_TRANSITION_TIMEOUT);
        astra.write(b"\r");
        // The pending preview can fold this message behind earlier input.
        // Wait for the composer to acknowledge submission and then verify the
        // exact message and ordering using the requests and applied events.
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
        assert!(
            sent_rx.try_recv().is_err(),
            "later question overtook earlier guidance"
        );
        assert!(
            permission_rx.try_recv().is_err(),
            "plan mode cannot overtake earlier guidance"
        );
        release.notify_one();
        mock.send_held_stream_event(serde_json::json!({
            "type":"user_intent_applied", "run_id":"mock-run-agent-root",
            "intent_id":first["intent_id"], "delivery":"guide_current_run", "status":"applied",
            "event_index":1, "content":"first instruction",
        }));
        astra.wait_for_screen("first message applied", UI_TRANSITION_TIMEOUT, |screen| {
            screen.contains("› first instruction") && !screen.contains("delivery is unknown")
        });
        let earlier = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(earlier["input"]["content"], "earlier guidance");
        mock.send_held_stream_event(serde_json::json!({
            "type":"user_intent_applied", "run_id":"mock-run-agent-root",
            "intent_id":earlier["intent_id"], "delivery":"guide_current_run", "status":"applied",
            "event_index":3, "content":"earlier guidance",
        }));
        astra.wait_for_screen(
            "earlier guidance applied",
            UI_TRANSITION_TIMEOUT,
            |screen| screen.contains("› earlier guidance"),
        );
        let permission = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(permission["mode"], "plan");
        assert!(
            sent_rx.try_recv().is_err(),
            "plan guidance preceded permission application"
        );
        mock.send_held_stream_event(serde_json::json!({
            "type":"permission_mode_applied", "session_id":"mock-session", "run_id":"mock-run-agent-root",
            "request_id":permission["request_id"], "mode":"plan", "revision":1,
            "round_index":2, "owner_generation":1
        }));
        let plan = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            plan["input"]["content"],
            "Prepare a plan for this goal before making changes: inspect first"
        );
        assert!(
            sent_rx.try_recv().is_err(),
            "later question overtook plan application"
        );
        mock.send_held_stream_event(serde_json::json!({
            "type":"user_intent_applied", "run_id":"mock-run-agent-root",
            "intent_id":plan["intent_id"], "delivery":"guide_current_run", "status":"applied",
            "event_index":5, "content":plan["input"]["content"],
        }));
        let later = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(later["input"]["content"], "later question");
        mock.send_held_stream_event(serde_json::json!({
            "type":"user_intent_applied", "run_id":"mock-run-agent-root",
            "intent_id":later["intent_id"], "delivery":"guide_current_run", "status":"applied",
            "event_index":7, "content":"later question",
        }));
        astra.wait_for_screen("later guidance applied", UI_TRANSITION_TIMEOUT, |screen| {
            screen.contains("› later question")
        });
        astra.paste_and_submit("/allow auto");
        let exit_plan = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exit_plan["mode"], "auto");
        astra.paste_and_submit("continue after plan");
        astra.wait_for("continue after plan", UI_TRANSITION_TIMEOUT);
        assert!(sent_rx.try_recv().is_err(), "guidance overtook plan exit");
        mock.send_held_stream_event(serde_json::json!({
            "type":"permission_mode_applied", "session_id":"mock-session", "run_id":"mock-run-agent-root",
            "request_id":exit_plan["request_id"], "mode":"auto", "revision":2,
            "round_index":3, "owner_generation":1
        }));
        let after_exit = tokio::time::timeout(UI_TRANSITION_TIMEOUT, sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_exit["input"]["content"], "continue after plan");
        mock.send_held_stream_event(serde_json::json!({
            "type":"user_intent_applied", "run_id":"mock-run-agent-root",
            "intent_id":after_exit["intent_id"], "delivery":"guide_current_run", "status":"applied",
            "event_index":9, "content":"continue after plan",
        }));
        astra.wait_for_screen(
            "plan exit guidance applied",
            UI_TRANSITION_TIMEOUT,
            |screen| screen.contains("› continue after plan"),
        );
        astra.paste_and_submit("/plan final task");
        let pending_plan = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending_plan["mode"], "plan");
        astra.write(b"\x1b[200~explicit next turn\x1b[201~\x11");
        astra.wait_for("explicit next turn", UI_TRANSITION_TIMEOUT);
        astra.paste_and_submit("after queued turn");
        astra.wait_for("after queued turn", UI_TRANSITION_TIMEOUT);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            sent_rx.try_recv().is_err(),
            "guidance overtook an explicit next-turn entry"
        );
        mock.release_held_response();
        astra.wait_for(
            "The task ended before its planning request was delivered",
            UI_TRANSITION_TIMEOUT,
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            mock.received_requests().len(),
            1,
            "an undelivered plan must fence later follow-ups"
        );
        astra.signal(nix::sys::signal::Signal::SIGHUP);
        assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
    }
}

fn save_picker_model(home: &std::path::Path, api_url: &str) -> std::path::PathBuf {
    let mut first = PtyAstra::spawn(home, api_url);
    first.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    first.paste_and_submit("/model");
    first.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    first.write(b"test-model");
    first.write(b"\r");
    first.wait_for("Set model to test-model", UI_TRANSITION_TIMEOUT);
    first.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(first.wait_for_exit(UI_TRANSITION_TIMEOUT).success());

    let owners = std::fs::read_dir(home.join(".astra/sessions/v1/users")).unwrap();
    owners
        .flatten()
        .filter_map(|owner| {
            std::fs::read_dir(owner.path().join("model-preferences"))
                .ok()?
                .flatten()
                .map(|entry| entry.path())
                .find(|p| p.extension().is_some_and(|ext| ext == "json"))
        })
        .next()
        .expect("picker saved a model preference")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarted_cli_sends_the_offering_confirmed_in_the_picker() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::ToolThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let preference = save_picker_model(home.path(), &mock.base_url);
    let lock = std::fs::File::open(preference.with_extension("lock")).unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    let mut next = PtyAstra::spawn_with_args(home.path(), &mock.base_url, "pty-journey-token", &[]);
    next.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    next.paste_and_submit("use my selected model");
    next.wait_for("Approval", UI_TRANSITION_TIMEOUT);
    let requests = mock.received_requests();
    let request = requests
        .iter()
        .find(|request| request["message"] == "use my selected model")
        .unwrap();
    assert_eq!(
        request["requested_model_policy"],
        serde_json::json!({
            "mode": "fixed", "selector": {"kind": "offering_id", "offering_id": "offer-test-model"}
        })
    );
    next.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(next.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_saved_model_preserves_the_picker_and_the_original_preference() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::ToolThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let preference = save_picker_model(home.path(), &mock.base_url);
    std::fs::write(&preference, b"invalid JSON").unwrap();
    let mut recovered =
        PtyAstra::spawn_with_args(home.path(), &mock.base_url, "pty-journey-token", &[]);
    recovered.wait_for("Cannot read saved /model choice", UI_TRANSITION_TIMEOUT);
    // With no usable default the CLI automatically opens the recovery picker.
    recovered.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    recovered.write(b"test-model");
    recovered.write(b"\r");
    recovered.wait_for("Set model to test-model", UI_TRANSITION_TIMEOUT);
    recovered.wait_for("could not be saved", UI_TRANSITION_TIMEOUT);
    recovered.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(recovered.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
    assert_eq!(std::fs::read(&preference).unwrap(), b"invalid JSON");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_model_picker_requests_next_round_without_interrupting() {
    use axum::{Json, extract::Path, routing::post};
    use std::sync::{Arc, Mutex};
    let _journey = pty_journey_lock().lock().await;
    let changes = Arc::new(Mutex::new(Vec::new()));
    let captured = changes.clone();
    let routes = axum::Router::new().route(
        "/chat/runs/{run_id}/model",
        post(
            move |Path(run_id): Path<String>, Json(body): Json<serde_json::Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push((run_id, body.clone()));
                    Json(serde_json::json!({
                        "request_id": body["request_id"], "revision": 5,
                        "model": body["model"], "reasoning": body["reasoning"]
                    }))
                }
            },
        ),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        true,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/model");
    astra.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("Select model", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(Instant::now() < deadline, "the current task did not start");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    // The catalog does not require the run binding, which may arrive late.
    astra.paste_and_submit("/model");
    astra.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("Select model", UI_TRANSITION_TIMEOUT);
    mock.release_held_binding();
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);

    // Queue a message first: the new choice governs all turns not yet started.
    astra.write(b"\x1b[200~queued follow-up\x1b[201~\x11");
    astra.wait_for("queued follow-up", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/model");
    astra.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("Select model", UI_TRANSITION_TIMEOUT);
    assert_eq!(
        mock.received_requests().len(),
        1,
        "cancelling the picker must leave the run alone"
    );
    astra.paste_and_submit("/model");
    astra.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    astra.write(b"gpt-5");
    astra.wait_for("gpt-5", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("at the next model round", UI_TRANSITION_TIMEOUT);
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while changes.lock().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the model change was not submitted"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    let (run_id, change) = changes.lock().unwrap()[0].clone();
    assert_eq!(run_id, "mock-run-agent-root");
    assert_eq!(change["expected_session_id"], "mock-session");
    assert_eq!(change["model"]["offering_id"], "offer-gpt-5");
    assert_eq!(
        mock.received_requests().len(),
        1,
        "choosing a model must not interrupt the current run"
    );

    mock.release_held_response();
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().len() < 2 {
        assert!(
            Instant::now() < deadline,
            "queued message did not start\n{}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    let requests = mock.received_requests();
    assert_eq!(requests[1]["message"], "queued follow-up");
    assert!(
        requests[1].to_string().contains("gpt-5"),
        "next turn did not use the chosen model: {}",
        requests[1]
    );
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_model_catalog_failure_is_visible_without_another_input() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);
    mock.fail_model_catalog();
    astra.paste_and_submit("/model");
    astra.wait_for("503", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 1);
    mock.release_held_response();
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_model_picker_does_not_finalize_a_running_shell() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start(
        astra_cli::cli::mock_llm::MockScenario::ForegroundThenQuestion,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let git = |args: &[&str]| {
        let status = Command::new("git")
            .current_dir(home.path())
            .args(args)
            .status()
            .unwrap();
        assert!(status.success());
    };
    git(&["init", "--quiet"]);
    std::fs::write(home.path().join("review file.txt"), "before\n").unwrap();
    git(&["add", "--", "review file.txt"]);
    std::fs::write(home.path().join("review file.txt"), "after\n").unwrap();
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Run the gated task.");
    astra.wait_for("Approval · Bash", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Running Bash", UI_TRANSITION_TIMEOUT);
    assert!(mock.tool_results().is_empty());
    // Each command must remain local, even while a foreground tool holds
    // the turn. Closing a panel must return to that same running shell.
    for (command, title, close) in [
        ("/help", "Featured", b"\x1b"),
        ("/info", "System info", b"\x1b"),
        ("/session", "Snapshot at turn start", b"\x1b"),
        ("/config", "Settings · type to filter", b"\x1b"),
        ("/context", "Tab focus", b"\x1b"),
        ("/instructions", "Project Instructions", b"\x1b"),
        ("/inspect state", "Runtime Inspector", b"\x1b"),
        ("/allow rules", "Permission Rules", b"\x1b"),
        ("/allow trace", "Permission Trace", b"\x1b"),
        ("/mcp", "No MCP servers connected", b"\x1b"),
        ("/worktrees", "Worktrees (", b"\x1b"),
        ("/history", "Transcript · Root", b"\x0f"),
        ("/diff unstaged \"review file.txt\"", "+after", b"\x1b"),
    ] {
        astra.paste_and_submit(command);
        astra.wait_for(title, UI_TRANSITION_TIMEOUT);
        if matches!(
            command,
            "/config" | "/session" | "/allow rules" | "/inspect state" | "/mcp"
        ) {
            astra.wait_for("Esc close", UI_TRANSITION_TIMEOUT);
            astra.record_frame(&format!("Running tool with {command}"));
        }
        astra.write(close);
        astra.wait_for_absent(title, UI_TRANSITION_TIMEOUT);
        astra.wait_for("Running Bash", UI_TRANSITION_TIMEOUT);
        assert!(mock.tool_results().is_empty(), "{command}");
        assert!(mock.cancellation_requests().is_empty(), "{command}");
    }
    astra.paste_and_submit("/stats");
    astra.wait_for("╭─ /stats ─", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~cost\x1b[201~\r");
    astra.wait_for("╭─ /stats cost ", UI_TRANSITION_TIMEOUT);
    astra.record_frame("Running tool with statistics detail");
    astra.write(b"\x1b");
    astra.wait_for("╭─ /stats ─", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("╭─ /stats ", UI_TRANSITION_TIMEOUT);
    disable_tips_in_settings(&mut astra, home.path());
    astra.wait_for("Running Bash", UI_TRANSITION_TIMEOUT);
    astra.record_frame("Running tool after saving settings");
    assert!(mock.tool_results().is_empty());
    assert!(mock.cancellation_requests().is_empty());
    assert_eq!(mock.received_requests().len(), 1);
    astra.paste_and_submit("/model");
    astra.wait_for("Select model", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("Select model", UI_TRANSITION_TIMEOUT);
    assert!(mock.tool_results().is_empty());
    assert!(
        !astra
            .current_screen()
            .to_ascii_lowercase()
            .contains("uncertain")
    );
    std::fs::write(home.path().join("release-background"), "go").unwrap();
    astra.wait_for("Which option should I choose?", UI_TRANSITION_TIMEOUT);
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_permission_command_shows_requested_until_execution_applies_it() {
    use axum::{Json, extract::Path, http::HeaderMap, routing::post};
    let _journey = pty_journey_lock().lock().await;
    let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
    let routes = axum::Router::new().route(
        "/chat/runs/{run_id}/permission-mode",
        post(
            move |Path(run_id): Path<String>,
                  headers: HeaderMap,
                  Json(body): Json<serde_json::Value>| {
                let requests = requests.clone();
                async move {
                    let bearer = headers
                        .get("authorization")
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_owned();
                    requests.send((run_id, body.clone(), bearer)).unwrap();
                    Json(serde_json::json!({
                        "request_id": body["request_id"], "mode": body["mode"], "revision": 1
                    }))
                }
            },
        ),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        false,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/allow read_only");
    let (run_id, body, bearer) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run_id, "mock-run-agent-root");
    assert_eq!(bearer, "Bearer gateway-token");
    assert_eq!(body["expected_session_id"], "mock-session");
    assert_eq!(body["mode"], "plan");
    astra.wait_for("requested: Read-only", UI_TRANSITION_TIMEOUT);
    assert!(
        astra.current_screen().contains("Ask"),
        "unapplied mode must not replace the live policy"
    );
    mock.release_held_response();
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_plan_waits_for_permission_and_keeps_undelivered_goal() {
    use axum::{Json, extract::Path, routing::post};
    let _journey = pty_journey_lock().lock().await;
    let (permissions, mut permission_rx) = tokio::sync::mpsc::unbounded_channel();
    let (guidance, mut guidance_rx) = tokio::sync::mpsc::unbounded_channel();
    let routes = axum::Router::new()
        .route(
            "/chat/runs/{run_id}/permission-mode",
            post(move |Path(run_id): Path<String>, Json(body): Json<serde_json::Value>| {
                let permissions = permissions.clone();
                async move {
                    permissions.send((run_id, body.clone())).unwrap();
                    Json(serde_json::json!({"request_id": body["request_id"], "mode": body["mode"], "revision": 1}))
                }
            }),
        )
        .route(
            "/chat/runs/{run_id}/intents",
            post(move |Json(body): Json<serde_json::Value>| {
                let guidance = guidance.clone();
                async move {
                    guidance.send(body.clone()).unwrap();
                    Json(serde_json::json!({"run_id":"mock-run-agent-root", "intent_id":body["intent_id"], "status":"accepted_remote", "duplicate":false, "event_index":4}))
                }
            }),
        );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        false,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/plan inspect the failure");
    let (run_id, body) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run_id, "mock-run-agent-root");
    assert_eq!(body["mode"], "plan");
    astra.wait_for("requested: Read-only", UI_TRANSITION_TIMEOUT);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), guidance_rx.recv())
            .await
            .is_err(),
        "planning guidance must not precede the permission application ACK"
    );
    mock.release_held_response();
    astra.wait_for("planning request was delivered", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1bu");
    astra.wait_for_screen("undelivered plan draft", UI_TRANSITION_TIMEOUT, |screen| {
        screen
            .lines()
            .any(|line| line.contains('›') && line.contains("/plan inspect the failure"))
    });
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

async fn check_unknown_root_message(
    disposition: &'static str,
    next_turn: bool,
    hold_lookup: bool,
    manual_recheck: bool,
) {
    use axum::{
        Json,
        extract::Path,
        http::StatusCode,
        routing::{get, post},
    };
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let (checked, mut checks) = tokio::sync::mpsc::unbounded_channel();
    let release_lookup = std::sync::Arc::new(tokio::sync::Notify::new());
    let lookup_gate = release_lookup.clone();
    let lookup_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let lookup_count_for_route = lookup_count.clone();
    let routes = axum::Router::new()
        .route(
            "/chat/runs/{run_id}/intents",
            post(move |Json(body): Json<serde_json::Value>| {
                let sent = sent.clone();
                async move {
                    sent.send(body).unwrap();
                    (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({})))
                }
            }),
        )
        .route(
            "/chat/runs/{run_id}/intents/{intent_id}",
            get(move |Path((run, intent)): Path<(String, String)>| {
                let checked = checked.clone();
                let lookup_gate = lookup_gate.clone();
                let lookup_count = lookup_count_for_route.clone();
                async move {
                    checked.send((run, intent)).unwrap();
                    let this_lookup =
                        lookup_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    if hold_lookup {
                        lookup_gate.notified().await;
                    }
                    let status = if manual_recheck && this_lookup == 1 {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::OK
                    };
                    (status, Json(disposition))
                }
            }),
        );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        true,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(Instant::now() < deadline, "turn did not reach the server");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    mock.release_held_binding();
    let message = if disposition == "applied" {
        if next_turn {
            format!("What happened?\n{}retained end", "line\n".repeat(2_000))
        } else {
            format!("What happened? {} retained end", "details-".repeat(24))
        }
    } else {
        "What happened?".into()
    };
    astra.paste_and_submit(&message);
    let first = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    let retry = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first["intent_id"], retry["intent_id"]);
    astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
    assert!(
        checks.try_recv().is_err(),
        "the active turn must own settlement before any receipt lookup"
    );
    astra.paste_and_submit("/messages");
    astra.wait_for("waiting for the current task", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    assert!(
        checks.try_recv().is_err(),
        "opening the local messages view during a turn performed a lookup"
    );
    mock.release_held_response();
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    if next_turn {
        astra.paste_and_submit("Start the next task.");
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        while mock.received_requests().len() < 2 {
            assert!(
                Instant::now() < deadline,
                "next task did not reach the server"
            );
            astra.receive(Duration::from_millis(25));
            tokio::task::yield_now().await;
        }
        mock.release_held_binding();
        astra.wait_for("Start the next task.", UI_TRANSITION_TIMEOUT);
    }
    // Turn completion, not Alt+U or another recovery gesture, triggers the
    // bounded read-only reconciliation for the original intent identity.
    let (run, intent) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, checks.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run, "mock-run-agent-root");
    assert_eq!(intent, first["intent_id"].as_str().unwrap());
    if manual_recheck || disposition == "returned" {
        astra.paste_and_submit("/messages");
        astra.wait_for("Enter details", UI_TRANSITION_TIMEOUT);
        astra.write(b"\r");
        // Receipt notices and statuses are also visible in the list. Wait for
        // the detail frame before sending another key or testing its content.
        astra.wait_for("Esc list", UI_TRANSITION_TIMEOUT);
    }
    if manual_recheck {
        astra.wait_for("check failed temporarily", UI_TRANSITION_TIMEOUT);
        assert!(
            checks.try_recv().is_err(),
            "opening the failed message performed another GET"
        );
        astra.write(b"\x1bn");
        let (run, intent) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, checks.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run, "mock-run-agent-root");
        assert_eq!(intent, first["intent_id"].as_str().unwrap());
    }
    if disposition == "returned" {
        if hold_lookup {
            astra.wait_for("Delivery unknown", UI_TRANSITION_TIMEOUT);
            astra.write(b"\x1b[200~");
            astra.write(b"SHOULD_NOT_BE_INSERTED");
            astra.write(b"\x1b[201~");
            astra.wait_for_screen(
                "read-only detail rejects a paste",
                UI_TRANSITION_TIMEOUT,
                |screen| {
                    screen.contains("Paste not inserted") || screen.contains("Input not inserted")
                },
            );
            astra.write(b"d");
            astra.wait_for("Discard this local message?", UI_TRANSITION_TIMEOUT);
            release_lookup.notify_one();
        }
        astra.wait_for_screen(
            "returned message remains in focus",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen.contains("Local only")
                    && screen.contains("not used")
                    && (!hold_lookup || !screen.contains("Discard this local message?"))
            },
        );
        if hold_lookup {
            astra.write(b"y");
            astra.receive(Duration::from_millis(100));
            assert!(astra.current_screen().contains("Local only"));
            assert!(
                !astra
                    .current_screen()
                    .contains("Discard this local message?")
            );
            // A non-bracketed paste may deliver several key events after the
            // receipt. None may restore the message or reach the composer.
            astra.write(b"TRAILING_INPUT_MUST_NOT_SEND\r");
            astra.wait_for("Input not inserted", UI_TRANSITION_TIMEOUT);
        }
        astra.write(b"\x1b");
        astra.wait_for("Enter details", UI_TRANSITION_TIMEOUT);
        astra.write(b"\x1b");
    }
    astra.wait_for_screen(
        "recovered outcome visible",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains(if disposition == "returned" {
                "Unsent message"
            } else {
                "Earlier message applied"
            })
        },
    );
    if hold_lookup {
        assert_eq!(
            mock.received_requests().len(),
            1,
            "trailing input must not start a new turn"
        );
        assert!(
            !astra
                .current_screen()
                .contains("TRAILING_INPUT_MUST_NOT_SEND")
        );
    }
    if disposition == "returned" {
        astra.wait_for("Earlier message was not used", UI_TRANSITION_TIMEOUT);
        astra.write(b"\x1bu");
        astra.wait_for("/messages", UI_TRANSITION_TIMEOUT);
        astra.write(b"r");
        astra.wait_for(
            "Restore this message to the composer?",
            UI_TRANSITION_TIMEOUT,
        );
        astra.write_distinct_key(b"y").await;
        astra.write(b"\x1b");
        astra.wait_for_screen(
            "returned message in composer",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen
                    .lines()
                    .any(|line| line.contains('›') && line.contains("What happened?"))
            },
        );
        assert!(!astra.current_screen().contains("SHOULD_NOT_BE_INSERTED"));
    } else {
        // For a quiet next turn this must appear before its stream is released.
        astra.wait_for(
            "Earlier message applied to its original task:",
            UI_TRANSITION_TIMEOUT,
        );
        let screen = astra.current_screen();
        assert!(screen.contains("What happened?"), "{screen}");
        assert!(
            !screen
                .lines()
                .any(|line| line.contains('›') && line.contains("What happened?")),
            "an old message must not become a new user turn: {screen}"
        );
        if next_turn {
            mock.release_held_response();
            astra.wait_for_screen("next turn completed", UI_TRANSITION_TIMEOUT, |screen| {
                screen.matches("total ·").count() >= 2
            });
            astra.write(b"\x12");
            astra.wait_for_screen("last user input", UI_TRANSITION_TIMEOUT, |screen| {
                screen
                    .lines()
                    .rev()
                    .find(|line| line.trim_start().starts_with('›'))
                    .is_some_and(|line| line.contains("Start the next task."))
            });
        }
        astra.write(b"\x1br");
        astra.wait_for_screen("earlier message start", UI_TRANSITION_TIMEOUT, |screen| {
            screen.contains("Earlier message") && screen.contains("What happened?")
        });
        astra.write(b"\x1b[F");
        astra.wait_for_screen("earlier message end", UI_TRANSITION_TIMEOUT, |screen| {
            screen.contains("Earlier message") && screen.contains("retained end")
        });
        astra.write(b"x");
        astra.wait_for("Input not inserted", UI_TRANSITION_TIMEOUT);
        astra.write(b"\x1b[200~SHOULD_NOT_BE_INSERTED\x1b[201~");
        astra.wait_for("Paste not inserted", UI_TRANSITION_TIMEOUT);
        assert!(!astra.current_screen().contains("SHOULD_NOT_BE_INSERTED"));
    }
    assert!(
        received.try_recv().is_err(),
        "receipt lookup must not resend guidance"
    );
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_root_message_can_be_rechecked_after_turn_completion() {
    let _journey = pty_journey_lock().lock().await;
    check_unknown_root_message("returned", false, false, false).await;
    check_unknown_root_message("applied", false, false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_root_message_is_read_only_while_receipt_is_pending() {
    let _journey = pty_journey_lock().lock().await;
    check_unknown_root_message("returned", false, true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_root_receipt_is_visible_during_a_quiet_next_turn() {
    let _journey = pty_journey_lock().lock().await;
    check_unknown_root_message("applied", true, false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_root_message_can_be_manually_rechecked_after_unavailable() {
    let _journey = pty_journey_lock().lock().await;
    check_unknown_root_message("returned", false, false, true).await;
}

async fn check_mixed_unknown_and_returned_messages(disposition: &'static str, keep_open: bool) {
    use axum::{
        Json,
        extract::Path,
        http::StatusCode,
        routing::{get, post},
    };
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let (checked, mut checks) = tokio::sync::mpsc::unbounded_channel();
    let release_lookup = std::sync::Arc::new(tokio::sync::Notify::new());
    let lookup_gate = release_lookup.clone();
    let routes = axum::Router::new()
        .route(
            "/chat/runs/{run_id}/intents",
            post(move |Json(body): Json<serde_json::Value>| {
                let sent = sent.clone();
                async move {
                    sent.send(body).unwrap();
                    (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({})))
                }
            }),
        )
        .route(
            "/chat/runs/{run_id}/intents/{intent_id}",
            get(move |Path((run, intent)): Path<(String, String)>| {
                let checked = checked.clone();
                let lookup_gate = lookup_gate.clone();
                async move {
                    checked.send((run, intent)).unwrap();
                    if disposition == "applied" {
                        lookup_gate.notified().await;
                    }
                    let status = if disposition == "applied" {
                        StatusCode::OK
                    } else {
                        StatusCode::NOT_FOUND
                    };
                    (status, Json(disposition))
                }
            }),
        );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        true,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(Instant::now() < deadline, "turn did not reach the server");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    mock.release_held_binding();

    // A crossed the transport boundary twice but received no acknowledgement.
    // B has identical text and must remain behind A without inheriting A's ID.
    let message = "repeat this instruction";
    astra.paste_and_submit(message);
    let first = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    let retry = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first["intent_id"], retry["intent_id"]);
    astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit(message);
    astra.wait_for("Pending · repeat this instruction", UI_TRANSITION_TIMEOUT);
    assert!(
        received.try_recv().is_err(),
        "the second identical message overtook A"
    );

    // The local view works without Alt and cannot query or submit while the
    // originating turn still owns ordering.
    astra.paste_and_submit("/messages");
    astra.wait_for_screen(
        "mixed messages during the active turn",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("waiting for the current task") && screen.contains("Waiting locally")
        },
    );
    assert!(checks.try_recv().is_err(), "active turn performed a GET");
    if !keep_open {
        astra.write(b"\x1b");
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    }
    assert!(
        received.try_recv().is_err(),
        "the messages view submitted B"
    );

    mock.release_held_response();
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    let (run, intent) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, checks.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run, "mock-run-agent-root");
    assert_eq!(intent, first["intent_id"].as_str().unwrap());
    if keep_open {
        release_lookup.notify_one();
        astra.wait_for_screen(
            "the already-open list refreshes both canonical states",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen.contains("Server confirmed applied")
                    && screen.contains("Local only")
                    && !screen.contains("Waiting locally")
            },
        );
        astra.write(b"\x1b");
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    }

    // Alt+U is only a shortcut to the same local view. Opening and closing it
    // must not consume an unrelated composer draft or issue another lookup.
    astra.write(b"\x1b[200~preserve this draft\x1b[201~");
    astra.wait_for("preserve this draft", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1bu");
    astra.wait_for("/messages", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for("preserve this draft", UI_TRANSITION_TIMEOUT);
    assert!(checks.try_recv().is_err(), "Alt+U performed another GET");
    astra.write(&[0x15]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.paste_and_submit("/messages");
    if disposition == "applied" {
        if keep_open {
            // The resolved A row belonged to the previous open projection. A
            // newly opened list contains only canonical pending B.
            astra.wait_for("Local only", UI_TRANSITION_TIMEOUT);
        } else {
            release_lookup.notify_one();
            astra.wait_for_screen(
                "A confirmed while only B remains recoverable",
                UI_TRANSITION_TIMEOUT,
                |screen| {
                    screen.contains("Server confirmed applied")
                        && screen.contains("Local only")
                        && !screen.contains("Delivery unknown ·")
                },
            );
            // A is selected first and is no longer recoverable. Only B may be
            // restored after an explicit selection change.
            astra.write(b"r");
            astra.drain_input_burst().await;
            assert!(astra.current_screen().contains("/messages"));
            astra.write(b"\x1b[B");
        }
        astra.write(b"r");
    } else {
        astra.wait_for_screen(
            "A unknown and B local after a missing receipt",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen.contains("Delivery unknown")
                    && screen.contains("Local only")
                    && screen.contains("No server receipt was found")
            },
        );
        // A is selected first. Restore must not apply to an uncertain message.
        astra.write(b"r");
        astra.drain_input_burst().await;
        assert!(astra.current_screen().contains("/messages"));
        astra.write(b"\r");
        astra.wait_for_screen(
            "Missing receipt in message details",
            UI_TRANSITION_TIMEOUT,
            |screen| screen.contains("No server receipt was found") && screen.contains("Esc list"),
        );
        astra.write(b"\x1b");
        astra.wait_for("Enter details", UI_TRANSITION_TIMEOUT);
        astra.write(b"\x1b[B");
        astra.write(b"r");
    }

    astra.wait_for(
        "Restore this message to the composer?",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write_distinct_key(b"y").await;
    astra.wait_for(
        "Unsent message restored to the composer",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write(b"\x1b");
    astra.wait_for_screen(
        "only B is restored and nothing sends automatically",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Unsent message restored to the composer")
                && screen.lines().any(|line| {
                    (line.contains("│↳") || line.contains("│›")) && line.contains(message)
                })
        },
    );
    assert!(
        received.try_recv().is_err(),
        "restoring B submitted a new intent or replayed A"
    );
    assert!(
        checks.try_recv().is_err(),
        "opening or navigating /messages performed another GET"
    );
    if disposition == "applied" {
        astra.wait_for(
            "Earlier message applied to its original task:",
            UI_TRANSITION_TIMEOUT,
        );
    }
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_unknown_applied_and_local_messages_require_explicit_restore() {
    let _journey = pty_journey_lock().lock().await;
    check_mixed_unknown_and_returned_messages("applied", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_unknown_missing_and_local_messages_never_auto_resend() {
    let _journey = pty_journey_lock().lock().await;
    check_mixed_unknown_and_returned_messages("missing", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_messages_refresh_pending_rows_when_the_turn_finishes() {
    let _journey = pty_journey_lock().lock().await;
    check_mixed_unknown_and_returned_messages("applied", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn message_confirmation_blocks_key_splices_and_skips_discarded_reconciliation() {
    use axum::{
        Json,
        extract::Path,
        http::StatusCode,
        routing::{get, post},
    };
    let _journey = pty_journey_lock().lock().await;
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let (checked, mut checks) = tokio::sync::mpsc::unbounded_channel();
    let routes = axum::Router::new()
        .route(
            "/chat/runs/{run_id}/intents",
            post(move |Json(body): Json<serde_json::Value>| {
                let sent = sent.clone();
                async move {
                    sent.send(body).unwrap();
                    (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({})))
                }
            }),
        )
        .route(
            "/chat/runs/{run_id}/intents/{intent_id}",
            get(move |Path((run, intent)): Path<(String, String)>| {
                let checked = checked.clone();
                async move {
                    checked.send((run, intent)).unwrap();
                    Json("returned")
                }
            }),
        );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration_and_routes(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
        true,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Start the current task.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(Instant::now() < deadline, "turn did not reach the server");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    mock.release_held_binding();

    astra.paste_and_submit("message A unknown");
    let a = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    let a_retry = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a["intent_id"], a_retry["intent_id"]);
    astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~unsent draft must remain\x1b[201~");
    astra.wait_for("unsent draft must remain", UI_TRANSITION_TIMEOUT);

    astra.write(b"\x1bu");
    astra.wait_for("/messages", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Delivery unknown", UI_TRANSITION_TIMEOUT);
    astra.write(b"d\r");
    astra.receive(Duration::from_millis(100));
    assert!(
        !astra
            .current_screen()
            .contains("Discard this local message?")
    );
    assert!(received.try_recv().is_err(), "d+Enter submitted the draft");
    assert!(
        checks.try_recv().is_err(),
        "the active turn performed a GET"
    );
    astra.write(b"deploy");
    astra.wait_for_screen(
        "ordinary deploy leaves the message pending",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Delivery unknown") && !screen.contains("Discard this local message?")
        },
    );
    assert!(
        !astra
            .current_screen()
            .contains("Discard this local message?")
    );
    assert!(
        received.try_recv().is_err(),
        "ordinary deploy input discarded the message or submitted the draft"
    );

    tokio::time::sleep(Duration::from_millis(150)).await;
    astra.write(b"\x1bd");
    astra.wait_for("Discard this local message?", UI_TRANSITION_TIMEOUT);
    tokio::time::sleep(Duration::from_millis(150)).await;
    astra.write(b"y\r");
    astra.wait_for(
        "No messages waiting for delivery or recovery",
        UI_TRANSITION_TIMEOUT,
    );
    assert!(
        received.try_recv().is_err(),
        "the Enter after discard confirmation submitted the draft"
    );
    astra.write(b"\x1b");
    astra.wait_for("unsent draft must remain", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x15]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.paste_and_submit("message B unknown");
    let b = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    let b_retry = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b["intent_id"], b_retry["intent_id"]);
    astra.wait_for("Message delivery is unknown", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);

    let (run, intent) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, checks.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run, "mock-run-agent-root");
    assert_eq!(intent, b["intent_id"].as_str().unwrap());
    astra.wait_for("Earlier message was not used", UI_TRANSITION_TIMEOUT);
    astra.receive(Duration::from_millis(200));
    assert!(
        checks.try_recv().is_err(),
        "discarded A occupied or started a reconciliation GET"
    );
    assert!(
        received.try_recv().is_err(),
        "reconciliation resent a message"
    );

    astra.write(b"\x1b[200~draft before restore\x1b[201~");
    astra.wait_for("draft before restore", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1bu");
    astra.wait_for("Local only", UI_TRANSITION_TIMEOUT);
    astra.write(b"r\r");
    astra.drain_input_burst().await;
    assert!(
        !astra
            .current_screen()
            .contains("Restore this message to the composer?")
    );
    assert!(received.try_recv().is_err(), "r+Enter submitted the draft");
    astra.write_distinct_key(b"r").await;
    astra.wait_for(
        "Restore this message to the composer?",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write_distinct_key(b"y\r").await;
    astra.wait_for(
        "No messages waiting for delivery or recovery",
        UI_TRANSITION_TIMEOUT,
    );
    assert!(
        received.try_recv().is_err(),
        "the Enter after restore confirmation submitted the composer"
    );
    astra.write(b"\x1b");
    astra.wait_for_screen(
        "restored message is editable but not submitted",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.lines().any(|line| {
                (line.contains("│↳") || line.contains("│›")) && line.contains("message B unknown")
            })
        },
    );
    assert!(received.try_recv().is_err());
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn guidance_releases_foreground_shell_and_reply_arrives_before_it_finishes() {
    use axum::{Json, extract::Path, routing::post};
    let _journey = pty_journey_lock().lock().await;
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let routes = axum::Router::new().route(
        "/chat/runs/{run_id}/intents",
        post(
            move |Path(run_id): Path<String>, Json(body): Json<serde_json::Value>| {
                let sent = sent.clone();
                async move {
                    sent.send(body["input"]["content"].clone()).unwrap();
                    Json(serde_json::json!({
                        "run_id": run_id, "intent_id": body["intent_id"],
                        "status": "accepted_remote", "duplicate": false, "event_index": 1
                    }))
                }
            },
        ),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_routes(
        astra_cli::cli::mock_llm::MockScenario::ForegroundThenQuestion,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Run the gated task.");
    astra.wait_for("Approval · Bash", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Running Bash", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("What is the status?");
    let guidance = tokio::time::timeout(UI_TRANSITION_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(guidance, "What is the status?");
    astra.wait_for("Which option should I choose?", UI_TRANSITION_TIMEOUT);
    assert!(!home.path().join("release-background").exists());
    assert!(
        mock.tool_results()
            .iter()
            .any(|result| result.to_string().contains("background_task_id")),
        "the still-running shell must remain available as a managed task"
    );
    std::fs::write(home.path().join("release-background"), "go").unwrap();
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_plan_preserves_the_current_foreground_tool_wait() {
    use axum::{Json, extract::Path, routing::post};
    let _journey = pty_journey_lock().lock().await;
    let (permissions, mut permission_rx) = tokio::sync::mpsc::unbounded_channel();
    let routes = axum::Router::new().route(
        "/chat/runs/{run_id}/permission-mode",
        post(move |Path(run_id): Path<String>, Json(body): Json<serde_json::Value>| {
            let permissions = permissions.clone();
            async move {
                permissions.send((run_id, body.clone())).unwrap();
                Json(serde_json::json!({"request_id": body["request_id"], "mode": body["mode"], "revision": 1}))
            }
        }),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_routes(
        astra_cli::cli::mock_llm::MockScenario::ForegroundThenQuestion,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "gateway-token",
        &[],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Run the gated task.");
    astra.wait_for("Approval · Bash", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Running Bash", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/plan inspect the failure");
    let (_, request) = tokio::time::timeout(UI_TRANSITION_TIMEOUT, permission_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request["mode"], "plan");
    // Use another command as a round trip through the UI loop after the
    // permission request. Neither command releases the foreground wait.
    astra.paste_and_submit("/help");
    astra.wait_for("Featured", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("Featured", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Running Bash", UI_TRANSITION_TIMEOUT);
    assert!(mock.tool_results().is_empty());
    assert!(mock.cancellation_requests().is_empty());
    std::fs::write(home.path().join("release-background"), "go").unwrap();
    astra.wait_for("Which option should I choose?", UI_TRANSITION_TIMEOUT);
    assert!(!mock.tool_results().is_empty());
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sighup_while_idle_converges_through_tui_shutdown() {
    let _journey = pty_journey_lock().lock().await;
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), "http://127.0.0.1:9");

    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.signal(nix::sys::signal::Signal::SIGHUP);

    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(
        status.success(),
        "idle SIGHUP must request graceful TUI convergence, got {status}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sighup_during_an_active_turn_detaches_without_cancelling_the_run() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start(
        astra_cli::cli::mock_llm::MockScenario::ToolThenComplete,
    )
    .await
    .expect("start scripted tool LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("request_a_write_and_wait_for_my_approval");
    astra.wait_for("Approval · Write File", UI_TRANSITION_TIMEOUT);

    astra.signal(nix::sys::signal::Signal::SIGHUP);
    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(
        status.success(),
        "SIGHUP must request graceful TUI convergence, got {status}"
    );
    assert!(mock.cancellation_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_c_after_transport_disconnect_stops_the_observed_run() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    let _journey = pty_journey_lock().lock().await;
    let attached = std::sync::Arc::new(tokio::sync::Notify::new());
    let observed = attached.clone();
    let routes = axum::Router::new().route(
        "/chat/runs/mock-run-1/stream",
        axum::routing::get(move || async move {
            observed.notify_one();
            std::future::pending::<String>().await
        }),
    );
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("keep this exact run");
    tokio::time::timeout(UI_TRANSITION_TIMEOUT, attached.notified())
        .await
        .expect("original run reattached");
    astra.wait_for("Reconnecting to the original task", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x03]);
    astra.wait_for_screen(
        "cancelled original run and available composer",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("Message Astra") && !mock.cancellation_requests().is_empty(),
    );
    assert_eq!(mock.cancellation_requests(), ["mock-run-1"]);
    assert_eq!(mock.received_requests().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_reconnect_displays_the_original_run_without_resubmitting() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use astra_turn_types::tool_ledger_receipt::{ToolLedgerReceipt, ToolLedgerResultClassCounts};
    use axum::routing::get;
    let _journey = pty_journey_lock().lock().await;
    let attached = std::sync::Arc::new(tokio::sync::Notify::new());
    let observed = attached.clone();
    let replay = std::sync::Arc::new(tokio::sync::Notify::new());
    let ready = replay.clone();
    let root = get(move || {
        let ready = ready.clone();
        let observed = observed.clone();
        async move {
            observed.notify_one();
            ready.notified().await;
            let binding = serde_json::json!({
                "type":"session_info","session_id":"mock-session","run_id":"mock-run-1"
            });
            let child = serde_json::json!({
                "type":"approval_required", "session_id":"mock-child-session",
                "run_id":"mock-child", "request_id":"old-approval"
            });
            let notice = serde_json::json!({
                "type":"compaction", "index":0,
                "compaction_id":"00000000-0000-4000-8000-000000000001",
                "kind":"pre_turn_summary", "tokens_before":8000, "tokens_freed":5000,
                "max_tokens":10000, "pressure":0.8, "messages_removed":6, "messages_after":4
            });
            let mut next_notice = notice.clone();
            next_notice["index"] = serde_json::json!(1);
            next_notice["compaction_id"] =
                serde_json::json!("00000000-0000-4000-8000-000000000002");
            let answer = serde_json::json!({
                "type":"text_done","index":2,"run_id":"mock-run-1",
                "full_text":"partial answer recovered"
            });
            let ledger = ToolLedgerReceipt::new(
                "mock-run-1",
                1,
                2,
                2,
                0,
                ToolLedgerResultClassCounts {
                    succeeded: 2,
                    ..Default::default()
                },
                2,
                "a".repeat(64),
                true,
            );
            ledger
                .validate()
                .expect("verified root tool ledger fixture");
            let usage = serde_json::json!({
                "type":"usage","usage_scope":"run_total","input_tokens":100000,"output_tokens":72
            });
            let context = serde_json::json!({
                "type":"context_usage","input_tokens":88000,
                "cached_input_tokens":0,"cache_creation_tokens":0,"output_tokens":60
            });
            let terminal = serde_json::json!({
                "type":"run_finished","index":3,"run_id":"mock-run-1",
                "status":"completed","owner_generation":1,"tool_ledger_receipt":ledger,
                "last_request_context":{
                    "window":{"used_tokens":88000,"limit_tokens":120000,"source":"provider_reported"},
                    "request_identity":null
                }
            });
            (
                [("content-type", "text/event-stream")],
                format!(
                    "data: {binding}\n\ndata: {child}\n\ndata: {notice}\n\ndata: {next_notice}\n\ndata: {answer}\n\ndata: {usage}\n\ndata: {context}\n\ndata: {terminal}\n\n"
                ),
            )
        }
    });
    let routes = axum::Router::new()
        .route("/chat/runs/mock-run-1/stream", root)
        .route(
            "/chat/runs/mock-child",
            get(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE }),
        );
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("recover this same run");
    tokio::time::timeout(UI_TRANSITION_TIMEOUT, attached.notified())
        .await
        .expect("the original run was observed after its stream disconnected");
    astra.wait_for("8000→3000 of 10000", UI_TRANSITION_TIMEOUT);
    replay.notify_one();
    astra.wait_for_screen(
        "recovered answer, confirmed tool count, context and available composer",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Message Astra")
                && screen.contains("partial answer recovered")
                && screen.contains("2 tools")
                && screen.contains("ctx 88k / 120k")
        },
    );

    let screen = astra.current_screen();
    // Only replay has indices. The second notice has a new ID despite identical text.
    assert_eq!(
        screen.matches("8000→3000 of 10000").count(),
        2,
        "each distinct compaction must appear exactly once\n{screen}"
    );
    assert!(
        !screen.contains("partialpartial answer recovered"),
        "replayed answer must reconcile the rendered prefix\n{screen}"
    );
    assert_eq!(
        mock.received_requests().len(),
        1,
        "do not submit the prompt again"
    );
    assert!(mock.cancellation_requests().is_empty());

    astra.paste_and_submit("/context");
    astra.wait_for_screen(
        "recovered provider measurement and request lanes",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("88.0k used")
                && screen.contains("fresh 88.0k")
                && screen.contains("output 60")
                && !screen.contains("current prompt")
        },
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnected_child_approval_offers_an_actionable_stop_command() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use axum::{
        Json,
        response::sse::{Event, Sse},
        routing::get,
    };
    use futures_util::{StreamExt, stream};
    let _journey = pty_journey_lock().lock().await;
    let routes = axum::Router::new()
        .route(
            "/chat/runs/mock-run-1/stream",
            get(|| async {
                let binding = serde_json::json!({"type":"session_info","session_id":"mock-session","run_id":"mock-run-1"});
                let request = serde_json::json!({
                    "type":"approval_required","session_id":"mock-child-session",
                    "run_id":"mock-child","request_id":"approval-before-tool"
                });
                let earlier = serde_json::json!({
                    "type":"approval_required","session_id":"other-session",
                    "run_id":"other-child","request_id":"other-approval"
                });
                let frames = stream::iter([binding, earlier, request])
                    .map(|frame| Ok::<_, std::convert::Infallible>(Event::default().data(frame.to_string())))
                    .chain(stream::pending());
                Sse::new(frames)
            }),
        )
        .route("/sessions/mock-session/runs", get(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE }))
        .route("/chat/runs/other-child", get(std::future::pending::<String>))
        .route(
            "/chat/runs/mock-child",
            get(|| async {
                Json(serde_json::json!({
                    "run_id":"mock-child","session_id":"mock-child-session",
                    "status":"waiting","waiting_for":"tool_approval",
                }))
            }),
        );
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Wait for the child");
    astra.wait_for(
        "child task is waiting for your approval",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for_screen(
        "stop and resume commands",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            let text = screen.split_whitespace().collect::<Vec<_>>().join(" ");
            text.contains("session cancel mock-session")
                && text.contains("--resume mock-session")
                && screen.contains("Message Astra")
        },
    );
    assert!(mock.cancellation_requests().is_empty());
    assert_eq!(mock.received_requests().len(), 1);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChildPrompt {
    DuringDisconnect,
    RepeatedDisconnects,
    DuringGap,
    AfterReadFailure,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnected_root_surfaces_child_input_across_disconnects() {
    check_reconnected_child_prompt(ChildPrompt::DuringDisconnect).await;
    check_reconnected_child_prompt(ChildPrompt::RepeatedDisconnects).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnected_quiet_root_recovers_child_input_after_a_gap_or_failed_read() {
    check_reconnected_child_prompt(ChildPrompt::DuringGap).await;
    check_reconnected_child_prompt(ChildPrompt::AfterReadFailure).await;
}

async fn check_reconnected_child_prompt(case: ChildPrompt) {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use axum::{
        Json,
        http::StatusCode,
        response::{
            IntoResponse,
            sse::{Event, Sse},
        },
        routing::get,
    };
    use futures_util::{StreamExt, stream};
    use serde_json::json;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let _journey = pty_journey_lock().lock().await;
    let attachments = Arc::new(AtomicUsize::new(0));
    let streams = attachments.clone();
    let current = attachments.clone();
    let first_read = Arc::new(tokio::sync::Notify::new());
    let read = first_read.clone();
    let read_after_bind = Arc::new(AtomicBool::new(false));

    // The child prompt never appears on the root stream. Wait for a tree
    // read before the first interruption. Later attachments may fail immediately.
    let run_stream = get(move || {
        let first = streams.fetch_add(1, Ordering::SeqCst) == 0;
        let read = read.clone();
        async move {
            let binding =
                json!({"type":"session_info","session_id":"mock-session","run_id":"mock-run-1"});
            let interruption = stream::once(async move {
                if first {
                    read.notified().await;
                }
                match (case, first) {
                    (ChildPrompt::RepeatedDisconnects, _)
                    | (ChildPrompt::DuringDisconnect, true) => {
                        json!({
                            "type":"error", "code":"stream_observation_interrupted",
                            "error_kind":"stream_transport", "run_id":"mock-run-1"
                        })
                    }
                    (ChildPrompt::DuringGap, _) => json!({
                        "type":"stream_gap", "run_id":"mock-run-1", "dropped_event_count":1,
                        "repair":"refresh_run_snapshot"
                    }),
                    _ => std::future::pending().await,
                }
            });
            let events = stream::iter([binding])
                .chain(interruption)
                .chain(stream::pending())
                .map(|frame| {
                    Ok::<_, std::convert::Infallible>(Event::default().data(frame.to_string()))
                });
            Sse::new(events)
        }
    });
    let tree = get(move || {
        let count = current.load(Ordering::SeqCst);
        let first = count > 0 && !read_after_bind.swap(true, Ordering::SeqCst);
        if first {
            first_read.notify_one();
        }
        async move {
            if first && case == ChildPrompt::AfterReadFailure {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let waiting = match case {
                ChildPrompt::DuringDisconnect | ChildPrompt::RepeatedDisconnects => count > 1,
                _ => count > 0 && !first,
            };
            let mut snapshot = json!({
                "schema_version": astra_thin_client::SESSION_RUN_TREE_SCHEMA_VERSION,
                "session_id": "mock-session", "snapshot_revision": if waiting { "waiting" } else { "running" },
                "observed_at": "2026-12-11T00:00:00Z", "node_limit": 200, "truncated": false,
                "runs": [{
                    "run_id": "child", "root_run_id": "mock-run-1", "parent_run_id": "mock-run-1",
                    "depth": 1, "status": if waiting { "waiting" } else { "running" },
                    "waiting_for": waiting.then_some("user_input"),
                    "run_event_high_watermark": 1, "total_tool_calls": 0,
                    "available_actions": [], "created_at": "", "updated_at": ""
                }],
            });
            if case == ChildPrompt::DuringGap && !waiting {
                // A quiet tree has no fast poll. Only the gap signals a refresh.
                snapshot["runs"] = json!([]);
            }
            Json(snapshot).into_response()
        }
    });
    let routes = axum::Router::new()
        .route("/chat/runs/mock-run-1/stream", run_stream)
        .route("/sessions/mock-session/runs", tree);
    let mock = MockLlmServer::start_with_routes(MockScenario::InterruptedStream, routes)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Wait for child input");
    astra.wait_for_screen(
        "child prompt and available composer",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("child task is waiting for your answer")
                && screen.contains("Message Astra")
        },
    );
    let count = attachments.load(Ordering::SeqCst);
    match case {
        ChildPrompt::RepeatedDisconnects => assert!(count >= 2),
        ChildPrompt::DuringDisconnect => assert_eq!(count, 2),
        _ => assert_eq!(count, 1),
    }
    assert!(mock.cancellation_requests().is_empty());
    assert_eq!(mock.received_requests().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_c_projects_stopping_until_a_slow_turn_settles() {
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .expect("start scripted slow LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", Duration::from_secs(15));
    let message = format!(
        "{}\nHold this turn open.",
        "保留原文，不提交折叠标签。".repeat(100)
    );
    astra.paste_and_submit(&message);

    // Synchronize on the request reaching the provider. A transient activity
    // label is presentation state, not proof that the turn is still live; on
    // a loaded workspace it can first be observed at the completion boundary.
    let request_deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(
            Instant::now() < request_deadline,
            "the slow turn never reached the provider\n{}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.received_requests()[0]["message"], message);
    astra.paste_and_submit("/session");
    astra.wait_for("Session ·", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Session ID", UI_TRANSITION_TIMEOUT);
    assert_eq!(
        mock.received_requests().len(),
        1,
        "navigation is not model input"
    );
    assert!(!astra.current_screen().contains("successfully."));
    astra.write(b"\x1b");
    astra.wait_for_absent("Session ·", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x03]); // Ctrl+C through the real raw-mode input boundary.

    astra.wait_for("Stopping", UI_TRANSITION_TIMEOUT);
    assert!(
        !astra.current_screen().contains("Working"),
        "the accepted stop intent must replace the prior activity projection\n{}",
        astra.screen_diagnostic()
    );
    mock.release_held_response();
    astra.wait_for("Message Astra", Duration::from_secs(15));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_list_restores_page_after_details_in_a_real_pty() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, method, path, query_param, query_param_is_missing},
    };

    const CURSOR: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let _journey = pty_journey_lock().lock().await;
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/memory/list"))
        .and(query_param_is_missing("memory_type"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "items":[{"memory_id":"first","memory_type":"profile","content":"initial preference"}],"next_cursor":null
        })))
        .expect(1)
        .mount(&server)
        .await;
    // Returning from details keeps the page and does not refetch it.
    for (cursor, items, next) in [
        (
            None,
            serde_json::json!([{"memory_id":CURSOR, "memory_type":"working", "content":"current working note"}]),
            Some(CURSOR),
        ),
        (
            Some(CURSOR),
            serde_json::json!([{"memory_id":"older", "memory_type":"working", "content":"older user memory"}]),
            None,
        ),
    ] {
        let mut mock = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(query_param("limit", "2"))
            .and(query_param("memory_type", "working"));
        mock = match cursor {
            Some(cursor) => mock.and(query_param("cursor", cursor)),
            None => mock.and(query_param_is_missing("cursor")),
        };
        mock.respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "items":items,"next_cursor":next
        })))
        .expect(1)
        .mount(&server)
        .await;
    }
    Mock::given(method("POST"))
        .and(path("/memory/purge"))
        .and(body_json(
            serde_json::json!({"memory_ids":["older"], "reason":"outdated"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status":"completed", "deleted_count":1, "unresolved_count":0, "warning":"private backend detail"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let mut astra = PtyAstra::spawn(home.path(), &server.uri());
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("/memory");
    astra.wait_for("initial preference", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Tab actions", UI_TRANSITION_TIMEOUT);
    astra.write(b"\t");
    astra.wait_for("Actions and types", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Workflows and conventions", UI_TRANSITION_TIMEOUT);
    astra.write(b"working");
    astra.write(b"\r");
    astra.wait_for("/memory list --type working", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("--limit 2");
    astra.wait_for("Next page", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Memory detail", UI_TRANSITION_TIMEOUT);
    astra.wait_for(CURSOR, UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for("Next page", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[B");
    astra.write(b"\r");
    astra.wait_for("--cursor", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("older user memory", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Memory detail", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_screen("second memory page", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("older user memory") && !screen.contains("Memory detail")
    });
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|request| request.url.path() != "/memory/search")
    );
    astra.write(b"\r");
    astra.wait_for("Memory detail", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[3~");
    astra.wait_for("/memory forget older", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("--reason outdated");
    astra.wait_for("Forgot memory", UI_TRANSITION_TIMEOUT);
    astra.wait_for("purge warning", UI_TRANSITION_TIMEOUT);
    assert!(!astra.current_screen().contains("private backend detail"));
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_empty_pages_keep_actions_and_distinguish_service_failure() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };
    let _journey = pty_journey_lock().lock().await;
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let server = MockServer::start().await;
    let mut astra = PtyAstra::spawn(home.path(), &server.uri());
    astra.wait_for("Message Astra", Duration::from_secs(15));
    {
        let _empty = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"items":[],"next_cursor":null})),
            )
            .expect(2)
            .mount_as_scoped(&server)
            .await;
        astra.paste_and_submit("/memory");
        astra.wait_for("No saved memories yet", UI_TRANSITION_TIMEOUT);
        astra.wait_for("Organize this chat", UI_TRANSITION_TIMEOUT);
        astra.write(b"working");
        astra.write(b"\r");
        astra.wait_for("/memory list --type working", UI_TRANSITION_TIMEOUT);
        astra.write(b"\r");
        astra.wait_for("No memories of this type", UI_TRANSITION_TIMEOUT);
        astra.wait_for("All memories", UI_TRANSITION_TIMEOUT);
        astra.write(b"\x1b");
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    }
    Mock::given(method("POST"))
        .and(path("/memory/search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .expect(1)
        .mount(&server)
        .await;
    for (row, reason) in [
        (
            serde_json::json!({"memory_id":"other","memory_type":"procedural","content":"unexpected long-term note"}),
            "unexpected type",
        ),
        (
            serde_json::json!({"memory_id":"blank","memory_type":"working","content":"  "}),
            "without content",
        ),
    ] {
        let _page = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(wiremock::matchers::query_param("memory_type", "working"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items":[row], "next_cursor":null
            })))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        astra.paste_and_submit("/memory list --type working");
        astra.wait_for(reason, UI_TRANSITION_TIMEOUT);
        let screen = astra.current_screen();
        assert!(!screen.contains("unexpected long-term note"));
        assert!(!screen.contains("Memory — 1 result"));
    }
    {
        let cursor = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let newer = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let _backwards = Mock::given(method("GET"))
            .and(path("/memory/list"))
            .and(wiremock::matchers::query_param("cursor", cursor))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "items":[{"memory_id":newer,"content":"repeated note"}], "next_cursor":newer
            })))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        astra.paste_and_submit(&format!("/memory list --cursor {cursor}"));
        astra.wait_for("inconsistent page", UI_TRANSITION_TIMEOUT);
        let screen = astra.current_screen();
        assert!(!screen.contains("Next page") && !screen.contains("repeated note"));
    }
    astra.paste_and_submit("/memory search missing");
    astra.wait_for("No matching memories", UI_TRANSITION_TIMEOUT);
    astra.wait_for("All memories", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    Mock::given(method("GET"))
        .and(path("/memory/list"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    astra.paste_and_submit("/memory");
    astra.wait_for("Service temporarily unavailable", UI_TRANSITION_TIMEOUT);
    assert!(!astra.current_screen().contains("No saved memories yet"));
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_commands_show_exact_details_and_report_unconfirmed_deletion() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, header, method, path},
    };

    let _journey = pty_journey_lock().lock().await;
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/memory/health"))
        .and(header("authorization", "Bearer pty-journey-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "profile":{"total":3,"avg_confidence":0.9,"contradiction_rate":0.0,"avg_staleness_hours":2.0},
            "semantic":{"total":2,"avg_confidence":0.8,"contradiction_rate":0.5,"avg_staleness_hours":3.0}
        })))
        .expect(1)
        .mount(&server).await;
    Mock::given(method("GET"))
        .and(path("/memory/expand/record-1"))
        .and(header("authorization", "Bearer pty-journey-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "memory_id":"record-1", "session_id":"different", "content":"A durable user preference"
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/memory/purge"))
        .and(header("authorization", "Bearer pty-journey-token"))
        .and(body_json(
            serde_json::json!({"memory_ids":["record-1"],"reason":"outdated"}),
        ))
        .respond_with(
            ResponseTemplate::new(202).set_body_json(serde_json::json!({"status":"accepted"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut astra = PtyAstra::spawn(home.path(), &server.uri());
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("/memory stats");
    astra.wait_for("Total records: 5", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("Memory Health", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/memory forget record-1 --if-session-id expected");
    astra.wait_for("Nothing was deleted", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/memory show record-1");
    astra.wait_for("A durable user preference", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[3~");
    astra.wait_for_screen("review deletion draft", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("/memory forget record-1") && !screen.contains("Memory detail")
    });
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.url.path() != "/memory/purge")
    );
    astra.paste_and_submit("--reason outdated");
    astra.wait_for("not confirmed", UI_TRANSITION_TIMEOUT);
    assert!(!astra.current_screen().contains("Forgot memory record-1"));
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exit_reports_a_settled_or_unconfirmed_memory_deletion() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    let _journey = pty_journey_lock().lock().await;
    for (delay, expected) in [
        (Duration::from_millis(1_000), "Forgot memory record-1"),
        (Duration::from_secs(4), "outcome may be unknown"),
    ] {
        let home = tempfile::tempdir().unwrap();
        seed_trusted_workspace(home.path());
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/memory/purge"))
            .respond_with(ResponseTemplate::new(200).set_delay(delay).set_body_json(
                serde_json::json!({
                    "status": "completed", "deleted_count": 1, "unresolved_count": 0
                }),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let mut astra = PtyAstra::spawn(home.path(), &server.uri());
        astra.wait_for("Message Astra", Duration::from_secs(15));
        astra.paste_and_submit("/memory forget record-1 --reason outdated");
        astra.wait_for("Deleting memory record-1", UI_TRANSITION_TIMEOUT);
        astra.paste_and_submit("/exit");
        assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
        server.verify().await;
        let output = String::from_utf8_lossy(&astra.output);
        assert!(output.contains(expected), "missing {expected:?}: {output}");
        if delay > Duration::from_secs(2) {
            assert!(!output.contains("Forgot memory record-1"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_o_round_trip_preserves_composer_draft_in_a_real_pty() {
    let _journey = pty_journey_lock().lock().await;
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), "http://127.0.0.1:9");

    astra.wait_for("Message Astra", Duration::from_secs(15));

    astra.paste_and_submit("/help");
    astra.wait_for_screen("command browser actions", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Featured") && screen.contains("Enter insert · Esc close")
    });
    astra.record_frame("Command browser");
    astra.write(b"/");
    astra.wait_for("│› /", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Tab insert", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x15]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.write(b"\x1b[200~/session hstr\x1b[201~");
    astra.wait_for_screen(
        "fuzzy subcommand and keyboard actions",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("/session history") && screen.contains("Tab insert"),
    );
    astra.record_frame("Fuzzy subcommands");
    astra.write(b"\t");
    astra.wait_for("│› /session history", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x15]); // Ctrl+U clears the completed command without running it.
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.resize(24, 42);
    let draft = "检查 patch.rs";
    astra.write(format!("\x1b[200~{draft}\x1b[201~").as_bytes());
    astra.wait_for_screen(
        "42-column composer with CJK",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.lines().any(|line| {
                line.starts_with('╭') && line.ends_with('╮') && line.chars().count() == 42
            }) && screen.contains(draft)
        },
    );
    astra.record_frame("42-column composer");
    astra.resize(30, 100);
    astra.wait_for_screen("restored wide composer", UI_TRANSITION_TIMEOUT, |screen| {
        screen
            .lines()
            .any(|line| line.starts_with('╭') && line.ends_with('╮') && line.chars().count() == 100)
            && screen.contains(draft)
    });

    astra.write(&[0x0f]); // Ctrl+O
    astra.wait_for("Main conversation", UI_TRANSITION_TIMEOUT);
    astra.wait_for("· Transcript", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Enter details · / search", UI_TRANSITION_TIMEOUT);
    astra.record_frame("Transcript");

    astra.write(&[0x0f]); // Ctrl+O
    astra.wait_for(draft, UI_TRANSITION_TIMEOUT);

    astra.write(&[0x15]); // Ctrl+U clears the restored draft.
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/context");
    astra.wait_for_screen("Context inspector", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Context · partial evidence") && screen.contains("Tab focus")
    });
    astra.record_frame("Context inspector");
    astra.write(b"\x1b");
    astra.wait_for_screen(
        "chat restored after context",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("Message Astra") && !screen.contains("Context · partial evidence"),
    );
    astra.record_frame("Chat after closing context inspector");
    astra.paste_and_submit("/exit");
    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "Astra exit status: {status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_save_updates_composer_tips_in_the_current_terminal() {
    let _journey = pty_journey_lock().lock().await;
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), "http://127.0.0.1:9");
    astra.wait_for("· Tip", UI_TRANSITION_TIMEOUT);
    disable_tips_in_settings(&mut astra, home.path());
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

fn disable_tips_in_settings(astra: &mut PtyAstra, home: &std::path::Path) {
    astra.paste_and_submit("/config");
    astra.wait_for("Settings · type to filter", UI_TRANSITION_TIMEOUT);
    astra.write(b"tips");
    astra.wait_for("› Show terminal tips", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("› On", UI_TRANSITION_TIMEOUT);
    astra.write(b" ");
    astra.wait_for("› Off", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("› Show terminal tips", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for("Save changes?", UI_TRANSITION_TIMEOUT);
    astra.record_frame("Settings save");
    astra.write(b"\r");
    astra.wait_for("Saved config to", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen(
        "composer with tips disabled",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen
                .lines()
                .any(|line| line.contains("Message Astra") && !line.contains("· Tip"))
        },
    );
    let config = std::fs::read_to_string(home.join(".astra/config/runtime.toml")).unwrap();
    assert!(config.contains("show_tips = false"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_tool_failure_appears_once_in_the_live_and_settled_transcript() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use serde_json::json;

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start_with_held_orchestration(MockScenario::AgentThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.resize(48, 100);
    astra.paste_and_submit("Inspect the available tools.");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);

    for (id, tool, args) in [
        ("select", "tool_search", json!({"names":["unknown"]})),
        ("list", "list_dir", json!({"path":"."})),
    ] {
        mock.send_held_stream_event(json!({
            "type": "tool_call_start", "call_id": id, "tool": tool,
            "arguments":args.to_string(), "transport":"server_local", "run_id":"mock-run-agent-root"
        }));
    }
    let failure = json!({
        "type":"tool_call_end","call_id":"select","tool":"tool_search","status":"failed",
        "transport":"server_local","run_id":"mock-run-agent-root","duration_ms":71,
        "result":"No matching tool available"
    });
    mock.send_held_stream_event(failure.clone());
    astra.wait_for("Failed Load tools", UI_TRANSITION_TIMEOUT);
    mock.send_held_stream_event(failure);
    mock.send_held_stream_event(json!({
        "type":"tool_call_end","call_id":"list","tool":"list_dir","status":"ok",
        "transport":"server_local","run_id":"mock-run-agent-root","duration_ms":90,"result":"src"
    }));
    mock.send_held_stream_event(json!({
        "type":"text_delta", "content":"Batch settled.", "model_item_id":"model-after-tools"
    }));
    astra.wait_for("Batch settled.", UI_TRANSITION_TIMEOUT);
    let live = astra.current_screen();
    assert_eq!(live.matches("Failed Load tools").count(), 1, "{live}");
    astra.resize(52, 112);
    mock.release_held_response();
    astra.wait_for(" total", UI_TRANSITION_TIMEOUT);
    let screen = astra.current_screen();
    assert_eq!(screen.matches("Failed Load tools").count(), 1, "{screen}");
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_reasoning_keeps_the_streamed_sentence_together_in_a_real_pty() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start_with_held_orchestration(MockScenario::AgentThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.resize(48, 100);
    astra.paste_and_submit("Start the review.");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);

    let send = |kind: &str, content: &str| {
        mock.send_held_stream_event(serde_json::json!({
            "type": kind, "content": content, "model_item_id": "model-attempt-A"
        }));
    };
    send("text_delta", "Can");
    astra.wait_for("Can", UI_TRANSITION_TIMEOUT);
    send("reasoning_delta", "check");
    send("text_delta", " I");
    send("reasoning_delta", " the result");
    send("reasoning_done", "");
    send("text_delta", " help?");
    astra.wait_for_screen("one continuous reply", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Can I help?")
    });
    mock.release_held_response();
    astra.wait_for_screen("settled reply", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains(" total")
            && screen.contains("Can I help?")
            && screen.matches("Thought").count() == 1
            && screen.contains("Thought · 1 line")
    });
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settled_explain_report_expands_evidence_and_prepares_a_follow_up() {
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/explain on");
    astra.wait_for("Explain on · report after each turn", UI_TRANSITION_TIMEOUT);
    let question = "记录本次执行的证据。";
    astra.paste_and_submit(question);
    astra.wait_for_screen(
        "question, sending state, and composer share the first frame",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains(question)
                && screen.contains("Sending")
                && screen.contains("Message Astra")
        },
    );
    astra.record_frame("First frame after submit");
    assert!(!astra.current_screen().contains("Explain Analyze"));

    mock.release_held_response();
    astra.wait_for(
        "Explain Analyze · Completed · 1.2s wall",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for("Explain Analyze HTML report ready", UI_TRANSITION_TIMEOUT);
    let settled = astra.current_screen();
    let lines = settled.lines().collect::<Vec<_>>();
    let submitted = lines
        .iter()
        .position(|line| line.contains(question))
        .expect("visible user question");
    let reply = lines
        .iter()
        .enumerate()
        .skip(submitted + 1)
        .find_map(|(index, line)| line.trim_start().starts_with("Astra").then_some(index))
        .expect("visible assistant reply");
    let user_heading = lines[..submitted].last().expect("visible user heading");
    let reply_heading = lines[reply];
    assert_eq!(
        user_heading.find("You"),
        reply_heading.find("Astra"),
        "{settled}"
    );
    for (line, speaker) in [(*user_heading, "You  "), (reply_heading, "Astra  ")] {
        let time = line
            .trim_start()
            .strip_prefix(speaker)
            .expect("speaker heading and timestamp");
        chrono::NaiveTime::parse_from_str(time, "%H:%M:%S").expect("readable local time");
    }
    astra.record_frame("Settled exchange with both timestamps");
    let mut blank = 0;
    for line in &lines[submitted + 1..reply] {
        if line.trim().is_empty() {
            blank += 1;
            assert!(
                blank <= 1,
                "extra vertical space in a short question and answer:\n{settled}"
            );
        } else {
            blank = 0;
        }
    }
    astra.paste_and_submit("/explain report");
    astra.wait_for_screen("settled report", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Explain · mock-run-1")
            && screen.contains("Provider answer")
            && screen.contains("Enter evidence")
    });
    astra.write(b"\r");
    astra.wait_for(
        "provider reported · in 120 · out 8 tokens",
        UI_TRANSITION_TIMEOUT,
    );
    astra.record_frame("Explain evidence");
    astra.write(b"a");
    astra.wait_for(
        "About the Explain report for run mock-run-1 and turn mock-run-1-turn",
        UI_TRANSITION_TIMEOUT,
    );
    assert_eq!(
        mock.received_requests().len(),
        1,
        "asking starts with an editable draft"
    );
    astra.paste_and_submit("Which call took the longest?");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    loop {
        let requests = mock.received_requests();
        if let Some(request) = requests.get(1) {
            let message = request["message"].as_str().expect("follow-up message");
            assert!(message.contains("mock-run-1 and turn mock-run-1-turn"));
            assert!(message.contains("Which call took the longest?"));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "follow-up did not reach the server"
        );
        astra.receive(Duration::from_millis(50));
    }
    mock.release_held_response();
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_before_first_message_is_restored_on_local_resume() {
    check_prebound_name(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_before_work_start_is_restored_on_local_resume() {
    check_prebound_name(true).await;
}

async fn check_prebound_name(start_work: bool) {
    let _journey = pty_journey_lock().lock().await;
    let routes = axum::Router::new().route(
        "/v1/works/session-bindings/mock-session",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"overview":{"work_id":"work-1"}}))
        }),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_routes(
        astra_cli::cli::mock_llm::MockScenario::Slow,
        routes,
    )
    .await
    .expect("start scripted LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let title = b"\x1b]0;triage notes\x1b\\";
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/rename triage notes");
    astra.wait_for("Named new session triage notes", UI_TRANSITION_TIMEOUT);
    assert!(
        astra
            .output
            .windows(title.len())
            .any(|bytes| bytes == title)
    );
    assert!(mock.received_requests().is_empty());

    if start_work {
        astra.paste_and_submit("/work start investigate the incident");
        astra.wait_for("Work started · work-1", UI_TRANSITION_TIMEOUT);
    }
    astra.paste_and_submit("start the named session");
    astra.wait_for("successfully.", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());

    let mut resumed = PtyAstra::spawn_with_config(
        home.path(),
        &mock.base_url,
        "mock-model",
        "",
        &["--resume", "mock-session"],
    );
    resumed.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    assert!(
        resumed
            .output
            .windows(title.len())
            .any(|bytes| bytes == title)
    );
    resumed.paste_and_submit("/exit");
    assert!(resumed.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exit_after_a_completed_turn_prints_a_copyable_resume_command() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start(
        astra_cli::cli::mock_llm::MockScenario::Slow,
    )
    .await
    .expect("start scripted LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("create_a_resumable_session");
    astra.wait_for("successfully.", Duration::from_secs(10));
    // The completion text can be painted before the input surface has
    // returned to its idle state. Synchronize on the actual prompt before
    // injecting /exit so a loaded workspace cannot race the command parser.
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");

    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "Astra exit status: {status}");
    let output = String::from_utf8_lossy(&astra.output);
    assert!(output.contains("Resume this session with:"), "{output}");
    assert!(output.contains("astra --resume mock-session"), "{output}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_status_shortcut_keeps_the_draft_until_the_user_sends_it() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let _journey = pty_journey_lock().lock().await;
    let checks = Arc::new(AtomicUsize::new(0));
    let first_started = Arc::new(tokio::sync::Notify::new());
    let release_first = Arc::new(tokio::sync::Notify::new());
    let count = checks.clone();
    let started = first_started.clone();
    let release = release_first.clone();
    let routes = axum::Router::new().route(
        "/sessions/mock-session/cancel",
        axum::routing::get(move |headers: axum::http::HeaderMap| {
            let count = count.clone();
            let started = started.clone();
            let release = release.clone();
            async move {
                assert_eq!(headers["authorization"], "Bearer pty-journey-token");
                let ready = count.fetch_add(1, Ordering::SeqCst) > 0;
                if !ready {
                    started.notify_one();
                    release.notified().await;
                }
                axum::Json(serde_json::json!({
                    "session_id": "mock-session", "status":"active", "execution_settled":ready,
                    "execution_blocker": if ready { None } else { Some("unresolved_tool") }
                }))
            }
        }),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(routes)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("open this conversation");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/session status details");
    astra.wait_for("when this turn finishes", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for(
        "No model or tool diagnostics for the last turn on this device.",
        UI_TRANSITION_TIMEOUT,
    );
    assert_eq!(checks.load(Ordering::SeqCst), 0);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~continue from here\x1b[201~");
    astra.wait_for("continue from here", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1bs");
    tokio::time::timeout(UI_TRANSITION_TIMEOUT, first_started.notified())
        .await
        .unwrap();
    // The edited draft proves the second shortcut was handled before we release the first GET.
    astra.write(b"\x1bs!");
    astra.wait_for("continue from here!", UI_TRANSITION_TIMEOUT);
    release_first.notify_one();
    astra.wait_for("no confirmed outcome", UI_TRANSITION_TIMEOUT);
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    astra.write(b"\x7f\x1bs");
    astra.wait_for_screen(
        "ready with the same draft",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("ready for your next message")
                && screen.contains("› continue from here")
        },
    );
    assert_eq!(mock.received_requests().len(), 1);
    assert_eq!(checks.load(Ordering::SeqCst), 2);
    assert!(mock.cancellation_requests().is_empty());
    astra.write(b"\r");
    mock.release_held_response();
    astra.wait_for("(turn 2)", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests()[1]["message"], "continue from here");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_session_sends_a_busy_followup_after_the_run_finishes() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::DisconnectThenBusyThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("original task");
    astra.wait_for(
        "The connection to the task was interrupted",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("follow-up");
    astra.wait_for("The session is busy", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 2);
    assert!(mock.cancellation_requests().is_empty());

    astra.write(b"\x03"); // Ctrl+C stops this unadmitted turn.
    astra.wait_for("Stopped waiting", UI_TRANSITION_TIMEOUT);
    // The transcript can already contain "› follow-up" while the input
    // restoration is queued. Wait for the bordered composer itself.
    astra.wait_for("│› follow-up", UI_TRANSITION_TIMEOUT);
    assert!(mock.cancellation_requests().is_empty());
    astra.write(b"\r");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().len() < 3 {
        assert!(
            Instant::now() < deadline,
            "follow-up was not resent\n{}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    mock.finish_disconnected_run();
    astra.wait_for(
        "Message received after the session became available",
        Duration::from_secs(25),
    );
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0]["message"], "original task");
    assert_eq!(requests[1]["message"], "follow-up");
    assert_eq!(requests[2]["message"], "follow-up");
    assert_eq!(requests[3]["message"], "follow-up");
    assert!(mock.cancellation_requests().is_empty());

    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_followup_survives_a_rotation_in_another_process() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::DisconnectThenBusyThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let store =
        astra_credentials::CredentialStore::with_path(home.path().join(".astra/credentials.json"));
    store
        .mutate(|credentials| {
            let profile = credentials.profiles.get_mut("pty-journey").unwrap();
            profile.auth_generation = Some("original-login".into());
            profile.refresh_token = Some("original-refresh".into());
        })
        .unwrap();
    let mut astra = PtyAstra::spawn_with_config(home.path(), &mock.base_url, "mock-model", "", &[]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("original task");
    astra.wait_for(
        "The connection to the task was interrupted",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("queued follow-up");
    astra.wait_for("The session is busy", UI_TRANSITION_TIMEOUT);

    // The process running the TUI is separate. Persist the same result that a
    // successful refresh publishes; issuer and cross-process settlement are
    // exercised in the credential owner's integration test.
    store
        .mutate(|credentials| {
            let profile = credentials.profiles.get_mut("pty-journey").unwrap();
            profile.access_token = Some("rotated-access".into());
            profile.refresh_token = Some("rotated-refresh".into());
        })
        .unwrap();
    mock.finish_disconnected_run();
    astra.wait_for(
        "Message received after the session became available",
        Duration::from_secs(25),
    );
    let requests = mock.received_requests();
    assert_eq!(requests[0]["message"], "original task");
    assert!(
        requests[1..]
            .iter()
            .all(|request| request["message"] == "queued follow-up")
    );
    assert!(mock.cancellation_requests().is_empty());
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_followup_stays_with_the_original_login() {
    use astra_cli::cli::mock_llm::MockLlmServer;

    let _journey = pty_journey_lock().lock().await;
    for replace_login in [false, true] {
        let mock = MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .unwrap();
        let home = tempfile::tempdir().unwrap();
        seed_trusted_workspace(home.path());
        seed_account(home.path());
        let store = astra_credentials::CredentialStore::with_path(
            home.path().join(".astra/credentials.json"),
        );
        store
            .mutate(|credentials| {
                credentials
                    .profiles
                    .get_mut("pty-journey")
                    .unwrap()
                    .auth_generation = Some("original-login".into());
            })
            .unwrap();
        let mut astra =
            PtyAstra::spawn_with_config(home.path(), &mock.base_url, "mock-model", "", &[]);
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
        astra.paste_and_submit("original task");
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        while mock.received_requests().is_empty() {
            assert!(Instant::now() < deadline, "original task did not start");
            astra.receive(Duration::from_millis(25));
            tokio::task::yield_now().await;
        }
        astra.write(b"\x1b[200~queued private follow-up\x1b[201~\x11");
        astra.wait_for("queued private follow-up", UI_TRANSITION_TIMEOUT);
        store
            .mutate(|credentials| {
                let profile = credentials.profiles.get_mut("pty-journey").unwrap();
                profile.access_token = Some("changed-access".into());
                if replace_login {
                    profile.auth_generation = Some("replacement-login".into());
                }
            })
            .unwrap();
        mock.release_held_response();
        if replace_login {
            astra.wait_for_screen("retained follow-up", UI_TRANSITION_TIMEOUT, |screen| {
                screen
                    .lines()
                    .any(|line| line.contains("│› queued private follow-up"))
            });
            assert_eq!(
                mock.received_requests().len(),
                1,
                "queued follow-up was sent under a different login"
            );
        } else {
            let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
            while mock.received_requests().len() < 2 {
                assert!(
                    Instant::now() < deadline,
                    "same-login rotation blocked the queued message\n{}",
                    astra.screen_diagnostic()
                );
                astra.receive(Duration::from_millis(25));
                tokio::task::yield_now().await;
            }
            assert_eq!(
                mock.received_requests()[1]["message"],
                "queued private follow-up"
            );
        }
        astra.signal(nix::sys::signal::Signal::SIGHUP);
        assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn busy_followup_keeps_previous_run_controls_available() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::DisconnectThenBusyThenComplete)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("original task");
    astra.wait_for(
        "The connection to the task was interrupted",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("follow-up");
    astra.wait_for("The session is busy", UI_TRANSITION_TIMEOUT);

    // A partial tree may wake a speculative retry even though admission is
    // still busy. Exercise controls after that second rejection as well.
    mock.omit_disconnected_run_from_next_snapshot();
    let deadline = Instant::now() + Duration::from_secs(20);
    while mock.received_requests().len() < 3 {
        assert!(Instant::now() < deadline, "the first retry was not sent");
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    let reads = mock.run_tree_read_count();
    let refresh_deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.run_tree_read_count() == reads {
        assert!(
            Instant::now() < refresh_deadline,
            "the second busy wait did not refresh"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }

    astra.write(&[0x07]); // Ctrl+G opens the existing Run's workbench.
    astra.wait_for("Agent runs", UI_TRANSITION_TIMEOUT);
    astra.wait_for("X stop", UI_TRANSITION_TIMEOUT);
    astra.write(b"x");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.cancellation_requests().is_empty() {
        assert!(
            Instant::now() < deadline,
            "cancel not received: {}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.cancellation_requests(), ["mock-run-1"]);
    mock.finish_disconnected_run();
    astra.write(b"\x1b");
    astra.wait_for(
        "Message received after the session became available",
        Duration::from_secs(25),
    );
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[1]["message"], "follow-up");
    assert_eq!(requests[2]["message"], "follow-up");
    assert_eq!(requests[3]["message"], "follow-up");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writer_busy_followup_remains_queued_until_release() {
    hidden_busy_followup_remains_queued_until_release(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncated_busy_followup_remains_queued_until_release() {
    hidden_busy_followup_remains_queued_until_release(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_followup_wakes_on_a_scoped_capacity_notice() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use axum::{
        Router,
        extract::Query,
        response::sse::{Event, Sse},
        routing::get,
    };
    use futures_util::StreamExt;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let _journey = pty_journey_lock().lock().await;
    let (released, _) = tokio::sync::broadcast::channel::<()>(8);
    let subscribed = Arc::new(AtomicBool::new(false));
    let notice_tx = released.clone();
    let notice_subscribed = Arc::clone(&subscribed);
    let routes = Router::new().route(
        "/sessions/{session_id}/runs/admissions",
        get(move |Query(params): Query<std::collections::HashMap<String, String>>| {
            let events = notice_tx.subscribe();
            let include = params.get("include_capacity").is_some_and(|value| value == "true");
            let notice_subscribed = Arc::clone(&notice_subscribed);
            async move {
                if include {
                    notice_subscribed.store(true, Ordering::Release);
                }
                let ready = futures_util::stream::once(async {
                    Ok::<_, std::convert::Infallible>(Event::default().data(r#"{"type":"run_observation_ready"}"#))
                });
                let notices = futures_util::stream::unfold(events, move |mut events| async move {
                    loop {
                        events.recv().await.ok()?;
                        if include {
                            return Some((Ok::<_, std::convert::Infallible>(Event::default().data(
                                r#"{"type":"run_observation_notice","event":"capacity_changed"}"#,
                            )), events));
                        }
                    }
                });
                Sse::new(ready.chain(notices))
            }
        }),
    );
    let mock = MockLlmServer::start_with_routes(
        MockScenario::DisconnectThenHiddenBusy { writer: true },
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("original task");
    astra.wait_for(
        "The connection to the task was interrupted",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("follow-up");
    astra.wait_for("The session is busy", UI_TRANSITION_TIMEOUT);
    let deadline = Instant::now() + Duration::from_secs(15);
    while mock.busy_rejection_count() < 3 || !subscribed.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "queued observer did not subscribe"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    mock.finish_disconnected_run();
    released.send(()).unwrap();
    astra.wait_for(
        "Message received after the session became available",
        Duration::from_secs(5),
    );
    assert!(mock.cancellation_requests().is_empty());
    assert!(
        mock.received_requests()[1..]
            .iter()
            .all(|request| request["message"] == "follow-up")
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

async fn hidden_busy_followup_remains_queued_until_release(writer: bool) {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::DisconnectThenHiddenBusy { writer })
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("original task");
    astra.wait_for(
        "The connection to the task was interrupted",
        UI_TRANSITION_TIMEOUT,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("follow-up");
    astra.wait_for("The session is busy", UI_TRANSITION_TIMEOUT);
    let deadline = Instant::now() + Duration::from_secs(30);
    while mock.busy_rejection_count() < 3 {
        assert!(
            Instant::now() < deadline,
            "queued message stopped retrying for hidden blocker (writer={writer})"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    let reads = mock.run_tree_read_count();
    let no_extra_reads_until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < no_extra_reads_until {
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(
        mock.run_tree_read_count(),
        reads,
        "a persistent hidden blocker must not trigger accelerated polling"
    );
    mock.finish_disconnected_run();
    astra.wait_for(
        "Message received after the session became available",
        Duration::from_secs(30),
    );
    let requests = mock.received_requests();
    assert!(requests.len() >= 5);
    assert!(
        requests[1..]
            .iter()
            .all(|request| request["message"] == "follow-up")
    );
    assert!(mock.cancellation_requests().is_empty());
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sending_keeps_composer_editable_during_workspace_probe() {
    use std::os::unix::fs::PermissionsExt;
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .unwrap();
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    seed_trusted_workspace(root);
    PtyAstra::seed_standalone_profile(root);
    let git = root.join("git");
    std::fs::write(
        &git,
        r#"#!/bin/sh
if [ "$3" = "--git-common-dir" ]; then
    touch "$HOME/probing"
    n=0
    while [ ! -f "$HOME/release" ] && [ "$n" -lt 300 ]; do
        sleep 0.05
        n=$((n+1))
    done
fi
exit 1
"#,
    )
    .unwrap();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o700)).unwrap();
    let inherited = std::env::var_os("PATH").unwrap_or_default();
    let path = std::env::join_paths(
        std::iter::once(root.to_owned()).chain(std::env::split_paths(&inherited)),
    )
    .unwrap();
    let mut astra = PtyAstra::spawn_with_env(
        root,
        &mock.base_url,
        "pty-journey-token",
        &["--model", "mock-model"],
        &[("PATH", &path)],
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("first request");
    astra.wait_for_screen("pending Git probe", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Sending") && root.join("probing").exists()
    });
    astra.write(b"next drafx");
    astra.wait_for("next drafx", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x7ft");
    astra.wait_for("next draft", UI_TRANSITION_TIMEOUT);
    assert!(mock.received_requests().is_empty());
    std::fs::write(root.join("release"), "").unwrap();
    mock.release_held_response();
    // The PTY can split a redraw between the usage receipt and the composer.
    astra.wait_for_screen(
        "completed turn with intact draft",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("total ·") && screen.contains("next draft"),
    );
    assert_eq!(mock.received_requests()[0]["message"], "first request");
    astra.write(b"\x15");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

fn spawn_with_clipboard(
    home: &std::path::Path,
    api_url: &str,
    command: &str,
    script: &str,
    ssh: bool,
) -> PtyAstra {
    use std::ffi::OsStr;
    use std::os::unix::fs::PermissionsExt;

    PtyAstra::seed_standalone_profile(home);
    let bin = home.join("clipboard-bin");
    std::fs::create_dir(&bin).unwrap();
    let clipboard = bin.join(command);
    std::fs::write(&clipboard, script).unwrap();
    std::fs::set_permissions(&clipboard, std::fs::Permissions::from_mode(0o700)).unwrap();
    let inherited_path = std::env::var_os("PATH").unwrap_or_default();
    let path =
        std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&inherited_path)))
            .unwrap();
    PtyAstra::spawn_with_env(
        home,
        api_url,
        "pty-journey-token",
        &["--model", "mock-model"],
        &[
            ("PATH", path.as_os_str()),
            ("WAYLAND_DISPLAY", OsStr::new("test")),
            ("SSH_TTY", OsStr::new(if ssh { "/dev/pts/1" } else { "" })),
        ],
    )
}

const PASTE_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_image_paste_reports_while_clipboard_read_is_pending() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::Slow).await.unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let gate = home.path().join("pending");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&gate)
            .status()
            .unwrap()
            .success()
    );
    let command = if cfg!(target_os = "macos") {
        "osascript"
    } else {
        "wl-paste"
    };
    let mut astra = spawn_with_clipboard(
        home.path(),
        &mock.base_url,
        command,
        &format!("#!/bin/sh\nexec /bin/cat '{}'\n", gate.display()),
        false,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~Check: \x1b[201~");
    astra.write(b"\x16");
    astra.wait_for("Reading image", UI_TRANSITION_TIMEOUT);
    for (index, input) in [
        b"\x1b[200~/tmp/a.png compare b.png\x1b[201~".as_slice(),
        b"\x16",
    ]
    .into_iter()
    .enumerate()
    {
        astra.write(input);
        astra.wait_for_screen("immediate busy notice", UI_TRANSITION_TIMEOUT, |screen| {
            screen.contains("Reading image")
                && screen.matches("An image is still loading").count() > index
        });
    }
    astra.wait_for("Check: /tmp/a.png compare b.png", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_screen("read cancelled", UI_TRANSITION_TIMEOUT, |screen| {
        !screen.contains("Reading image")
    });
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn image_path_paste_keeps_text_while_an_image_draft_is_parked() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::Slow).await.unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let image = home.path().join("parked.png");
    std::fs::write(&image, STANDARD.decode(PASTE_PNG).unwrap()).unwrap();
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("earlier");
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(format!("\x1b[200~{}\x1b[201~", image.display()).as_bytes());
    astra.wait_for("[Image #1", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[A");
    astra.write(b"\x1b[200~ /tmp/a.png compare b.png\x1b[201~");
    astra.wait_for("Another draft has images", UI_TRANSITION_TIMEOUT);
    astra.wait_for("earlier /tmp/a.png compare b.png", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[B");
    astra.write(b"\x18");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pasted_image_paths_attach_images_before_sending() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::SlowWithFirstAnswer("Images received."))
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let screenshot = home.path().join(r"pasted-image\clipboard.png");
    let shell_interpretation = home.path().join("pasted-imageclipboard.png");
    let saved_image = home.path().join("saved screenshot.png");
    let bytes = STANDARD.decode(PASTE_PNG).unwrap();
    for image in [&screenshot, &saved_image] {
        std::fs::write(image, &bytes).unwrap();
    }
    std::fs::write(shell_interpretation, b"not an image").unwrap();

    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(format!("\x1b[200~{}\x1b[201~", screenshot.display()).as_bytes());
    astra.wait_for("Ambiguous image path", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x15");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(format!("\x1b[200~'{}'\x1b[201~", screenshot.display()).as_bytes());
    astra.wait_for("[Image #1", UI_TRANSITION_TIMEOUT);

    let escaped_path = saved_image.to_string_lossy().replace(' ', "\\ ");
    astra.write(format!("\x1b[200~{escaped_path}\x1b[201~").as_bytes());
    astra.wait_for("[Image #2", UI_TRANSITION_TIMEOUT);
    astra.write(format!("\x1b[200~{}\x1b[201~", saved_image.display()).as_bytes());
    astra.wait_for("[Image #3", UI_TRANSITION_TIMEOUT);

    let uri = url::Url::from_file_path(&saved_image).unwrap();
    astra.write(format!("\x1b[200~{uri}\x1b[201~").as_bytes());
    astra.wait_for("[Image #4", UI_TRANSITION_TIMEOUT);
    assert!(mock.received_requests().is_empty());

    astra.paste_and_submit("Read the images.");
    astra.wait_for("Images received.", UI_TRANSITION_TIMEOUT);
    let requests = mock.received_requests();
    let request = requests
        .iter()
        .find(|request| request["message"] == "Read the images.")
        .expect("ordinary text paste still submits the typed message");
    let image_part = serde_json::json!({
        "type": "image_url",
        "image_url": {"url": format!("data:image/png;base64,{PASTE_PNG}")},
    });
    assert_eq!(
        request["parts"],
        serde_json::json!([image_part, image_part, image_part, image_part])
    );
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_dot_escape_keeps_the_paste_editable_without_attaching_either_file() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::SlowWithFirstAnswer("Text received."))
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let literal = home.path().join(r"proof\.png");
    let decoded = home.path().join("proof.png");
    std::fs::write(
        &literal,
        STANDARD
            .decode("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7")
            .unwrap(),
    )
    .unwrap();
    std::fs::write(decoded, STANDARD.decode(PASTE_PNG).unwrap()).unwrap();

    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~Inspect: \x1b[201~");
    astra.write(format!("\x1b[200~{}\x1b[201~", literal.display()).as_bytes());
    astra.wait_for_screen("path decision", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Ambiguous image path") || screen.contains("[Image #1")
    });
    assert!(mock.received_requests().is_empty());
    astra.paste_and_submit(" as text");
    astra.wait_for("Text received.", UI_TRANSITION_TIMEOUT);
    let requests = mock.received_requests();
    assert!(requests[0]["parts"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(
        requests[0]["message"],
        format!("Inspect: {} as text", literal.display())
    );
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_image_path_paste_preserves_the_original_description() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::SlowWithFirstAnswer("Description received."))
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let description = format!(
        "{} is a diagram; compare expected.png",
        home.path().join("missing.png").display()
    );
    astra.write(b"\x1b[200~Please investigate: \x1b[201~");
    astra.write(format!("\x1b[200~{description}\x1b[201~").as_bytes());
    astra.wait_for_screen("paste handled", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Could not open the pasted image") || screen.contains("expected.png")
    });
    assert!(mock.received_requests().is_empty());
    astra.write(b"\r");
    astra.wait_for("Description received.", UI_TRANSITION_TIMEOUT);
    let requests = mock.received_requests();
    assert_eq!(
        requests[0]["message"],
        format!("Please investigate: {description}")
    );
    assert!(requests[0]["parts"].as_array().is_none_or(Vec::is_empty));
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn image_path_paste_stays_text_in_a_command_draft() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::SlowWithFirstAnswer("Unexpected chat."))
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let image = home.path().join("image-argument.png");
    std::fs::write(&image, STANDARD.decode(PASTE_PNG).unwrap()).unwrap();
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    for command in ["!file ", "/model "] {
        astra.write(format!("\x1b[200~{command}\x1b[201~").as_bytes());
        astra.wait_for(command.trim(), UI_TRANSITION_TIMEOUT);
        astra.write(format!("\x1b[200~{}\x1b[201~", image.display()).as_bytes());
        astra.wait_for_screen(
            "file path remains a command argument",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen.contains("image-argument.png")
                    && screen.contains(command.trim())
                    && !screen.contains("[Image #")
            },
        );
        astra.write(b"\x15");
        astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    }
    assert!(mock.received_requests().is_empty());
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn image_paste_preserves_annotations_and_rejects_busy_attachments() {
    use astra_cli::cli::mock_llm::MockLlmServer;
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start_with_held_slow_answer(axum::Router::new(), "Working.")
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let file = home.path().join("probe.png");
    std::fs::write(&file, STANDARD.decode(PASTE_PNG).unwrap()).unwrap();
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"Inspect: ");
    let annotated = format!("{} # keep this text", file.display());
    astra.write(format!("\x1b[200~{annotated}\x1b[201~").as_bytes());
    astra.wait_for("keep this text", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~/tmp/while-running.png\x1b[201~");
    astra.wait_for(
        "Paste the image after the current turn finishes.",
        UI_TRANSITION_TIMEOUT,
    );
    mock.release_held_response();
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    let requests = mock.received_requests();
    assert_eq!(requests[0]["message"], format!("Inspect: {annotated}"));
    assert!(requests[0]["parts"].as_array().is_none_or(Vec::is_empty));
    astra.wait_for("/tmp/while-running.png", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x15");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_chat_keeps_the_entire_completed_reply_in_a_tall_terminal() {
    static ANSWER: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| (1..=80).map(|i| format!("- Evidence {i:02}\n")).collect());
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_answer(
        axum::Router::new(),
        &ANSWER,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.resize(100, 100);
    astra.paste_and_submit("List the evidence.");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for_screen("complete inline reply", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Evidence 80") && screen.contains(" total")
    });
    let screen = astra.current_screen();
    let evidence: Vec<_> = screen
        .lines()
        .filter_map(|line| line.split_once("Evidence ").map(|(_, n)| n.trim()))
        .collect();
    assert_eq!(
        evidence,
        (1..=80).map(|i| format!("{i:02}")).collect::<Vec<_>>(),
        "{screen}"
    );
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn escape_closes_the_menu_before_cancelling_a_pending_clipboard_read() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::Slow).await.unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = spawn_with_clipboard(
        home.path(),
        &mock.base_url,
        "wl-paste",
        "#!/bin/sh\nexec /bin/sleep 10\n",
        false,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"/");
    astra.wait_for("Tab insert", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x16");
    astra.wait_for_screen("pending paste with menu", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Tab insert") && screen.contains("Reading image")
    });
    astra.write(b"\x1b");
    astra.wait_for_screen(
        "draft after menu dismissal",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            !screen.contains("Tab insert")
                && screen.contains("│› /")
                && screen.contains("Reading image")
        },
    );
    astra.write(b"\x1b");
    astra.wait_for_screen("discarded draft", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Message Astra") && !screen.contains("Reading image")
    });
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_uses_the_cleaned_ordinary_root_answer() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_answer(
        axum::Router::new(),
        "Visible completed answer.<think>private draft</think>",
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = spawn_with_clipboard(
        home.path(),
        &mock.base_url,
        "wl-copy",
        "#!/bin/sh\nexec /bin/cat > \"$HOME/copied-answer\"\n",
        false,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Report the saved result.");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for("Visible completed answer.", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    let screen = astra.current_screen();
    assert!(screen.contains("Visible completed answer."), "{screen}");
    assert!(!screen.contains("private draft"), "{screen}");
    astra.paste_and_submit("/copy");
    astra.wait_for("Copied ", UI_TRANSITION_TIMEOUT);
    assert_eq!(
        std::fs::read(home.path().join("copied-answer")).unwrap(),
        b"Visible completed answer."
    );
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_over_ssh_sends_one_terminal_request_without_claiming_delivery() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let _journey = pty_journey_lock().lock().await;
    let answer = "SSH 复制成功。";
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_answer(
        axum::Router::new(),
        "SSH 复制成功。<think>hidden</think>",
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    // A working remote desktop helper must not swallow the user's copy.
    let mut astra = spawn_with_clipboard(
        home.path(),
        &mock.base_url,
        "wl-copy",
        "#!/bin/sh\nexec /bin/cat > \"$HOME/wrong-desktop\"\n",
        true,
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Report the saved result.");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for(answer, UI_TRANSITION_TIMEOUT);
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    assert!(!astra.output.windows(5).any(|b| b == b"\x1b]52;"));
    astra.paste_and_submit("/copy");
    astra.wait_for("Sent to terminal clipboard", UI_TRANSITION_TIMEOUT);
    let sequence = format!("\x1b]52;c;{}\x07", STANDARD.encode(answer));
    let raw = String::from_utf8_lossy(&astra.output);
    assert_eq!(raw.matches("\x1b]52;").count(), 1);
    assert!(raw.contains(&sequence));
    assert!(!home.path().join("wrong-desktop").exists());
    let screen = astra.current_screen();
    assert!(
        !screen.contains("Copied the") && !screen.contains("hidden"),
        "{screen}"
    );
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

fn send_prompt_record(
    mock: &astra_cli::cli::mock_llm::MockLlmServer,
    run: &str,
    prompt: astra_turn_core::context_assembly_trace::SystemPromptBreakdown,
) {
    mock.send_held_stream_event(serde_json::json!({
        "type":"context_meta","run_id":run,
        "context_manifest_trace":{"request_identity":{
            "request_id":run,"request_hash":"mock","round":1,"attempt":0
        }},
        "system_prompt_breakdown":prompt
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_context_shows_prompt_excerpts_and_prepares_a_fresh_read() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};
    use astra_turn_core::context_assembly_trace::{MemoryInjection, SystemPromptBreakdown};
    use serde_json::json;

    let _journey = pty_journey_lock().lock().await;
    let routes = axum::Router::new().route("/memory/expand/release-note",
        axum::routing::get(|| async { axum::Json(json!({"memory_id":"release-note","memory_type":"semantic","content":"Current release decision"})) }));
    let mock = MockLlmServer::start_with_held_orchestration_and_routes(
        MockScenario::AgentThenComplete,
        false,
        routes,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/memory context");
    astra.wait_for("No prompt record", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b");
    astra.wait_for_absent("No prompt record", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Check the release notes.");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);
    let prompt = SystemPromptBreakdown {
        memory_opening_issue: Some("Preferences · The memory check timed out.".into()),
        memory_admission_recorded: true,
        repository_memories: vec![MemoryInjection {
            excerpt_sha256: None,
            is_topic: true,
            memory_id: "release-note".into(),
            memory_type: "semantic".into(),
            content_preview: "Ship in pairs".into(),
            tokens: 14,
            relevance_score: 0.0,
        }],
        ..Default::default()
    };
    send_prompt_record(&mock, "mock-run-agent-root", prompt);
    // Observe a subsequent event before releasing the terminal response.
    mock.send_held_stream_event(json!({"type":"text_delta","content":" Review received."}));
    astra.wait_for("Review received", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/memory context");
    astra.wait_for("Ship in pairs", UI_TRANSITION_TIMEOUT);
    assert!(astra.current_screen().contains("timed out"));
    assert!(astra.current_screen().contains("Topic preview"));
    astra.write(b"\r");
    astra.wait_for("/memory show -- release-note", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("Current release decision", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 1);
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_organization_uses_one_normal_turn_after_the_active_chat() {
    use astra_turn_core::context_assembly_trace::{
        MemoryOrganizationCoverage, SystemPromptBreakdown,
    };
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/memory organize");
    astra.wait_for("Start or resume a conversation", UI_TRANSITION_TIMEOUT);
    assert!(mock.received_requests().is_empty());

    let wait_for_requests = |astra: &mut PtyAstra, count: usize| {
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        while mock.received_requests().len() < count {
            assert!(Instant::now() < deadline, "{}", astra.screen_diagnostic());
            astra.receive(Duration::from_millis(50));
        }
    };
    astra.paste_and_submit("We use short release notes for Juniper.");
    wait_for_requests(&mut astra, 1);
    astra.paste_and_submit("/memory organize");
    astra.wait_for("Command queued · after current work", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 1);
    mock.release_held_response();
    wait_for_requests(&mut astra, 2);
    let requests = mock.received_requests();
    assert_eq!(requests.len(), 2);
    let organization = &requests[1];
    assert_eq!(
        organization["message"],
        astra_prompts::memory_types::ORGANIZE_MEMORY_REQUEST
    );
    assert_eq!(organization["allow_tools"], serde_json::json!(["memory"]));
    assert_eq!(organization["allow_skills"], serde_json::json!([]));
    assert_eq!(
        organization["execution_policy"]["turn_intent"],
        "fixed_default"
    );
    assert_eq!(
        organization["context"]["edge_profile"]["memory_organization"],
        true
    );
    assert!(
        requests[0]["context"]["edge_profile"]
            .get("memory_organization")
            .is_none()
    );
    send_prompt_record(
        &mock,
        "mock-run-2",
        SystemPromptBreakdown {
            memory_admission_recorded: true,
            memory_organization: Some(MemoryOrganizationCoverage {
                user_messages: 1,
                history_limited: false,
                notes_limited: true,
            }),
            ..Default::default()
        },
    );
    mock.release_held_response();
    astra.wait_for(
        "1 user message · 0 saved previews (partial view)",
        UI_TRANSITION_TIMEOUT,
    );
    assert!(astra.current_screen().contains("/memory context"));
    assert_eq!(mock.received_requests().len(), 2);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_distinguishes_idle_command_feedback_from_a_running_turn() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _journey = pty_journey_lock().lock().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let routes = axum::Router::new().route(
        "/sessions/mock-session/context:compact",
        axum::routing::post(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async {
                axum::Json(serde_json::json!({
                    "run_id": "manual-compact", "status": "unchanged",
                    "tokens_before": 123, "tokens_after": 123, "messages_removed": 0,
                    "canonical_context_cursor": null
                }))
            }
        }),
    );
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(routes)
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/compact");
    astra.wait_for("no bound Server session", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Open a session.");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/compact");
    astra.wait_for("was not queued", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    astra.paste_and_submit("/compact");
    astra.wait_for("Context already compact", UI_TRANSITION_TIMEOUT);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock.received_requests().len(), 1);
    assert!(mock.cancellation_requests().is_empty());
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_o_opens_during_an_active_turn_and_receives_live_completion() {
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .expect("start scripted slow LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("complete_this_live_transcript_journey");
    astra.wait_for("Sending", UI_TRANSITION_TIMEOUT);

    astra.write(&[0x0f]); // Ctrl+O while the HTTP turn is still pending.
    astra.wait_for("Main conversation", UI_TRANSITION_TIMEOUT);
    astra.wait_for("· Transcript", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for("successfully.", Duration::from_secs(10));

    astra.write(&[0x0f]);
    astra.wait_for_absent("· Transcript", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Message Astra", Duration::from_secs(10));
    astra.paste_and_submit("/exit");
    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "Astra exit status: {status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exit_during_unbound_turn_reconciles_the_exact_run() {
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("Hold this task open.");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the task did not reach the provider"
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    astra.write(&[0x0f]);
    astra.wait_for("Transcript · Root · mock-session", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x0f]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    astra.wait_for_screen("exit or stopping", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Stopping") || screen.contains("Exiting")
    });
    mock.release_held_response();
    assert!(astra.wait_for_exit(Duration::from_secs(15)).success());
    assert_eq!(mock.cancellation_requests(), ["mock-run-1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn composer_arrows_edit_a_multiline_draft_before_history_recall() {
    use astra_cli::cli::mock_llm::{MockLlmServer, MockScenario};

    let _journey = pty_journey_lock().lock().await;
    let mock = MockLlmServer::start(MockScenario::SlowWithFirstAnswer("Received."))
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("Saved history entry");
    astra.wait_for("Received.", UI_TRANSITION_TIMEOUT);
    // The composer placeholder is also visible while a turn is running.
    astra.wait_for("total ·", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.write(b"\x1b[200~alpha ending\nbeta end\x1b[201~");
    astra.wait_for("beta end", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[D\x1b[A\x1b[A\x1b[200~!\x1b[201~");
    astra.write(b"\x1b[B\x1b[B\x1b[D\x1b[200~?\x1b[201~");
    astra.wait_for_screen("edited multiline draft", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("alpha e!nding") && screen.contains("beta en?d")
    });
    astra.write(b"\r");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.received_requests().len() < 2 {
        assert!(Instant::now() < deadline, "the edited draft was not sent");
        astra.receive(Duration::from_millis(50));
    }
    assert_eq!(
        mock.received_requests()[1]["message"],
        "alpha e!nding\nbeta en?d"
    );
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[A");
    astra.wait_for("│› alpha e!nding", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[B");
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    assert!(astra.wait_for_exit(UI_TRANSITION_TIMEOUT).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_o_replays_tool_history_after_a_real_tool_turn() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start(
        astra_cli::cli::mock_llm::MockScenario::ToolThenComplete,
    )
    .await
    .expect("start scripted tool LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("/allow prompt");
    astra.wait_for("Mode → Ask", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("exercise_tool_history_in_transcript");
    // The Server stream continues only after the real host has accepted and
    // executed its tool request and posted the exact callback.
    astra.wait_for("Approval · Write File", Duration::from_secs(10));
    astra.record_frame("Tool approval");
    astra.write(b"\r");
    astra.wait_for("wrote the requested file", Duration::from_secs(10));
    assert_committed_mock_write(&mock, home.path());

    astra.write(&[0x0f]); // Ctrl+O after the compact view observed the tool.
    astra.wait_for("Transcript · Root · mock-session", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Edited mock-output-astra-cli.txt", UI_TRANSITION_TIMEOUT);

    astra.write(&[0x0f]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit("/exit");
    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "Astra exit status: {status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_o_round_trip_preserves_a_live_tool_approval() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start(
        astra_cli::cli::mock_llm::MockScenario::ToolThenComplete,
    )
    .await
    .expect("start scripted tool LLM server");
    let home = tempfile::tempdir().expect("temporary isolated Astra home");
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);

    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("request_a_write_and_wait_for_my_approval");
    astra.wait_for("Approval · Write File", Duration::from_secs(10));

    astra.write(&[0x0f]); // Ctrl+O while approval owns the bottom pane.
    astra.wait_for_screen(
        "transcript with approval suspended",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            (screen.contains("Main conversation · Transcript")
                || screen.contains("Transcript · Root"))
                && screen.contains("Enter details · / search")
                && !screen.contains("Approval · Write File")
        },
    );
    assert!(
        mock.tool_results().is_empty(),
        "viewing transcript must not act on the tool"
    );

    astra.write(&[0x0f]);
    astra.wait_for("Approval · Write File", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r"); // The focused Yes action approves exactly this request.
    astra.wait_for("wrote the requested file", Duration::from_secs(10));
    assert_committed_mock_write(&mock, home.path());
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.paste_and_submit("/exit");
    let status = astra.wait_for_exit(Duration::from_secs(10));
    assert!(status.success(), "Astra exit status: {status}");
}

fn assert_committed_mock_write(
    mock: &astra_cli::cli::mock_llm::MockLlmServer,
    workspace: &std::path::Path,
) {
    assert_eq!(
        std::fs::read_to_string(workspace.join("mock-output-astra-cli.txt")).unwrap(),
        "Output from astra-cli\n",
    );
    assert_eq!(mock.received_requests().len(), 1, "no client continuation");
    let callbacks = mock.tool_results();
    assert_eq!(callbacks.len(), 1, "one validated write callback");
    assert_eq!(callbacks[0]["status"], "completed");
}

fn live_agent_client(api: &str, token: &str) -> reqwest::Client {
    astra_core::net::client_builder_for_target(api)
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        )]))
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap()
}

fn seed_live_agent_account(home: &std::path::Path, user_id: &str, token: &str) {
    seed_trusted_workspace(home);
    astra_credentials::CredentialStore::with_path(home.join(".astra/credentials.json"))
        .mutate(|credentials| {
            credentials.profiles.insert(
                "pty-journey".into(),
                astra_credentials::Profile {
                    account_id: Some(user_id.into()),
                    access_token: Some(token.into()),
                    ..Default::default()
                },
            );
        })
        .unwrap();
}

async fn live_agent_json(
    client: &reqwest::Client,
    api: &str,
    method: reqwest::Method,
    path: &str,
    body: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut request = client.request(method, format!("{api}{path}"));
    if let Some(body) = body {
        request = request.json(&body);
    }
    request
        .send()
        .await
        .expect("live API request")
        .error_for_status()
        .expect("live API accepted request")
        .json()
        .await
        .expect("live API JSON")
}

async fn live_agent_run_tree(
    client: &reqwest::Client,
    api: &str,
    session_id: &str,
) -> serde_json::Value {
    let tree = live_agent_json(
        client,
        api,
        reqwest::Method::GET,
        &format!("/sessions/{session_id}/runs"),
        None,
    )
    .await;
    assert_eq!(tree["truncated"], false);
    for root in tree["runs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|run| run["depth"] == 0)
    {
        use astra_thin_client::SessionRunLifecycleStatus as Status;
        let status: Status = serde_json::from_value(root["status"].clone()).unwrap();
        if matches!(
            status,
            Status::Failed | Status::Cancelled | Status::Interrupted
        ) {
            let kind = root["error_code"]
                .as_str()
                .and_then(astra_core::ErrorKind::parse_tag)
                .unwrap_or(astra_core::ErrorKind::Unknown);
            panic!("live root ended {status:?}: {kind}; execution evidence retained");
        }
    }
    tree
}

#[tokio::test]
async fn live_agent_poll_stops_on_terminal_failure_without_exposing_provider_text() {
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };
    let server = MockServer::start().await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (status, code, failure) in [
        ("running", "tool_timeout", None),
        ("waiting", "tool_timeout", None),
        ("paused", "tool_timeout", None),
        ("completed", "tool_timeout", None),
        (
            "failed",
            "payment_required",
            Some("Failed: payment_required"),
        ),
        ("cancelled", "cancelled", Some("Cancelled: cancelled")),
        (
            "interrupted",
            "contract_violation",
            Some("Interrupted: contract_violation"),
        ),
        ("failed", "private-provider-detail", Some("Failed: unknown")),
    ] {
        let response = serde_json::json!({"truncated":false,"runs":[
            {"depth":0,"status":status,"error_code":code,"error_message":"private-provider-detail"},
            {"depth":1,"status":"failed","error_code":"tool_timeout"}
        ]});
        let _mock = Mock::given(method("GET"))
            .and(path("/sessions/fixture-session/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response.clone()))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let client = client.clone();
        let api = server.uri();
        let result =
            tokio::spawn(
                async move { live_agent_run_tree(&client, &api, "fixture-session").await },
            )
            .await;
        match failure {
            None => assert_eq!(result.unwrap(), response),
            Some(cause) => {
                let panic = result.unwrap_err().into_panic();
                let message = panic.downcast_ref::<String>().unwrap();
                assert!(message.contains(cause), "{message}");
                assert!(!message.contains("private-provider-detail"), "{message}");
            }
        }
    }
}

async fn wait_for_live_tui_session(
    astra: &mut PtyAstra,
    client: &reqwest::Client,
    api: &str,
    existing: &std::collections::BTreeSet<&str>,
    deadline: Instant,
) -> String {
    loop {
        astra.receive(Duration::from_millis(25));
        let sessions = live_agent_json(
            client,
            api,
            reqwest::Method::GET,
            "/sessions?limit=200",
            None,
        )
        .await;
        assert!(sessions["next_cursor"].is_null());
        let fresh: Vec<_> = sessions["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|session| session["session_id"].as_str())
            .filter(|id| !existing.contains(id))
            .collect();
        assert!(
            fresh.len() <= 1,
            "concurrent fixture sessions cannot establish this TUI's ownership"
        );
        if let Some(id) = fresh.first() {
            return (*id).to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "TUI admission did not create its session"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn live_tool_json(value: &serde_json::Value) -> serde_json::Value {
    match value.as_str() {
        Some(text) => serde_json::from_str(text).expect("structured tool arguments"),
        None => value.clone(),
    }
}

fn assert_live_work_artifacts(workspace: &std::path::Path, version: u64) {
    let master: serde_json::Value =
        serde_json::from_slice(&std::fs::read(workspace.join("customer_master.json")).unwrap())
            .unwrap();
    assert_eq!(
        master,
        serde_json::json!({"version":version,"customers":[
            {"id":"C001","name":if version == 1 {"Alice"} else {"Alice Updated"},"credit_limit":if version == 1 {100} else {150}},
            {"id":"C002","name":"Bob","credit_limit":200},
            {"id":"C003","name":"Cara","credit_limit":50}
        ]})
    );
    let exceptions: serde_json::Value =
        serde_json::from_slice(&std::fs::read(workspace.join("invoice_exceptions.json")).unwrap())
            .unwrap();
    let mut expected = vec![
        serde_json::json!({"invoice_id":"I003","customer_id":"C999","amount":30,"reason":"unknown_customer"}),
        serde_json::json!({"invoice_id":"I004","customer_id":"C003","amount":70,"reason":"over_credit_limit"}),
    ];
    if version == 1 {
        expected.insert(0,serde_json::json!({"invoice_id":"I001","customer_id":"C001","amount":120,"reason":"over_credit_limit"}));
    }
    assert_eq!(
        exceptions,
        serde_json::json!({"version":version,"exceptions":expected,"total_amount":if version == 1 {220} else {100}})
    );
}

struct LiveAgentWorkRound {
    root_id: String,
    graph: serde_json::Value,
    proposal: Option<serde_json::Value>,
}

async fn assert_live_agent_work_round(
    astra: &mut PtyAstra,
    client: &reqwest::Client,
    api: &str,
    session_id: &str,
    round: usize,
) -> LiveAgentWorkRound {
    let deadline = Instant::now() + Duration::from_secs(180);
    let tree = loop {
        astra.receive(Duration::from_millis(25));
        let tree = live_agent_run_tree(client, api, session_id).await;
        let roots: Vec<_> = tree["runs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|run| run["depth"] == 0)
            .collect();
        if roots.len() == round && roots.iter().all(|run| run["status"] == "completed") {
            break tree;
        }
        assert!(
            roots.iter().all(|run| !matches!(
                run["status"].as_str(),
                Some("failed" | "cancelled" | "interrupted" | "paused")
            )),
            "live root did not deliver; execution evidence retained"
        );
        assert!(
            Instant::now() < deadline,
            "live agent turn did not settle; execution evidence retained"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    assert_eq!(tree["truncated"], false);
    let runs = tree["runs"].as_array().expect("durable run tree");
    let roots: Vec<_> = runs.iter().filter(|run| run["depth"] == 0).collect();
    assert_eq!(roots.len(), round, "each user turn owns one root");
    let root = roots
        .iter()
        .max_by_key(|run| run["created_at"].as_str().unwrap())
        .unwrap();
    assert_eq!(root["status"], "completed");
    let root_id = root["run_id"].as_str().unwrap();
    let children: Vec<_> = runs
        .iter()
        .filter(|run| run["parent_run_id"] == root_id)
        .collect();
    assert!(
        !children.is_empty(),
        "artifact production must be delegated"
    );
    let root_projection = live_agent_json(
        client,
        api,
        reqwest::Method::GET,
        &format!("/chat/runs/{root_id}/projection?recent_limit=500"),
        None,
    )
    .await;
    assert!(
        root_projection["run_event_high_watermark"]
            .as_i64()
            .unwrap()
            < 500,
        "bounded journey must retain its complete public event sequence"
    );
    let root_events = root_projection["recent_events"].as_array().unwrap();
    let mut artifact_runs = std::collections::BTreeMap::new();
    let mut observed_children = std::collections::BTreeSet::new();
    for spawn in root_events
        .iter()
        .filter(|event| event["type"] == "agent_spawned")
    {
        let child_id = spawn["run_id"].as_str().unwrap();
        let child = children
            .iter()
            .find(|run| run["run_id"] == child_id)
            .unwrap();
        assert_eq!(child["agent_id"], spawn["agent_id"]);
        assert_eq!(spawn["parent_run_id"], root_id);
        assert_eq!(child["status"], "completed");
        assert_eq!(child["root_run_id"], root_id);
        assert!(
            observed_children.insert(child_id.to_string()),
            "a physical child has exactly one spawn event"
        );
        let projection = live_agent_json(
            client,
            api,
            reqwest::Method::GET,
            &format!("/chat/runs/{child_id}/projection?recent_limit=500"),
            None,
        )
        .await;
        assert!(projection["run_event_high_watermark"].as_i64().unwrap() < 500);
        let events = projection["recent_events"].as_array().unwrap();
        let file_call = |tool: &str, path: &str| {
            events
                .iter()
                .filter(|event| {
                    event["type"] == "tool_request"
                        && event["run_id"] == child_id
                        && event["tool"] == tool
                        && live_tool_json(&event["args"])["path"]
                            .as_str()
                            .is_some_and(|value| std::path::Path::new(value).ends_with(path))
                })
                .find_map(|request| {
                    events
                        .iter()
                        .find(|event| {
                            event["type"] == "tool_call_end"
                                && event["call_id"] == request["request_id"]
                                && event["status"] == "completed"
                                && event["success"] == true
                                && event["transport"] == "edge_ledger"
                        })
                        .map(|end| (request, end))
                })
        };
        // Successful artifact writes identify each ordinary child producer,
        // including corrective runs.
        let artifacts: Vec<_> = ["customer_master.json", "invoice_exceptions.json"]
            .into_iter()
            .filter(|path| file_call("write_file", path).is_some())
            .collect();
        assert_eq!(
            artifacts.len(),
            1,
            "each child must produce its own artifact"
        );
        let artifact = artifacts[0];
        artifact_runs
            .entry(artifact)
            .or_insert_with(Vec::new)
            .push(child_id.to_string());
        let facts = events
            .iter()
            .filter(|event| event["type"] == "explain_analyze")
            .map(|event| astra_turn_types::decode_explain_analyze_wire(event).unwrap())
            .collect::<Vec<_>>();
        assert!(facts.iter().all(|fact| fact.run_id == child_id));
        use astra_turn_types::{ExplainAnalyzeNodeKindV1, ExplainAnalyzeTransitionV1};
        for kind in [
            ExplainAnalyzeNodeKindV1::Turn,
            ExplainAnalyzeNodeKindV1::ProviderAttempt,
            ExplainAnalyzeNodeKindV1::ToolCall,
        ] {
            assert!(
                facts.iter().any(|fact| fact.kind == kind
                    && fact.transition == ExplainAnalyzeTransitionV1::Finished),
                "{artifact} must replay its own terminal {kind:?} facts"
            );
        }
        // The artifact receipt above proves this ordinary child performed the
        // write. The final workspace assertion verifies its contents. Do not
        // prescribe a particular read tool: equivalent workspace access paths
        // are valid, and the resulting artifact is the behavior under test.
    }
    assert_eq!(
        observed_children.len(),
        children.len(),
        "every durable child must have an observed spawn"
    );
    assert_eq!(
        artifact_runs.keys().copied().collect::<Vec<_>>(),
        ["customer_master.json", "invoice_exceptions.json"]
    );
    let latest_master = artifact_runs["customer_master.json"].last().unwrap();
    let latest_exceptions = artifact_runs["invoice_exceptions.json"].last().unwrap();
    // Check every physical invoice producer, not just the final correction. An early
    // invoice run cannot be legitimized by a later correctly ordered execution.
    for exceptions_run in &artifact_runs["invoice_exceptions.json"] {
        let started = root_events
            .iter()
            .position(|event| {
                event["type"] == "agent_spawned" && event["run_id"] == *exceptions_run
            })
            .unwrap();
        assert!(
            root_events[..started].iter().any(|event| {
                event["type"] == "agent_completed"
                    && artifact_runs["customer_master.json"]
                        .iter()
                        .any(|master| event["run_id"] == *master)
            }),
            "every invoice producer must observe a completed customer master before launch"
        );
    }
    // The successful child write receipts above establish artifact production.
    // Shell calls can also inspect and independently verify those artifacts;
    // rejecting every shell invocation would reject the requested verification.
    assert!(
        root_events
            .iter()
            .filter(|event| event["type"] == "tool_request" && event["run_id"] == root_id)
            .all(|event| event["tool"] != "write_file"),
        "parent must not replace the delegated writers with its own write_file"
    );
    let master_done = root_events
        .iter()
        .position(|event| event["type"] == "agent_completed" && event["run_id"] == *latest_master)
        .expect("observed customer-master completion");
    let exceptions_started = root_events
        .iter()
        .position(|event| event["type"] == "agent_spawned" && event["run_id"] == *latest_exceptions)
        .unwrap();
    assert!(
        master_done < exceptions_started,
        "invoice producer consumes a settled customer-master result"
    );
    let receipts = |tool: &str| -> Vec<(usize, serde_json::Value)> {
        root_events
            .iter()
            .enumerate()
            .filter_map(|(index, end)| {
                if end["type"] != "tool_call_end"
                    || end["success"] != true
                    || end["transport"] != "server_local"
                {
                    return None;
                }
                if end["tool"] != tool {
                    return None;
                }
                let (start_index, _) = root_events
                    .iter()
                    .enumerate()
                    .find(|(_, event)| {
                        event["type"] == "tool_transport_started"
                            && event["call_id"] == end["call_id"]
                            && event["tool"] == tool
                            && event["run_id"] == root_id
                            && event["transport"] == "server_local"
                    })
                    .expect("Server Work terminal has its exact start");
                assert!(start_index < index);
                assert_ne!(end["result_truncated"], serde_json::json!(true));
                let receipt: serde_json::Value = serde_json::from_str(
                    end["result"]
                        .as_str()
                        .expect("Server Work receipt is JSON text"),
                )
                .expect("Work receipt JSON");
                assert!(receipt.is_object());
                Some((index, receipt))
            })
            .collect()
    };
    let starts = receipts("start_work");
    let proposals = receipts("propose_work_plan");
    let (assignment_index, assignment) = if round == 1 {
        assert_eq!(starts.len(), 1);
        let (index, start) = &starts[0];
        assert_eq!(start["status"], "started");
        assert_eq!(start["initial_item_count"], 2);
        assert!(proposals.is_empty());
        (*index, start["initial_task"].clone())
    } else {
        assert!(starts.is_empty(), "guidance must retain the existing Work");
        let inspections = receipts("inspect_work_plan");
        let assignments = receipts("run_next_work_item");
        assert_eq!(proposals.len(), 1);
        assert_eq!(assignments.len(), 1);
        assert!(inspections.iter().any(|(index, _)| *index < proposals[0].0));
        assert_eq!(proposals[0].1["status"], "accepted");
        assert!(proposals[0].0 < assignments[0].0);
        assignments[0].clone()
    };
    let settlements = receipts("settle_work_item");
    assert_eq!(settlements.len(), 2);
    let assignments = [assignment, settlements[0].1["next_task"].clone()];
    for key in ["item_id", "attempt_id"] {
        assert_ne!(assignments[0][key], assignments[1][key]);
    }
    for ((_, settlement), assignment) in settlements.iter().zip(&assignments) {
        assert_eq!(assignment["status"], "assigned");
        assert_eq!(assignment["execution"], "primary_session");
        assert_eq!(settlement["status"], "recorded");
        assert_eq!(settlement["outcome"], "delivered");
        assert_eq!(settlement["status_scope"], "task_graph_execution");
        for key in ["item_id", "item_revision", "attempt_id"] {
            assert!(!assignment[key].is_null());
            assert_eq!(settlement[key], assignment[key]);
        }
    }
    assert!(settlements[1].1["next_task"].is_null());
    assert_eq!(settlements[1].1["next_action"], "synthesize_final_response");
    let master_started = root_events
        .iter()
        .position(|event| event["type"] == "agent_spawned" && event["run_id"] == *latest_master)
        .unwrap();
    let exceptions_done = root_events
        .iter()
        .position(|event| {
            event["type"] == "agent_completed" && event["run_id"] == *latest_exceptions
        })
        .unwrap();
    assert!(assignment_index < master_started);
    assert!(master_done < settlements[0].0 && settlements[0].0 < exceptions_started);
    assert!(exceptions_done < settlements[1].0);
    let spawns: Vec<_> = root_events
        .iter()
        .filter(|event| {
            event["type"] == "tool_call_end"
                && event["tool"] == "agent"
                && event["success"] == true
                && live_tool_json(&event["arguments"])["action"] == "spawn"
        })
        .collect();
    assert_eq!(
        spawns.len(),
        children.len(),
        "each physical child has a successful launch receipt"
    );
    let mut receipt_children = std::collections::BTreeSet::new();
    for spawn in spawns {
        let receipt = live_tool_json(&spawn["result"]);
        let child_id = receipt["run_id"]
            .as_str()
            .expect("launch receipt run identity");
        let child = children
            .iter()
            .find(|child| child["run_id"] == child_id)
            .expect("launch receipt must identify a durable child of this root");
        assert_eq!(receipt["parent_run_id"], root_id);
        assert_eq!(receipt["agent_id"], child["agent_id"]);
        assert!(
            receipt_children.insert(child_id.to_string()),
            "duplicate launch receipt child"
        );
        assert!(
            live_tool_json(&spawn["arguments"])
                .get("work_item")
                .is_none(),
            "helpers must not create a parallel Work attempt owner"
        );
    }
    assert_eq!(receipt_children, observed_children);
    let work_id = settlements[0].1["work_id"].as_str().unwrap();
    let branch_id = settlements[0].1["branch_id"].as_str().unwrap();
    let graph: serde_json::Value = client
        .get(format!(
            "{api}/v1/works/{work_id}/branches/{branch_id}/task-graph?item_limit=8&dependency_limit=8"
        ))
        .header(astra_server_types::WORK_API_MAJOR_HEADER, astra_server_types::WORK_API_MAJOR)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(graph["schema_version"], 2);
    assert_eq!(graph["scope"], "declared_work");
    assert!(graph["next_cursor"].is_null());
    assert_eq!(graph["basis"]["work_id"], work_id);
    assert_eq!(graph["basis"]["branch_id"], branch_id);
    assert_eq!(graph["items"]["total"], 3);
    let entries = graph["items"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(
        entries
            .iter()
            .filter(|item| item["kind"] == "milestone")
            .count(),
        1
    );
    let items: Vec<_> = entries
        .iter()
        .filter(|item| item["kind"] == "task")
        .collect();
    assert_eq!(items.len(), 2);
    for assignment in &assignments {
        let item = items
            .iter()
            .find(|item| item["item_id"] == assignment["item_id"])
            .unwrap();
        assert_eq!(item["revision"], assignment["item_revision"]);
        assert_eq!(item["kind"], "task");
        assert_eq!(item["declaration_state"], "active");
        assert_eq!(item["execution"]["status"], "completed");
        assert_eq!(item["execution"]["terminal"], true);
        assert_eq!(item["execution"]["run"]["run_id"], root_id);
        assert_eq!(
            item["execution"]["run"]["attempt_id"],
            assignment["attempt_id"]
        );
        assert_eq!(
            item["execution"]["run"]["graph_revision"],
            graph["basis"]["graph_revision"]
        );
        assert_eq!(item["delivery"]["status"], "delivered");
    }
    for (_, settlement) in &settlements {
        assert_eq!(settlement["work_id"], work_id);
        assert_eq!(settlement["branch_id"], branch_id);
    }
    if let Some((_, start)) = starts.first() {
        assert_eq!(start["work_id"], work_id);
        assert_eq!(start["branch_id"], branch_id);
        assert_eq!(start["graph_revision"], graph["basis"]["graph_revision"]);
    }
    if let Some((_, proposal)) = proposals.first() {
        assert!(!proposal["proposal_id"].as_str().unwrap().is_empty());
        assert!(!proposal["payload_hash"].as_str().unwrap().is_empty());
        assert_eq!(
            proposal["result_graph_revision"],
            graph["basis"]["graph_revision"]
        );
        assert_eq!(
            proposal["result_branch_revision"],
            graph["basis"]["branch_revision"]
        );
        for key in ["added_items", "dependencies_added", "dependencies_removed"] {
            assert!(
                proposal["applied_mutations"][key]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }
        let revised = proposal["applied_mutations"]["revised_items"]
            .as_array()
            .unwrap();
        assert!(
            revised.iter().all(|revision| entries
                .iter()
                .any(|item| { item["item_id"] == revision["item_id"] })),
            "revision must belong to the existing declared graph"
        );
        let revised_tasks: std::collections::BTreeSet<_> = revised
            .iter()
            .filter(|revision| {
                items
                    .iter()
                    .any(|item| item["item_id"] == revision["item_id"])
            })
            .map(|revision| revision["item_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            revised_tasks,
            items
                .iter()
                .map(|item| item["item_id"].as_str().unwrap())
                .collect(),
            "both dependent deliverables must be revised; milestone revisions are independent"
        );
    }
    assert_eq!(graph["dependencies"]["total"], 1);
    let edges = graph["dependencies"]["entries"].as_array().unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0]["predecessor_item_id"], assignments[0]["item_id"]);
    assert_eq!(edges[0]["successor_item_id"], assignments[1]["item_id"]);
    assert_eq!(edges[0]["kind"], "dependency");
    LiveAgentWorkRound {
        root_id: root_id.to_string(),
        graph,
        proposal: proposals.first().map(|(_, receipt)| receipt.clone()),
    }
}

#[ignore = "opt-in real multi-agent Work delivery; requires ASTRA_TUI_LIVE_API_URL, ASTRA_TUI_LIVE_MODEL, and ASTRA_TUI_LIVE_ACCESS_TOKEN"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_agent_delivers_dependent_work_items_and_reworks_after_client_restart() {
    let _journey = pty_journey_lock().lock().await;
    let api = required_live_env(LIVE_API_URL_ENV);
    let model = required_live_env(LIVE_MODEL_ENV);
    let token = required_live_env(LIVE_ACCESS_TOKEN_ENV);
    let client = live_agent_client(&api, &token);
    let owner = live_agent_json(&client, &api, reqwest::Method::GET, "/auth/me", None).await;
    let home = tempfile::tempdir().unwrap();
    seed_live_agent_account(home.path(), owner["user_id"].as_str().unwrap(), &token);

    std::fs::write(
        home.path().join("customers.csv"),
        "id,name,credit_limit\nC001,Alice,100\nC002,Bob,200\nC001,Alice Updated,150\nC003,Cara,50\n",
    )
    .unwrap();
    std::fs::write(
        home.path().join("invoices.csv"),
        "invoice_id,customer_id,amount\nI001,C001,120\nI002,C002,80\nI003,C999,30\nI004,C003,70\n",
    )
    .unwrap();
    let before = live_agent_json(
        &client,
        &api,
        reqwest::Method::GET,
        "/sessions?limit=200",
        None,
    )
    .await;
    assert!(before["next_cursor"].is_null());
    let existing: std::collections::BTreeSet<_> = before["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|session| session["session_id"].as_str().unwrap())
        .collect();
    let mut astra = PtyAstra::spawn_with_config(home.path(), &api, &model, &token, &["--yes"]);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit(
        "Please track these two deliverables and their dependency as durable Work so we can revise them later. Delegate each artifact to a separate child with file read/write access; coordinate and verify their actual results without producing the files yourself. The first child must read customers.csv and write customer_master.json with version=1 and customers sorted by id, each containing the original id, name and numeric credit_limit. Keep the first row for each customer id. After that child completes, have a separate child independently read invoices.csv and the completed customer_master.json and write invoice_exceptions.json with version=1, exceptions sorted by invoice_id, and total_amount summing exceptions. Each exception contains invoice_id, customer_id, numeric amount and reason: unknown_customer for missing customer or over_credit_limit for amount strictly above the limit. Do not report ordinary invoices.",
    );
    let session_id = wait_for_live_tui_session(
        &mut astra,
        &client,
        &api,
        &existing,
        Instant::now() + Duration::from_secs(180),
    )
    .await;
    let first_root = assert_live_agent_work_round(&mut astra, &client, &api, &session_id, 1).await;
    assert_live_work_artifacts(home.path(), 1);
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
    let mut astra = PtyAstra::spawn_with_config(home.path(), &api, &model, &token, &["--yes"]);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit(&format!("/resume {session_id}"));
    astra.wait_for("Resumed", Duration::from_secs(30));
    astra.paste_and_submit("Change the duplicate rule to keep the last customer row. Please update customer_master.json and recompute invoice_exceptions.json against the revised credit limits, keeping the same schemas and using version=2. Revise the same two tracked deliverables in place and retain their dependency. Again delegate each artifact to a separate file-writing child, starting the invoice child only after the customer-master child completes; verify their actual results before reporting delivery.");
    let second_root = assert_live_agent_work_round(&mut astra, &client, &api, &session_id, 2).await;
    assert_ne!(first_root.root_id, second_root.root_id);
    for key in ["work_id", "branch_id"] {
        assert_eq!(
            first_root.graph["basis"][key],
            second_root.graph["basis"][key]
        );
    }
    for key in ["graph_revision", "branch_revision"] {
        assert!(
            second_root.graph["basis"][key].as_i64().unwrap()
                > first_root.graph["basis"][key].as_i64().unwrap()
        );
    }
    assert!(first_root.proposal.is_none());
    let revisions = second_root.proposal.as_ref().unwrap()["applied_mutations"]["revised_items"]
        .as_array()
        .unwrap();
    for first in first_root.graph["items"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == "task")
    {
        let second = second_root.graph["items"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["item_id"] == first["item_id"])
            .unwrap();
        let revision = revisions
            .iter()
            .find(|revision| revision["item_id"] == first["item_id"])
            .unwrap();
        assert_eq!(revision["from_revision"], first["revision"]);
        assert_eq!(revision["declaration_state"], "active");
        assert!(second["revision"].as_i64().unwrap() > first["revision"].as_i64().unwrap());
        assert_ne!(
            second["execution"]["run"]["attempt_id"],
            first["execution"]["run"]["attempt_id"]
        );
    }
    assert_live_work_artifacts(home.path(), 2);
    let audit: astra_services::session_audit::SessionAuditSummary = serde_json::from_value(
        live_agent_json(
            &client,
            &api,
            reqwest::Method::GET,
            &format!("/sessions/{session_id}/audit/summary"),
            None,
        )
        .await,
    )
    .unwrap();
    assert_eq!(audit.session_id, session_id);
    assert_eq!(audit.turn_count, 2);
    let usage = audit.request_usage;
    assert_eq!(
        usage.scope,
        astra_services::session_audit::SessionRequestUsageScope::SessionAllRuns
    );
    assert!(
        usage.request_count >= 6,
        "both roots and all four children infer"
    );
    assert_eq!(usage.nonterminal_attempt_count, 0);
    for lane in [
        usage.fresh_input_tokens,
        usage.cache_read_tokens,
        usage.cache_creation_tokens,
        usage.output_tokens,
    ] {
        assert!(lane.observed_attempts <= usage.request_count);
        assert_eq!(lane.known_tokens.is_some(), lane.observed_attempts > 0);
    }
    if let Some(amount) = audit.cost.estimated_cost_usd {
        assert!(amount.is_finite() && amount >= 0.0);
        assert!(audit.cost.unavailable_reason.is_none());
    } else {
        assert!(audit.cost.unavailable_reason.is_some());
    }
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[ignore = "opt-in real member controls; requires the four ASTRA_TUI_LIVE_* settings"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_child_pause_guidance_resume_preserves_execution_identity() {
    let _journey = pty_journey_lock().lock().await;
    let api = required_live_env(LIVE_API_URL_ENV);
    let model = required_live_env(LIVE_MODEL_ENV);
    let member_model = required_live_env(LIVE_MEMBER_MODEL_ENV);
    let token = required_live_env(LIVE_ACCESS_TOKEN_ENV);
    let client = live_agent_client(&api, &token);
    let catalog = live_agent_json(
        &client,
        &api,
        reqwest::Method::GET,
        "/models?limit=200",
        None,
    )
    .await;
    assert!(catalog["next_cursor"].is_null());
    let offerings: Vec<_> = catalog["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["name"] == member_model && item["is_active"] == true)
        .collect();
    assert_eq!(offerings.len(), 1);
    let offering = offerings[0]["offering_id"].as_str().unwrap();
    let owner = live_agent_json(&client, &api, reqwest::Method::GET, "/auth/me", None).await;
    let home = tempfile::tempdir().unwrap();
    seed_live_agent_account(home.path(), owner["user_id"].as_str().unwrap(), &token);
    std::fs::write(
        home.path().join("draft.txt"),
        "Release code: alpha. Audience: internal.\n",
    )
    .unwrap();
    std::fs::write(
        home.path().join("final.txt"),
        "Release code: beta. Audience: public.\n",
    )
    .unwrap();
    let before = live_agent_json(
        &client,
        &api,
        reqwest::Method::GET,
        "/sessions?limit=200",
        None,
    )
    .await;
    assert!(before["next_cursor"].is_null());
    let existing: std::collections::BTreeSet<_> = before["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|session| session["session_id"].as_str().unwrap())
        .collect();
    let mut astra = PtyAstra::spawn_with_config(home.path(), &api, &model, &token, &["--yes"]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit(&format!(
        "使用 {member_model} 比较 draft.txt 和 final.txt，告诉我正式版的发布代码，只输出代码。"
    ));
    let deadline = Instant::now() + Duration::from_secs(180);
    let session_id =
        wait_for_live_tui_session(&mut astra, &client, &api, &existing, deadline).await;
    let child = loop {
        astra.receive(Duration::from_millis(25));
        let tree = live_agent_run_tree(&client, &api, &session_id).await;
        let runs = tree["runs"].as_array().unwrap();
        if let Some(child) = runs.iter().find(|run| {
            run["depth"] == 1
                && run["status"] == "running"
                && run["available_actions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|action| action == "pause")
        }) {
            // Freeze the real run at the authoritative API boundary as soon
            // as it becomes controllable. Model latency is variable; the PTY
            // journey below then exercises stable pause observation, guidance,
            // and TUI resume without racing a short child to completion.
            let child_id = child["run_id"].as_str().unwrap();
            let paused = live_agent_json(
                &client,
                &api,
                reqwest::Method::POST,
                &format!("/chat/runs/{child_id}/pause"),
                None,
            )
            .await;
            assert_eq!(paused["run_id"], child_id);
            assert_eq!(paused["status"], "paused");
            assert_eq!(paused["disposition"], "applied");
            break child.clone();
        }
        assert!(
            !runs
                .iter()
                .any(|run| run["depth"] == 0 && run["status"] == "completed"),
            "fixture missed the active member control window; not a control pass"
        );
        assert!(
            Instant::now() < deadline,
            "fixture never established an active resumable member"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let child_id = child["run_id"].as_str().unwrap();
    assert_eq!(child["runtime"]["offering_id"], offering);
    assert_eq!(child["runtime"]["model_name"], member_model);
    astra.write(&[0x07]);
    // Display names can be the task description rather than the profile role.
    // Navigate the real picker and verify its selected-run detail instead.
    loop {
        astra.receive(Duration::from_millis(25));
        let tree = live_agent_run_tree(&client, &api, &session_id).await;
        let current = tree["runs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|run| run["run_id"] == child_id)
            .unwrap();
        if current["status"] == "paused" {
            let parent = tree["runs"]
                .as_array()
                .unwrap()
                .iter()
                .find(|run| run["run_id"] == child["parent_run_id"])
                .unwrap();
            assert!(
                matches!(parent["status"].as_str(), Some("running" | "waiting")),
                "a dependency pause must retain its parent's live execution"
            );
            assert!(
                current["available_actions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|action| action == "resume"),
                "ContinueSession is not restoration of this execution owner"
            );
            assert!(
                !current["available_actions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|action| action == "continue_session")
            );
            break;
        }
        assert!(
            current["status"] != "completed",
            "fixture missed pause admission"
        );
        assert!(Instant::now() < deadline, "member did not pause");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    astra.select_conversation_run(child_id, 2, Some("P resume"));
    astra.wait_for("P resume", UI_TRANSITION_TIMEOUT);
    let value = format!("release-{}", uuid::Uuid::new_v4().simple());
    let guidance = "正式版刚更新了，请重新读取 final.txt；最终把发布代码转成大写，只输出代码。";
    astra.write(b"g");
    astra.wait_for("What would you like this agent", UI_TRANSITION_TIMEOUT);
    astra.paste_and_submit(guidance);
    astra.write(&[0x07]);
    astra.select_conversation_run(child_id, 2, Some("P resume"));
    astra.write(b"\r");
    astra.wait_for_screen(
        "initial member history loaded",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Transcript")
                && !screen.contains("Syncing durable agent history")
                && !screen.contains("Loading durable conversation")
        },
    );
    assert!(
        !astra
            .current_screen()
            .contains("Could not sync durable agent history")
    );
    assert!(!astra.current_screen().contains(&value));
    std::fs::write(
        home.path().join("final.txt"),
        format!("Release code: {value}. Audience: public.\n"),
    )
    .unwrap();
    astra.write(&[0x07]);
    astra.select_conversation_run(child_id, 2, Some("P resume"));
    astra.write(b"p");
    astra.write(b"\x1b");
    // Stay on this member page: no refresh or reopening may substitute for live delivery.
    astra.wait_for(
        &value.to_uppercase(),
        deadline.saturating_duration_since(Instant::now()),
    );
    let root_id = child["parent_run_id"].as_str().unwrap();
    loop {
        astra.receive(Duration::from_millis(25));
        let tree = live_agent_run_tree(&client, &api, &session_id).await;
        let runs = tree["runs"].as_array().unwrap();
        assert_eq!(runs.iter().filter(|run| run["depth"] == 1).count(), 1);
        let root = runs.iter().find(|run| run["run_id"] == root_id).unwrap();
        if root["status"] == "completed" {
            assert!(
                runs.iter()
                    .any(|run| run["run_id"] == child_id && run["status"] == "completed")
            );
            break;
        }
        assert!(
            !matches!(root["status"].as_str(), Some("failed" | "cancelled")),
            "parent failed to adopt the resumed result"
        );
        assert!(
            Instant::now() < deadline,
            "parent did not settle the actual member result"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let projection = live_agent_json(
        &client,
        &api,
        reqwest::Method::GET,
        &format!("/chat/runs/{child_id}/projection?recent_limit=500"),
        None,
    )
    .await;
    assert!(projection["run_event_high_watermark"].as_u64().unwrap() < 500);
    let events = projection["recent_events"].as_array().unwrap();
    let applied = events
        .iter()
        .find(|event| {
            event["type"] == "user_intent_applied"
                && event["run_id"] == child_id
                && event["content"] == guidance
                && event["delivery"] == "guide_current_run"
                && event["status"] == "applied"
        })
        .expect("member consumed guidance");
    let intent_id = applied["intent_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .unwrap();
    let accepted = events
        .iter()
        .find(|event| {
            event["type"] == "user_intent_accepted"
                && event["intent_id"] == intent_id
                && event["run_id"] == child_id
                && event["status"] == "accepted_remote"
        })
        .unwrap();
    let pause = events
        .iter()
        .find(|event| event["type"] == "run_paused" && event["run_id"] == child_id)
        .unwrap();
    let resume = events
        .iter()
        .find(|event| event["type"] == "run_resumed" && event["run_id"] == child_id)
        .unwrap();
    assert_eq!(applied["event_index"], accepted["index"]);
    let index = |event: &serde_json::Value| event["index"].as_u64().unwrap();
    assert!(
        index(pause) < index(accepted)
            && index(accepted) < index(resume)
            && index(resume) < index(applied),
        "guidance must be accepted while paused, then applied after resume"
    );
    assert!(
        events
            .iter()
            .filter(|event| event["type"] == "tool_request" && index(event) > index(resume))
            .any(
                |request| events.iter().any(|end| end["type"] == "tool_call_end"
                    && end["call_id"] == request["request_id"]
                    && end["success"] == true
                    && end["transport"] == "edge_ledger"
                    && end["result"]
                        .as_str()
                        .is_some_and(|result| result.to_ascii_lowercase().contains(&value)))
            ),
        "resume must observe the file-only random value in a successful fresh Edge invocation"
    );
    let transcript = live_agent_json(
        &client,
        &api,
        reqwest::Method::GET,
        &format!("/sessions/{session_id}/transcript?run_id={root_id}&limit=200"),
        None,
    )
    .await;
    assert_eq!(transcript["has_more"], false);
    let final_answer = transcript["items"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|item| item["role"] == "assistant")
        .unwrap();
    assert_eq!(final_answer["run_id"], root_id);
    assert_eq!(
        final_answer["content"].as_str().unwrap().trim(),
        value.to_uppercase()
    );
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_g_reopens_a_child_transcript_after_completion() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration(
        astra_cli::cli::mock_llm::MockScenario::AgentThenComplete,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("delegate_one_child_and_keep_it_observable");
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);
    astra.wait_for("1 live", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen(
        "root output and reported token usage together",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Parent acknowledged")
                && screen.lines().any(|line| {
                    line.contains("Working") && line.contains("reported input 120 / output 8 tok")
                })
        },
    );
    for (i, ch) in b"delgt".iter().copied().enumerate() {
        astra.write(&[ch]);
        let query = &"delgt"[..=i];
        astra.wait_for_screen(
            "prompt history while working",
            UI_TRANSITION_TIMEOUT,
            |screen| {
                screen.contains(&format!("│› {query}"))
                    && screen.contains("History · ↑↓ select · Tab insert")
            },
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    astra.write(b"\x1b[D\x7f"); // Move inside the query and erase the g.
    astra.wait_for_screen(
        "history list with an interior cursor",
        UI_TRANSITION_TIMEOUT,
        |screen| screen.contains("│› delt") && screen.contains("History · ↑↓ select · Tab insert"),
    );
    astra.record_frame("Live history search");

    astra.resize(5, 40);
    astra.wait_for_screen(
        "history yields to the live turn at five rows",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("› delt")
                && screen.contains("Working")
                && !screen.contains("› delegate_one_child")
        },
    );
    astra.record_frame("Five-row live history frame");
    astra.write(b"\t");
    astra.write(b"e"); // A hidden Tab must leave the cursor inside the draft.
    astra.wait_for("› delet", UI_TRANSITION_TIMEOUT);
    // Keep the next Tab separate from the last character. A Tab arriving
    // within the raw paste-detection interval is literal input.
    tokio::time::sleep(Duration::from_millis(25)).await;

    astra.resize(30, 100);
    astra.wait_for_screen(
        "history returns after growing the terminal",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("│› delet")
                && screen.contains("› delegate_one_child_and_keep_it_observable")
                && screen.contains("History · ↑↓ select · Tab insert")
        },
    );
    astra.record_frame("Restored live history frame");
    astra.write(b"\t");
    astra.wait_for(
        "│› delegate_one_child_and_keep_it_observable",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write(&[0x15]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.write(b"\x1b[200~keep this draft\x1b[201~");
    astra.wait_for("│› keep this draft", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x12]); // Ctrl+R keeps the explicit reverse search.
    astra.wait_for("(reverse-i-search)", UI_TRANSITION_TIMEOUT);
    astra.write(b"\x1b[200~deleg\x1b[201~");
    astra.wait_for_screen(
        "explicit reverse search result",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.lines().any(|line| {
                line.contains("reverse-i-search") && line.contains("delegate_one_child")
            })
        },
    );
    astra.write(b"\x1b");
    astra.wait_for("│› keep this draft", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x15]);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    astra.write(&[0x07]);
    astra.wait_for_screen("run navigator", UI_TRANSITION_TIMEOUT, |screen| {
        (screen.contains("Agent runs") || screen.contains("Conversations"))
            && screen.contains("Last activity")
            && screen
                .lines()
                .any(|line| line.contains("Run") && line.contains("State") && line.contains("Time"))
    });
    astra.wait_for("1. Mock child review", UI_TRANSITION_TIMEOUT);
    astra.record_frame("Run navigator");
    astra.select_conversation_run("mock-run-agent-child", 1, None);
    astra.write(b"\r");
    astra.wait_for("child_evidence_visible", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen("selected child activity", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("child_evidence_visible")
            && screen.contains("Transcript · Mock child review")
            && screen.lines().any(|line| {
                let line = line.trim_start();
                ["working", "starting", "waiting"]
                    .iter()
                    .any(|state| line.starts_with(state))
            })
    });
    astra.record_frame("Live run transcript");
    astra.write(b"/");
    astra.write(b"\x1b[200~child_evidence_visible\x1b[201~");
    astra.wait_for("Search: /child_evidence_visible", UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for_screen(
        "aligned transcript search result",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen
                .lines()
                .any(|line| line.starts_with("  child_evidence_visible"))
                && screen.lines().any(|line| {
                    line.starts_with("  Match ") && line.ends_with("/child_evidence_visible")
                })
        },
    );
    astra.record_frame("Transcript search result");
    astra.write(b"\x1b");
    astra.wait_for_screen("return to selected run", UI_TRANSITION_TIMEOUT, |screen| {
        screen.contains("Last activity")
            && screen
                .lines()
                .any(|line| panel_row(line).starts_with('›') && line.contains("Mock child review"))
    });
    astra.write(b"\r");
    astra.wait_for("child_evidence_visible", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x0f]); // Open the root transcript as a retained tab.
    astra.wait_for_screen("aligned root transcript", UI_TRANSITION_TIMEOUT, |screen| {
        screen
            .lines()
            .any(|line| line.starts_with("  Transcript · Root · mock-session"))
            && screen
                .lines()
                .any(|line| line.starts_with("  Parent acknowledged"))
    });
    let recorded_root_time = chrono::DateTime::parse_from_rfc3339("2026-10-03T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Local)
        .format("%H:%M:%S");
    let recorded_root_heading = format!("  Astra  {recorded_root_time}");
    astra.wait_for_screen(
        "root transcript uses the persisted clock",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen
                .lines()
                .any(|line| line.trim_end() == recorded_root_heading)
        },
    );
    astra.record_frame("Aligned live root transcript");
    astra.write(b"\x1b[1;2C"); // Shift+Right follows the retained tab order.
    astra.wait_for_screen(
        "switch back to the same child run",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("Transcript · Mock child review")
                && screen.contains("child_evidence_visible")
        },
    );
    mock.release_held_response();
    astra.wait_for_screen(
        "child completion in the open conversation",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen.contains("child_evidence_visible")
                && screen
                    .lines()
                    .any(|line| line.trim_start().starts_with("done"))
        },
    );
    astra.record_frame("Completed run transcript");
    astra.write(b"\x1b[1;2D"); // Shift+Left returns to the retained root tab.
    astra.wait_for("Parent acknowledged", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Transcript · Root · mock-session", UI_TRANSITION_TIMEOUT);
    astra.wait_for_absent("1 live", UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen(
        "root clock remains stable after completion",
        UI_TRANSITION_TIMEOUT,
        |screen| {
            screen
                .lines()
                .any(|line| line.trim_end() == recorded_root_heading)
        },
    );
    astra.record_frame("Returned to root transcript");
    for _ in 0..2 {
        astra.select_completed_conversation("Mock child review");
        astra.wait_for("child_evidence_visible", UI_TRANSITION_TIMEOUT);
        astra.write(&[0x0f]);
        astra.wait_for("Transcript · Root · mock-session", UI_TRANSITION_TIMEOUT);
    }
    assert_eq!(
        mock.received_requests().len(),
        1,
        "Server owns child execution"
    );
    assert!(mock.tool_results().is_empty());
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fanout_partial_refresh_preserves_slot_selection() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration(
        astra_cli::cli::mock_llm::MockScenario::FanoutThenComplete,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("launch_three_reviews_as_one_group");
    astra.wait_for("Three mock reviews are running", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x07]);
    astra.wait_for("Agent runs", UI_TRANSITION_TIMEOUT);
    for slot in 1..=3 {
        astra.wait_for(&format!("Mock review {slot}"), UI_TRANSITION_TIMEOUT);
    }
    select_task_slot(&mut astra, 2, UI_TRANSITION_TIMEOUT);
    astra.wait_for("X stop", UI_TRANSITION_TIMEOUT);
    mock.publish_partial_fanout_results();
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while !astra.current_screen().contains("2 done") {
        assert!(
            Instant::now() < deadline,
            "busy input starved durable run observation"
        );
        astra.write(b"2"); // Re-select the same slot without an explicit refresh.
        let next_key = Instant::now() + Duration::from_millis(25);
        while Instant::now() < next_key {
            astra.receive(next_key.saturating_duration_since(Instant::now()));
        }
    }
    assert_eq!(selected_task_slot(&astra.current_screen()), Some(2));
    let screen = astra.current_screen();
    for slot in 1..=3 {
        assert_eq!(
            screen
                .matches(&format!("slot {slot}: Mock review {slot}"))
                .count(),
            1
        );
    }
    astra.write(b"\x1b");
    astra.wait_for_absent("Agent runs", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.wait_for("Parent reconciled one", UI_TRANSITION_TIMEOUT);
    assert_eq!(
        mock.received_requests().len(),
        1,
        "no client reconciliation admission"
    );
    assert!(mock.tool_results().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_fanout_slot_cause_is_visible_in_its_transcript() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration(
        astra_cli::cli::mock_llm::MockScenario::FanoutPartialThenComplete,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("review_with_one_failed_slot");
    astra.wait_for("Three mock reviews are running", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x07]);
    astra.wait_for("Agent runs", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Mock review 2", UI_TRANSITION_TIMEOUT);
    select_task_slot(&mut astra, 2, UI_TRANSITION_TIMEOUT);
    mock.publish_partial_fanout_results();
    astra.write(b"r");
    astra.wait_for("1 failed", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.write(b"\r");
    astra.wait_for(
        "fanout_child_2_failed_with_distinct_cause",
        UI_TRANSITION_TIMEOUT,
    );
    astra.write(&[0x0f]);
    astra.wait_for("Parent reconciled 2 completed", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 1);
    assert!(mock.tool_results().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_child_cancel_keeps_sibling_transcript_queryable() {
    let _journey = pty_journey_lock().lock().await;
    let mock = astra_cli::cli::mock_llm::MockLlmServer::start_with_held_orchestration(
        astra_cli::cli::mock_llm::MockScenario::FanoutThenComplete,
    )
    .await
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", Duration::from_secs(15));
    astra.paste_and_submit("inspect_and_cancel_one_child");
    astra.wait_for("Three mock reviews are running", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x07]);
    astra.wait_for("Agent runs", UI_TRANSITION_TIMEOUT);
    astra.wait_for("Mock review 1", UI_TRANSITION_TIMEOUT);
    select_task_slot(&mut astra, 1, UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("fanout_child_1_evidence_visible", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x07]);
    astra.wait_for("Agent runs", UI_TRANSITION_TIMEOUT);
    select_task_slot(&mut astra, 3, UI_TRANSITION_TIMEOUT);
    astra.wait_for_screen("slot 3 stop control", UI_TRANSITION_TIMEOUT, |screen| {
        selected_task_slot(screen) == Some(3) && screen.contains("X stop")
    });
    astra.write(b"x");
    let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
    while mock.cancellation_requests().is_empty() {
        assert!(
            Instant::now() < deadline,
            "cancel not received: {}",
            astra.screen_diagnostic()
        );
        astra.receive(Duration::from_millis(25));
        tokio::task::yield_now().await;
    }
    assert_eq!(mock.cancellation_requests(), ["mock-run-fanout-child-2"]);
    astra.write(b"\x1b");
    astra.wait_for_absent("Agent runs", UI_TRANSITION_TIMEOUT);
    mock.release_held_response();
    astra.write(&[0x0f]);
    astra.wait_for("including cancellation", UI_TRANSITION_TIMEOUT);
    astra.write(&[0x07]);
    astra.wait_for("Agent runs", UI_TRANSITION_TIMEOUT);
    astra.write(b"h");
    astra.wait_for("H active only", UI_TRANSITION_TIMEOUT);
    select_task_slot(&mut astra, 1, UI_TRANSITION_TIMEOUT);
    astra.write(b"\r");
    astra.wait_for("fanout_child_1_evidence_visible", UI_TRANSITION_TIMEOUT);
    assert_eq!(mock.received_requests().len(), 1);
    assert!(mock.tool_results().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_plan_goal_keeps_prior_snapshot_as_reference() {
    let _journey = pty_journey_lock().lock().await;
    let mock =
        astra_cli::cli::mock_llm::MockLlmServer::start_with_held_slow_response(axum::Router::new())
            .await
            .unwrap();
    let home = tempfile::tempdir().unwrap();
    seed_trusted_workspace(home.path());
    seed_account(home.path());
    let mut astra = PtyAstra::spawn(home.path(), &mock.base_url);
    astra.wait_for("Message Astra", UI_TRANSITION_TIMEOUT);

    for (index, command) in [
        "/plan",
        "first objective",
        "/plan second objective",
        "/plan",
        "/plan first objective",
    ]
    .into_iter()
    .enumerate()
    {
        if index == 2 {
            astra.paste_and_submit("/allow auto");
            astra.wait_for("Mode → Auto", UI_TRANSITION_TIMEOUT);
        }
        astra.paste_and_submit(command);
        let deadline = Instant::now() + UI_TRANSITION_TIMEOUT;
        while mock.received_requests().len() <= index {
            assert!(
                Instant::now() < deadline,
                "plan request {index} did not reach admission\n{}",
                astra.screen_diagnostic()
            );
            astra.receive(Duration::from_millis(25));
            tokio::task::yield_now().await;
        }
        if index == 2 {
            let screen = astra.screen_diagnostic();
            assert!(
                !screen.contains("Plan mode active - goal: first objective"),
                "re-entering Plan must not announce the previous goal: {screen}"
            );
        }
        let requests = mock.received_requests();
        let request = &requests[index];
        let message = request["message"].as_str().expect("admitted message");
        match index {
            0 | 3 => assert!(message.contains("current task"), "{request}"),
            1 | 4 => assert!(message.contains("first objective"), "{request}"),
            2 => assert!(message.contains("second objective"), "{request}"),
            _ => unreachable!(),
        }
        let context = request["runtime_system_prompt"]
            .as_str()
            .expect("runtime context");
        assert!(context.contains("client plan snapshot"), "{context}");
        assert!(context.contains("may predate"), "{context}");
        assert!(
            !context.contains("plan authoring: [plan-resume]"),
            "{context}"
        );
        if index == 0 {
            assert!(!context.contains("Pause implementation"), "{context}");
        } else {
            assert!(context.contains("first objective"), "{context}");
        }
        mock.release_held_response();
        let completed_turn = format!("turn {}", index + 1);
        // A streamed reply can appear while the composer still routes input as guidance.
        astra.wait_for_screen("plan turn settled", UI_TRANSITION_TIMEOUT, |screen| {
            screen.contains(&completed_turn)
                && screen.contains("│› Message Astra")
                && !screen.contains("Working")
                && !screen.contains("Ctrl+C to stop")
        });
    }
    astra.signal(nix::sys::signal::Signal::SIGHUP);
    assert!(astra.wait_for_exit(Duration::from_secs(10)).success());
}
