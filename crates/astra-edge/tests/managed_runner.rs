#![cfg(unix)]

use std::fs::File;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use astra_server_types::AGENT_INTERACTION_API_MAJOR;
use astra_server_types::edge_ws_protocol::{
    EdgeClientMessage, EdgeServerMessage, ToolInvocationIdentity,
};
use futures_util::{SinkExt, StreamExt};
use nix::pty::openpty;
use sha2::{Digest, Sha256};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async, tungstenite::Message};

const EDGE_ID: &str = "runner-pty-test";

struct Runner {
    root: tempfile::TempDir,
    server: String,
    state_dir: &'static str,
}

impl Runner {
    fn new(listener: &TcpListener) -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
            state_dir: "state",
            server: format!("ws://{}/edge/ws", listener.local_addr().unwrap()),
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_astra-edge"));
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.root.path())
            .env(
                "ASTRA_LOCAL_STATE_ROOT",
                self.root.path().join(self.state_dir),
            )
            .current_dir(self.root.path())
            .env("ASTRA_WORKSPACE_DIR", self.root.path());
        command
    }

    fn manage(&self, action: &str) -> Output {
        self.command()
            .args([action, "--edge-id", EDGE_ID, "--server-url", &self.server])
            .output()
            .unwrap()
    }

    fn launch(&self) -> (Child, File) {
        self.launch_with(self.command())
    }

    fn launch_with(&self, mut command: Command) -> (Child, File) {
        let pty = openpty(None, None).unwrap();
        let slave = File::from(pty.slave);
        command
            .args([
                "--edge-id",
                EDGE_ID,
                "--server-url",
                &self.server,
                "--token",
                "synthetic-pty-credential",
                "--reconnect",
                "true",
            ])
            .stdin(slave)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        // SAFETY: the child only performs async-signal-safe system calls
        // before exec. Its stdin is the already-open PTY slave.
        unsafe {
            command.pre_exec(|| {
                if nix::libc::setsid() < 0 || nix::libc::ioctl(0, nix::libc::TIOCSCTTY as _, 0) < 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        (command.spawn().unwrap(), File::from(pty.master))
    }

    async fn connect(&self, listener: &TcpListener) -> (Socket, String) {
        self.connect_with(listener, self.command()).await
    }

    async fn connect_with(&self, listener: &TcpListener, command: Command) -> (Socket, String) {
        let (mut parent, _terminal) = self.launch_with(command);
        let mut socket = accept(listener).await;
        authenticate(&mut socket).await;
        assert!(wait_for_parent(&mut parent).await.success());
        let mut printed = String::new();
        parent
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut printed)
            .unwrap();
        (socket, printed)
    }

    fn phase(&self, expected: &str) {
        let output = self.manage("status");
        let status = String::from_utf8(output.stderr).unwrap();
        assert!(
            output.status.success() && status.contains(&format!("phase: {expected}")),
            "{status}"
        );
    }
}

#[tokio::test]
async fn inference_mode_rejects_a_managed_connect_before_background_startup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let runner = Runner::new(&listener);
    let pty = openpty(None, None).unwrap();
    let output = runner
        .command()
        .args([
            "--inference-only",
            "--server-url",
            &runner.server,
            "--edge-id",
            EDGE_ID,
            "--token",
            "synthetic-pty-credential",
            "--reconnect",
            "true",
        ])
        .stdin(File::from(pty.slave))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains("cannot be used with"));
    assert!(!message.contains("synthetic-pty-credential"));
}

impl Drop for Runner {
    fn drop(&mut self) {
        let _ = self.manage("stop");
    }
}

fn seed_stopped_runner(state: &Path, slot: &str, edge_id: &str, server: &str) {
    let dir = state.join("edge-runners").join(slot);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("metadata.json"),
        serde_json::json!({
            "edge_id": edge_id,
            "server_url": server,
            "workspace": "/workspace",
        })
        .to_string(),
    )
    .unwrap();
}

fn printed_management_command<'a>(output: &'a str, action: &str) -> &'a str {
    let selector = format!(" {action} --edge-id ");
    output
        .lines()
        .find(|line| line.contains(&selector))
        .unwrap()
        .trim_start()
}

#[test]
fn list_does_not_initialize_or_chmod_the_state_directory() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o750)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_astra-edge"))
        .env_clear()
        .env("HOME", root.path())
        .env("ASTRA_LOCAL_STATE_ROOT", &state)
        .arg("list")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        state.metadata().unwrap().permissions().mode() & 0o777,
        0o750
    );
    assert!(!state.join("edge-runners").exists());
}

#[test]
fn management_output_omits_url_credentials_and_keeps_exact_selection() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let private = "wss://example:fixture-value@example.test/edge/ws";
    seed_stopped_runner(&state, "a", EDGE_ID, private);
    seed_stopped_runner(&state, "b", EDGE_ID, "wss://other.test/edge/ws");
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_astra-edge"))
            .env_clear()
            .env("HOME", root.path())
            .env("ASTRA_LOCAL_STATE_ROOT", &state)
            .args(args)
            .output()
            .unwrap();
        let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
        assert!(!text.contains("fixture-value"));
        assert!(text.contains("example.test/edge/ws"));
        (output.status.code(), text)
    };
    assert_eq!(run(&["list"]).0, Some(0));
    assert_eq!(run(&["stop", "--edge-id", EDGE_ID]).0, Some(2));
    let (code, status) = run(&["status", "--edge-id", EDGE_ID, "--server-url", private]);
    assert_eq!(code, Some(0));
    assert!(!status.contains("other.test"));
}

#[test]
fn list_shows_local_runner_records_and_is_discoverable() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let run = |argument: &str| {
        Command::new(env!("CARGO_BIN_EXE_astra-edge"))
            .env_clear()
            .env("HOME", root.path())
            .env("ASTRA_LOCAL_STATE_ROOT", &state)
            .arg(argument)
            .output()
            .unwrap()
    };
    let help = run("--help");
    let help_text = String::from_utf8_lossy(&help.stdout);
    for action in ["list", "status", "logs", "stop"] {
        assert!(
            help_text
                .lines()
                .any(|line| line.trim_start().starts_with(&format!("{action} "))),
            "{help_text}"
        );
    }
    let empty = run("list");
    assert!(empty.status.success(), "{empty:?}");
    assert!(String::from_utf8_lossy(&empty.stdout).contains("No managed runners."));

    for (slot, edge_id, server) in [
        ("a", "runner-one", "wss://qa.example.test/edge/ws"),
        ("b", "runner-one", "wss://prod.example.test/edge/ws"),
        ("c", "runner-two", "wss://prod.example.test/edge/ws"),
    ] {
        seed_stopped_runner(&state, slot, edge_id, server);
    }
    let listing = run("list");
    assert!(listing.status.success(), "{listing:?}");
    let rows = String::from_utf8_lossy(&listing.stdout);
    for (id, host) in [
        ("runner-one", "qa"),
        ("runner-one", "prod"),
        ("runner-two", "prod"),
    ] {
        assert!(
            rows.lines().any(|line| line.contains(id)
                && line.contains(&format!("wss://{host}.example.test/edge/ws"))
                && line.contains("stopped")
                && line.contains("/workspace")),
            "{rows}"
        );
    }
}

type Socket = WebSocketStream<TcpStream>;

// Tungstenite fixes the handshake callback's error type.
#[allow(clippy::result_large_err)]
async fn accept(listener: &TcpListener) -> Socket {
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = accept_hdr_async(stream, |req: &Request, response: Response| {
        assert!(
            req.headers()
                .get("authorization")
                .is_some_and(|value| value == "Bearer synthetic-pty-credential")
        );
        Ok(response)
    })
    .await
    .unwrap();
    assert!(
        matches!(receive(&mut socket).await, EdgeClientMessage::Auth { edge_agent_id, .. } if edge_agent_id == EDGE_ID)
    );
    socket
}

async fn authenticate(socket: &mut Socket) {
    send(
        socket,
        EdgeServerMessage::AuthOk {
            user_id: "user".into(),
            edge_id: EDGE_ID.into(),
            interaction_api_major: AGENT_INTERACTION_API_MAJOR.into(),
        },
    )
    .await;
}

async fn send(socket: &mut Socket, message: EdgeServerMessage) {
    socket
        .send(Message::Text(
            serde_json::to_string(&message).unwrap().into(),
        ))
        .await
        .unwrap();
}

async fn receive(socket: &mut Socket) -> EdgeClientMessage {
    loop {
        if let Message::Text(text) = socket.next().await.unwrap().unwrap() {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

async fn wait_for_file(path: &Path) {
    while !path.exists() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_parent(parent: &mut Child) -> std::process::ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = parent.try_wait().unwrap() {
            return status;
        }
        if started.elapsed() > Duration::from_secs(15) {
            let _ = parent.kill();
            let _ = parent.wait();
            panic!("connect command did not return");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn terminal_close_reconnect_and_stop_preserve_invocation_custody() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runner = Runner::new(&listener);
        // A stale pre-server file must neither gate startup nor be imported.
        let mut legacy_key = Sha256::new();
        legacy_key.update(EDGE_ID.as_bytes());
        legacy_key.update([0]);
        legacy_key.update(
            runner
                .root
                .path()
                .canonicalize()
                .unwrap()
                .as_os_str()
                .as_encoded_bytes(),
        );
        let journals = runner.root.path().join("state/edge-invocations");
        std::fs::create_dir_all(&journals).unwrap();
        let stale = journals.join(format!("{:x}.json", legacy_key.finalize()));
        std::fs::write(&stale, b"unreadable old journal format").unwrap();

        // A relative PATH entry cannot locate the same program after cd.
        std::os::unix::fs::symlink(
            env!("CARGO_BIN_EXE_astra-edge"),
            runner.root.path().join("astra-edge"),
        )
        .unwrap();
        let mut command = runner.command();
        command.env("PATH", ".:/usr/bin:/bin");
        let (mut parent, terminal) = runner.launch_with(command);
        let mut first = accept(&listener).await;
        assert!(
            parent.try_wait().unwrap().is_none(),
            "connect returned before authentication"
        );
        authenticate(&mut first).await;
        assert!(wait_for_parent(&mut parent).await.success());
        drop(terminal);
        let mut printed = String::new();
        parent
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut printed)
            .unwrap();
        assert!(!printed.contains("synthetic-pty-credential"));
        assert!(printed.contains("Edge ID"));
        assert!(printed.contains("Server URL"));
        let list = runner.manage("list");
        assert!(list.status.success());
        assert!(
            String::from_utf8_lossy(&list.stdout)
                .lines()
                .any(|row| row.contains(EDGE_ID)
                    && row.contains(&runner.server)
                    && row.contains("connected"))
        );
        let run_printed = |action: &str| {
            let command = printed_management_command(&printed, action);
            assert!(!command.contains("--server-url"), "{command}");
            Command::new("/bin/sh")
                .env_clear()
                .env("HOME", runner.root.path())
                .current_dir("/")
                .args(["-c", command])
                .output()
                .unwrap()
        };
        let status = run_printed("status");
        assert!(
            status.status.success()
                && String::from_utf8_lossy(&status.stderr).contains("phase: connected")
        );
        let logs = run_printed("logs");
        assert!(logs.status.success());
        let logs = String::from_utf8(logs.stdout).unwrap();
        assert!(logs.contains("authenticating"));
        assert!(!logs.contains("synthetic-pty-credential"));

        let identity =
            ToolInvocationIdentity::new("user", "session", "run", "chain", "pty-call").unwrap();
        let request_id = identity.storage_key();
        send(
            &mut first,
            EdgeServerMessage::ToolRequest {
                approved_bash_write: None,
                request_id: request_id.clone(),
                identity: Box::new(identity),
                delivery_generation: 1,
                tool: "bash".into(),
                args: serde_json::json!({"command": "touch started; sleep 30; touch leaked"}),
                runtime_process_authorization: None,
                runtime_process_authorization_required: false,
                timeout_secs: Some(30),
                execution_deadline_unix_ms: None,
                execution_timeout_ms: None,
                command_timeout_cap_ms: None,
                execution_ceiling: None,
                traceparent: None,
                tracestate: None,
            },
        )
        .await;
        wait_for_file(&runner.root.path().join("started")).await;
        drop(first);

        let mut second = accept(&listener).await;
        authenticate(&mut second).await;
        loop {
            if let EdgeClientMessage::ToolResult {
                request_id: received,
                delivery_generation,
                is_error,
                output,
                ..
            } = receive(&mut second).await
            {
                assert_eq!(received, request_id);
                assert_eq!(delivery_generation, 1);
                assert!(is_error && output.contains("cancelled"));
                break;
            }
        }
        send(
            &mut second,
            EdgeServerMessage::ToolResultAck {
                request_id,
                delivery_generation: 1,
            },
        )
        .await;
        send(
            &mut second,
            EdgeServerMessage::Closing {
                reason: "test reconnect after result acknowledgement".into(),
            },
        )
        .await;
        let mut third = accept(&listener).await;
        authenticate(&mut third).await;
        assert!(run_printed("stop").status.success());
        runner.phase("stopped");
        assert!(!runner.root.path().join("leaked").exists());
        let mut current_key = Sha256::new();
        current_key.update(EDGE_ID.as_bytes());
        current_key.update([0]);
        current_key.update(runner.server.as_bytes());
        current_key.update([0]);
        current_key.update(
            runner
                .root
                .path()
                .canonicalize()
                .unwrap()
                .as_os_str()
                .as_encoded_bytes(),
        );
        let current = journals.join(format!("{:x}.json", current_key.finalize()));
        assert!(current.with_extension("json.wal").exists());
        assert!(!astra_edge::has_pending_invocation_results(current).await);
        assert_eq!(
            std::fs::read(&stale).unwrap(),
            b"unreadable old journal format"
        );
        assert!(!stale.with_extension("json.lock").exists());
    })
    .await
    .expect("managed runner journey timed out");
}

#[test]
fn list_reports_unreadable_stopped_records_alongside_readable_ones() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let broken = state.join("edge-runners/broken");
    std::fs::create_dir_all(&broken).unwrap();
    std::fs::write(broken.join("metadata.json"), b"{").unwrap();
    std::fs::write(broken.join("edge.log"), "retained").unwrap();
    let list = || {
        Command::new(env!("CARGO_BIN_EXE_astra-edge"))
            .env_clear()
            .env("HOME", root.path())
            .env("ASTRA_LOCAL_STATE_ROOT", &state)
            .arg("list")
            .output()
            .unwrap()
    };
    let only = list();
    assert_eq!(only.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&only.stdout).contains("No managed runners."));
    assert!(String::from_utf8_lossy(&only.stderr).contains("broken"));
    seed_stopped_runner(&state, "good", EDGE_ID, "https://example.test");
    let mixed = list();
    assert_eq!(mixed.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&mixed.stderr).contains("broken"));
    assert!(String::from_utf8_lossy(&mixed.stdout).contains(EDGE_ID));
}

#[tokio::test]
async fn printed_stop_stays_in_the_launch_root_when_the_shell_overrides_it() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut intended = Runner::new(&listener);
        intended.state_dir = ".astra";
        let other = Runner::new(&listener);
        // The launch shell resolves the bare name to the right binary. The
        // destination shell resolves it to a launcher that sets its own root.
        use std::os::unix::fs::PermissionsExt;
        let binary = std::path::Path::new(env!("CARGO_BIN_EXE_astra-edge"));
        let mut launch = intended.command();
        launch.env("PATH", binary.parent().unwrap());
        let (_first, printed) = intended.connect_with(&listener, launch).await;
        let (_second, _) = other.connect(&listener).await;
        let launcher = other.root.path().join("astra-edge");
        std::fs::write(
            &launcher,
            r#"#!/bin/sh
export ASTRA_LOCAL_STATE_ROOT="$OTHER_ROOT"
exec "$EDGE_BINARY" "$@"
"#,
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
        let result = Command::new("/bin/sh")
            .env_clear()
            .env("PATH", other.root.path())
            .env("OTHER_ROOT", other.root.path().join(other.state_dir))
            .env("EDGE_BINARY", binary)
            .env("HOME", intended.root.path())
            .env(
                "ASTRA_LOCAL_STATE_ROOT",
                other.root.path().join(other.state_dir),
            )
            .current_dir("/")
            .args(["-c", printed_management_command(&printed, "stop")])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        intended.phase("stopped");
        other.phase("connected");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn list_observes_a_connected_runner_with_read_only_locks() {
    use std::os::unix::fs::PermissionsExt;
    tokio::time::timeout(Duration::from_secs(30), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runner = Runner::new(&listener);
        let (_socket, _) = runner.connect(&listener).await;
        let registry = runner
            .root
            .path()
            .join(runner.state_dir)
            .join("edge-runners");
        let dir = std::fs::read_dir(&registry)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        let locks = [
            registry.join("registry.lock"),
            dir.join("instance.lock"),
            dir.join("connected.lock"),
            dir.join("start.lock"),
        ];
        for path in &locks {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o400)).unwrap();
        }
        let listing = runner.manage("list");
        for path in &locks {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert!(listing.status.success(), "{listing:?}");
        assert!(
            String::from_utf8_lossy(&listing.stdout)
                .lines()
                .any(|row| row.contains(EDGE_ID) && row.contains("connected"))
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn printed_stop_selects_the_connected_server_when_the_id_is_shared() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runner = Runner::new(&listener);
        let state = runner.root.path().join("state");
        let other = "wss://other.example.test/edge/ws";
        seed_stopped_runner(&state, "other", EDGE_ID, other);

        let (_socket, printed) = runner.connect(&listener).await;
        assert!(!printed_management_command(&printed, "status").contains("--server-url"));
        for action in ["logs", "stop"] {
            let command = printed_management_command(&printed, action);
            assert!(
                command.contains("--server-url") && command.contains(&runner.server),
                "{command}"
            );
        }
        let ambiguous = runner
            .command()
            .args(["stop", "--edge-id", EDGE_ID])
            .output()
            .unwrap();
        assert_eq!(ambiguous.status.code(), Some(2));
        runner.phase("connected");

        let stopped = Command::new("/bin/sh")
            .env_clear()
            .env("HOME", runner.root.path())
            .current_dir("/")
            .args(["-c", printed_management_command(&printed, "stop")])
            .output()
            .unwrap();
        assert!(stopped.status.success(), "{stopped:?}");
        runner.phase("stopped");
        assert!(state.join("edge-runners/other/metadata.json").is_file());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_startup_returns_failure_and_retires_the_child() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runner = Runner::new(&listener);
        let (mut parent, _terminal) = runner.launch();
        let mut socket = accept(&listener).await;
        send(
            &mut socket,
            EdgeServerMessage::AuthError {
                message: "test rejection".into(),
            },
        )
        .await;
        assert!(!wait_for_parent(&mut parent).await.success());
        assert!(
            socket
                .next()
                .await
                .is_none_or(|frame| !matches!(frame, Ok(Message::Text(_))))
        );
        runner.phase("authentication-failure");
        assert!(runner.manage("stop").status.success());
    })
    .await
    .expect("authentication failure journey timed out");
}
