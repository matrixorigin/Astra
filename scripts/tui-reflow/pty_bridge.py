"""JSON transport for a real Astra process attached to a controlling PTY."""

import base64
import fcntl
import json
import os
from pathlib import Path
import pty
import select
import signal
import struct
import sys
import termios


def resize(fd, columns, rows):
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0))


def launch(binary, root, history_rows, *, tmux=False):
    os.chdir(root)
    # Explicit local roots and a fake gateway handoff keep this independent of
    # developer credentials, configuration, model access and an Astra server.
    env = {
        "PATH": os.environ["PATH"],
        "TERM": "xterm-256color",
        "ASTRA_ACCESS_TOKEN": "resize-test-not-a-real-token",
        "ASTRA_API_URL": "http://127.0.0.1:9",
        "ASTRA_LOCAL_STATE_ROOT": root + "/state",
        "ASTRA_CLI_CREDENTIALS_DIR": root + "/credentials",
        "MOI_AUTH_DIR": root + "/auth",
        "MOI_AGENT_CALL": "1",
    }
    if tmux:
        env.update(TERM=os.environ["TERM"], TMUX=os.environ["TMUX"], HOME=root)
    # This is an explicitly provisioned standalone test profile, not a fresh
    # profile label that is allowed to choose an account system implicitly.
    credentials = Path(env["ASTRA_CLI_CREDENTIALS_DIR"])
    credentials.mkdir(mode=0o700, parents=True, exist_ok=True)
    profile = credentials / "credentials.json"
    profile.write_text(json.dumps({
        "current_profile": "resize-test",
        "profiles": {"resize-test": {"account_id": "resize-test-account"}},
    }))
    profile.chmod(0o600)
    # Shell output preceding Astra must survive, including native reflow.
    for row in range(int(history_rows)):
        os.write(1, f"REFLOW-{row:02d} ".encode() + b"wide-line " * 21 + b"\r\n")
    os.write(1, b"RESIZE_HISTORY_SENTINEL " + b"history " * 20 + b"\r\n")
    os.execve(binary, [binary, "--api-url", env["ASTRA_API_URL"],
                       "--profile", "resize-test", "--model", "resize-model",
                       "--no-instructions", "interactive"], env)


binary, root, history_rows = sys.argv[1:4]
if sys.argv[4:] == ["--tmux"]:
    launch(binary, root, history_rows, tmux=True)

pid, fd = pty.fork()
if pid == 0:
    resize(0, 100, 30)
    launch(binary, root, history_rows)

pending_commands = bytearray()
running = True
requested_stop = False
try:
    while running:
        ready, _, _ = select.select([fd, sys.stdin], [], [], 1)
        if fd in ready:
            try:
                data = os.read(fd, 65536)
            except OSError:
                break
            if not data:
                break
            print(json.dumps({"data": base64.b64encode(data).decode()}), flush=True)
        if sys.stdin in ready:
            # select observes the fd, not TextIO's hidden read-ahead buffer.
            # Decode every complete command from the same raw read in order.
            data = os.read(sys.stdin.fileno(), 65536)
            if not data:
                break
            pending_commands.extend(data)
            while b"\n" in pending_commands:
                line, _, rest = pending_commands.partition(b"\n")
                pending_commands = bytearray(rest)
                command = json.loads(line)
                if "resize" in command:
                    resize(fd, *command["resize"])
                    print(json.dumps({"resize": command["resize"]}), flush=True)
                elif "input" in command:
                    os.write(fd, command["input"].encode())
                elif "stop" in command:
                    requested_stop = True
                    running = False
                    break

finally:
    try:
        os.kill(pid, signal.SIGHUP)
    except ProcessLookupError:
        pass
    os.close(fd)
    child_status = os.waitpid(pid, 0)[1]

# Deliberate SIGHUP cleanup is a successful harness stop. Natural child exit,
# including /exit, must expose the real Astra status to the Node assertions.
if not requested_stop:
    sys.exit(os.waitstatus_to_exitcode(child_status))
