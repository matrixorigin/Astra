"""Exercise the backup entrypoint with a fixed clock and synthetic dump streams."""

import gzip
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest


OPS = Path(__file__).resolve().parent


class BackupTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.backups = self.root / "test backups"
        self.backups.mkdir()
        self.archive = self.backups / "astra_backup_20260224_091500.sql.gz"
        self.env = {
            "PATH": f"{self.root}:{os.defpath}",
            "TMPDIR": str(self.root),
            "MATRIXONE_HOST": "fixture.invalid",
            "MATRIXONE_PASSWORD": "fixture",
            "BACKUP_DIR": str(self.backups),
        }
        self.stub("docker", "exit 1")
        self.stub("date", "echo 20260224_091500")
        self.stub("mysqldump", """
            printf '%s:' "$DUMP"
            if [ "$PAUSE" = yes ]; then
                touch "$DUMP.ready"
                read -r resume
            fi
            printf '%s' "$DUMP"
        """)

    def stub(self, command, script):
        path = self.root / command
        path.write_text("#!/bin/sh\nset -e\n" + script + "\n")
        path.chmod(0o700)

    def start(self, name, pause="no"):
        return subprocess.Popen(
            [OPS / "backup.sh"], cwd=self.root,
            env={**self.env, "DUMP": name, "PAUSE": pause},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    def wait_for_dump_or_exit(self, process, name):
        deadline = time.monotonic() + 10
        while process.poll() is None and not (self.root / f"{name}.ready").exists():
            if time.monotonic() > deadline:
                self.fail(f"backup {name} did not start")
            time.sleep(0.01)

    def test_same_second_dumps_cannot_mix(self):
        # Pause after each header, then let the first writer finish before the second.
        with self.start("AAAA", "yes") as first:
            self.wait_for_dump_or_exit(first, "AAAA")
            with self.start("BBBB", "yes") as second:
                self.wait_for_dump_or_exit(second, "BBBB")
                _, error = first.communicate("resume\n", timeout=10)
                second.communicate("resume\n", timeout=10)
        self.assertEqual(first.returncode, 0, error)
        self.assertNotEqual(second.returncode, 0)
        self.assertEqual(self.archive.stat().st_mode & 0o077, 0)
        self.assertEqual(gzip.decompress(self.archive.read_bytes()), b"AAAA:AAAA")
        self.assertEqual(list(self.backups.iterdir()), [self.archive])

    def test_existing_archive_and_plain_dump_survive(self):
        raw = self.archive.with_suffix("")
        raw.write_bytes(b"prior SQL")
        existing = gzip.compress(b"prior archive")
        self.archive.write_bytes(existing)
        with self.start("later") as process:
            process.communicate(timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(self.archive.read_bytes(), existing)
        self.assertEqual(raw.read_bytes(), b"prior SQL")
        self.assertCountEqual(self.backups.iterdir(), [raw, self.archive])

    def test_archive_created_during_dump_survives(self):
        with self.start("delayed", "yes") as process:
            self.wait_for_dump_or_exit(process, "delayed")
            existing = gzip.compress(b"other archive")
            self.archive.write_bytes(existing)
            process.communicate("resume\n", timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(self.archive.read_bytes(), existing)
        self.assertEqual(list(self.backups.iterdir()), [self.archive])

    def test_directory_created_at_archive_path_is_not_a_destination(self):
        with self.start("delayed", "yes") as process:
            self.wait_for_dump_or_exit(process, "delayed")
            self.archive.mkdir()
            process.communicate("resume\n", timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(list(self.archive.iterdir()), [])
        self.assertEqual(list(self.backups.iterdir()), [self.archive])

    def test_restore_reads_original_dump(self):
        with self.start("roundtrip") as process:
            _, error = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, error)
        self.stub("mysql", "cat > restored.sql")
        subprocess.run(
            [OPS / "restore.sh", self.archive], cwd=self.root, env=self.env,
            input="yes\n", text=True, capture_output=True, timeout=10, check=True,
        )
        self.assertEqual((self.root / "restored.sql").read_bytes(), b"roundtrip:roundtrip")

    def test_backup_and_restore_use_the_runtime_database_name(self):
        (self.root / ".env").write_text("ASTRA_DATABASE_PREFIX=dev_\nASTRA_DATABASE=runtime\n")
        self.stub("mysqldump", r'printf "%s\n" "$@" > backup.args; echo "fixture SQL"')
        self.stub("mysql", r'printf "%s\n" "$@" > restore.args; cat > restored.sql')
        for settings, expected in (
            ({}, "dev_runtime"),
            ({"ASTRA_DATABASE_PREFIX": "ci_", "ASTRA_DATABASE": "other"}, "ci_other"),
            ({"ASTRA_DATABASE_PREFIX": ""}, "runtime"),
            ({"ASTRA_DATABASE": ""}, "dev_"),
            ({"ASTRA_DATABASE_PREFIX": "trial_", "ASTRA_DATABASE": ""}, "trial_"),
        ):
            with self.subTest(settings=settings):
                env = {**self.env, **settings}
                subprocess.run([OPS / "backup.sh"], cwd=self.root, env=env,
                               capture_output=True, timeout=10, check=True)
                restore = subprocess.run(
                    [OPS / "restore.sh", self.archive], cwd=self.root, env=env,
                    input="yes\n", text=True, capture_output=True, timeout=10, check=True,
                )
                self.archive.unlink()
                self.assertIn(f"database '{expected}'", restore.stdout)
                for client in ("backup", "restore"):
                    args = (self.root / f"{client}.args").read_text().splitlines()
                    self.assertEqual(args[-1], expected)

    def test_invalid_database_name_stops_before_opening_a_client(self):
        (self.root / ".env").write_text("ASTRA_DATABASE_PREFIX=dev_\nASTRA_DATABASE=runtime\n")
        dump = self.root / "fixture.sql"
        dump.write_text("SELECT 1;\n")
        for client in ("mysql", "mysqldump"):
            self.stub(client, "touch invoked")
        for name in ("", "a" * 65, "界" * 22):
            env = {**self.env, "ASTRA_DATABASE_PREFIX": "", "ASTRA_DATABASE": name}
            for command in ([OPS / "backup.sh"], [OPS / "restore.sh", dump]):
                with self.subTest(command=command, name=name):
                    result = subprocess.run(command, cwd=self.root, env=env, input="yes\n",
                                            text=True, capture_output=True, timeout=10)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("database name", result.stderr)
                    self.assertFalse((self.root / "invoked").exists())

    def test_empty_connection_settings_cannot_redirect_a_restore_to_dotenv(self):
        settings = {
            "MATRIXONE_HOST": "database.example",
            "MATRIXONE_PORT": "17500",
            "MATRIXONE_USER": "fixture",
            "MATRIXONE_PASSWORD": "fixture",
        }
        (self.root / ".env").write_text("".join(f"{key}={value}\n" for key, value in settings.items()))
        self.stub("mysql", "touch invoked")
        dump = self.root / "fixture.sql"
        dump.write_text("SELECT 1;\n")
        for name in settings:
            with self.subTest(name=name):
                result = subprocess.run(
                    [OPS / "restore.sh", dump], cwd=self.root, env={**self.env, name: ""},
                    input="yes\n", text=True, capture_output=True, timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(name, result.stderr)
                self.assertFalse((self.root / "invoked").exists())

    def test_host_clients_use_the_configured_tcp_port_on_localhost(self):
        self.stub("curl", "exit 0")
        self.stub("docker", 'echo invoked >> docker.log; echo unrelated')
        self.env.update(MATRIXONE_HOST="localhost", MATRIXONE_PORT="16601")
        (self.root / ".env").write_text("MATRIXONE_HOST=127.0.0.1\nMATRIXONE_PORT=6001\n")
        sql = self.root / "fixture.sql"
        sql.write_text("SELECT 1;\n")
        for script, client in (
            ("backup.sh", "mysqldump"),
            ("restore.sh", "mysql"),
            ("health_check.sh", "mysql"),
        ):
            with self.subTest(script=script):
                self.stub(client, rf'printf "%s\n" "$@" > "{script}.args"')
                command = [OPS / script, sql] if script == "restore.sh" else [OPS / script]
                subprocess.run(
                    command, cwd=self.root, env=self.env, input="yes\n",
                    text=True, capture_output=True, timeout=10, check=True,
                )
                args = (self.root / f"{script}.args").read_text().splitlines()
                self.assertIn("-hlocalhost", args)
                self.assertIn("-P16601", args)
                self.assertIn("--protocol=TCP", args)
                self.assertFalse((self.root / "docker.log").exists())

    def compose_only(self):
        # Omit host SQL clients even when installed on the machine running the test.
        self.env.update(PATH=str(self.root), MATRIXONE_HOST="localhost", MATRIXONE_PORT="16601")
        for tool in ("bash", "dirname", "mkdir", "gzip", "mv", "rm", "rmdir", "du", "cut", "cat",
                     "grep"):
            (self.root / tool).symlink_to(shutil.which(tool))
        (self.root / "mysqldump").unlink()
        self.stub("curl", "exit 0")
        self.stub("docker", r"""
            if [ "$1" = "--host" ]; then shift 2; fi
            case "$1" in
                context) echo unix:///var/run/docker.sock ;;
                ps) printf '%s\n' "$CONTAINERS" ;;
                port)
                    [ "$3" = "6001/tcp" ]
                    case "$2" in
                        other) echo 127.0.0.1:6001 ;;
                        private) echo 192.0.2.2:16601 ;;
                        *) echo 0.0.0.0:16601 ;;
                    esac ;;
                exec)
                    printf '%s\n' "$*" >> exec.log
                    case "$*" in
                        *mysqldump*) echo 'sample dump' ;;
                        *SELECT*) ;;
                        *) cat > restored.sql ;;
                    esac ;;
                *) exit 1 ;;
            esac
        """)

    def test_compose_fallback_only_uses_the_matching_published_port(self):
        self.compose_only()
        self.env.update(CONTAINERS="other\nselected", ASTRA_DATABASE_PREFIX="ci_")
        sql = self.root / "input.sql"
        sql.write_text("fixture SQL")
        for script in ("backup.sh", "health_check.sh", "restore.sh"):
            args = [sql] if script == "restore.sh" else []
            subprocess.run(
                [OPS / script, *args], cwd=self.root, env=self.env, input="yes\n", text=True,
                capture_output=True, timeout=10, check=True,
            )
        calls = (self.root / "exec.log").read_text().splitlines()
        self.assertEqual(len(calls), 3)
        for call in calls:
            self.assertIn(" selected ", call)
            self.assertIn("-P6001", call)
            self.assertNotIn("fixture", call)
            if "SELECT" not in call:
                self.assertTrue(call.endswith(" ci_astra_runtime"), call)
        self.assertEqual((self.root / "restored.sql").read_text(), "fixture SQL")
        self.assertEqual(gzip.decompress(self.archive.read_bytes()), b"sample dump\n")

    def test_unverified_compose_target_cannot_receive_restore(self):
        self.compose_only()
        sql = self.root / "input.sql"
        sql.write_text("fixture SQL")
        for containers, daemon in (
            ("other", ""), ("private", ""), ("first\nsecond", ""),
            ("selected", "tcp://example.invalid:2376"),
        ):
            with self.subTest(containers=containers, daemon=daemon):
                result = subprocess.run(
                    [OPS / "restore.sh", sql], cwd=self.root,
                    env={**self.env, "CONTAINERS": containers, "DOCKER_HOST": daemon},
                    input="yes\n", text=True, capture_output=True, timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((self.root / "exec.log").exists())

    def test_host_restore_failure_never_falls_back_to_docker(self):
        self.env.update(MATRIXONE_HOST="127.0.0.1", MATRIXONE_PORT="6001")
        self.stub("docker", "touch docker.log")
        self.stub("mysql", "cat > received.sql; exit 1")
        sql = self.root / "input.sql"
        sql.write_text("fixture SQL")
        result = subprocess.run(
            [OPS / "restore.sh", sql], cwd=self.root, env=self.env,
            input="yes\n", text=True, capture_output=True, timeout=10,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.root / "received.sql").read_text(), "fixture SQL")
        self.assertFalse((self.root / "docker.log").exists())

    def test_failed_dump_is_not_published(self):
        self.stub("mysqldump", "printf partial; exit 1")
        with self.start("failed") as process:
            process.communicate(timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(list(self.backups.iterdir()), [])

    def test_failed_compression_leaves_no_plain_dump_or_archive(self):
        self.stub("gzip", "printf partial; exit 1")
        with self.start("failed") as process:
            process.communicate(timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(list(self.backups.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
