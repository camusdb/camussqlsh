#!/usr/bin/env python3
"""Smoke test for a Native AOT build of camus-cli.

A Native AOT build can fail at run time where the JIT build works: trimming removes members that
reflection needs, and the reflection-based JSON serializer is off. The unit tests run under JIT, so
they do not see these failures. This script runs the published binary against a temporary CamusDB
server and checks the main paths.

    python scripts/aot_smoke.py --cli <AOT binary> --server <camusdb tool>

Install the server with: dotnet tool install CamusDB.Server --tool-path <dir>

The script starts the server on free ports, with its data in a temporary folder, and stops it at the
end. Without --server, only the checks that need no server run. The shell's state files go to the same folder through XDG_STATE_HOME. On Windows the shell
ignores XDG_STATE_HOME, so the history check runs there only when CI is set. The checks that need a
terminal use a pty, so they run on Linux and macOS only.

The exit code is 0 when each check passes, and 1 when a check fails.
"""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

RUN_TIMEOUT = 120
OUTPUT_LIMIT = 1_000_000
SERVER_START_TIMEOUT = 120
IS_WINDOWS = os.name == "nt"
BACKSLASH = chr(92)

# Spectre.Console reads these CI variables and then turns its prompts off, also in a real terminal.
# The pty checks remove them, so that the shell sees the terminal of a user.
SPECTRE_CI_VARIABLES = [
    "APPVEYOR", "BITBUCKET_COMMIT", "BITBUCKET_REPO_OWNER", "BITBUCKET_REPO_SLUG", "BITRISE_BUILD_URL",
    "BuildRunner", "CI_SERVER", "ContinuaCI.Version", "GITHUB_ACTIONS", "GO_SERVER_URL", "JENKINS_URL",
    "TEAMCITY_VERSION", "TF_BUILD", "TRAVIS", "bamboo_buildNumber",
]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def indent(text, limit=40):
    lines = text.strip().splitlines()[-limit:]
    return "\n".join("    " + line for line in lines)


def executable(path):
    path = os.path.abspath(path)
    if IS_WINDOWS and not path.lower().endswith(".exe") and os.path.exists(path + ".exe"):
        path += ".exe"
    return path


class Smoke:
    def __init__(self, cli, server, work):
        self.cli = executable(cli)
        self.server = executable(server) if server else None
        self.work = work
        self.failures = []
        self.server_proc = None
        self.server_log = os.path.join(work, "server.log")

        self.http_port = free_port()
        self.grpc_port = free_port()
        self.raft_port = free_port()
        self.grpc = f"Endpoint=http://localhost:{self.grpc_port};Protocol=grpc"
        self.rest = f"Endpoint=http://localhost:{self.http_port};Protocol=rest"

        self.env = dict(os.environ)
        self.env["XDG_STATE_HOME"] = os.path.join(work, "state")
        self.env["NO_COLOR"] = "1"
        self.env.pop("CAMUS_PASSWORD", None)
        self.env.pop("CAMUS_FORCE_RICH", None)

    # --- the server ---------------------------------------------------------------------------

    def start_server(self):
        data = os.path.join(self.work, "data")
        args = [
            self.server, "--mode", "standalone", "--data-dir", data,
            "--http-port", str(self.http_port), "--grpc-port", str(self.grpc_port),
            "--raft-port", str(self.raft_port), "--memory-profile", "dev",
        ]
        log = open(self.server_log, "wb")
        self.server_proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)

        deadline = time.time() + SERVER_START_TIMEOUT
        while time.time() < deadline:
            if self.server_proc.poll() is not None:
                raise RuntimeError(f"The server stopped with exit code {self.server_proc.returncode}.")
            try:
                with urllib.request.urlopen(f"http://localhost:{self.http_port}/ping", timeout=2) as reply:
                    if reply.status == 200:
                        return
            except OSError:
                pass
            time.sleep(0.5)
        raise RuntimeError(f"The server did not answer /ping in {SERVER_START_TIMEOUT} s.")

    def stop_server(self):
        if self.server_proc is None or self.server_proc.poll() is not None:
            return
        self.server_proc.terminate()
        try:
            self.server_proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.server_proc.kill()
            self.server_proc.wait()

    def server_log_tail(self):
        try:
            with open(self.server_log, encoding="utf-8", errors="replace") as f:
                return f.read()
        except OSError:
            return ""

    # --- running the shell --------------------------------------------------------------------

    def run(self, *args, stdin_text=None):
        """Runs the shell with no terminal. A run that does not end in RUN_TIMEOUT is a failure."""
        options = dict(capture_output=True, text=True, encoding="utf-8", errors="replace",
                       timeout=RUN_TIMEOUT, env=self.env)
        if stdin_text is None:
            options["stdin"] = subprocess.DEVNULL
        else:
            options["input"] = stdin_text
        return subprocess.run([self.cli, *args], **options)

    def run_piped(self, *args, stdin_text, limit=OUTPUT_LIMIT):
        """Runs the shell with input from a pipe, and its output in files, not in memory. A shell that
        loops on its input fills its output fast, so the run stops when the output passes `limit` bytes.
        Returns None when the run stops that way or does not end in RUN_TIMEOUT."""
        out_path = os.path.join(self.work, "piped.out")
        err_path = os.path.join(self.work, "piped.err")
        with open(out_path, "wb") as out, open(err_path, "wb") as err:
            proc = subprocess.Popen([self.cli, *args], stdin=subprocess.PIPE, stdout=out, stderr=err, env=self.env)
            try:
                proc.stdin.write(stdin_text.encode("utf-8"))
                proc.stdin.close()
            except OSError:  # the shell ended before it read the input
                pass
            end = time.monotonic() + RUN_TIMEOUT
            while proc.poll() is None:
                if time.monotonic() > end or os.path.getsize(out_path) + os.path.getsize(err_path) > limit:
                    proc.kill()
                    proc.wait()
                    return None
                time.sleep(0.1)
        with open(out_path, encoding="utf-8", errors="replace") as f:
            stdout = f.read()
        with open(err_path, encoding="utf-8", errors="replace") as f:
            stderr = f.read()
        return subprocess.CompletedProcess(args, proc.returncode, stdout, stderr)

    def check(self, name, ok, detail=""):
        print(("PASS  " if ok else "FAIL  ") + name, flush=True)
        if not ok:
            self.failures.append(name)
            if detail:
                print(indent(detail), flush=True)

    def skip(self, name, reason):
        print(f"SKIP  {name} ({reason})", flush=True)

    def expect(self, name, args, predicate, stdin_text=None, piped=False):
        """Runs the shell and checks the result. No run may print an unhandled exception. With piped,
        the run uses run_piped."""
        if piped:
            r = self.run_piped(*args, stdin_text=stdin_text)
            if r is None:
                self.check(name, False, f"The shell did not end in {RUN_TIMEOUT} s, or its output passed 1 MB: {args}")
                return None
        else:
            try:
                r = self.run(*args, stdin_text=stdin_text)
            except subprocess.TimeoutExpired:
                self.check(name, False, f"The shell did not end in {RUN_TIMEOUT} s: {args}")
                return None
        output = r.stdout + r.stderr
        try:
            ok = "Unhandled exception" not in output and predicate(r)
        except Exception as ex:  # a predicate that cannot parse the output is a failure too
            ok = False
            output += f"\n[check raised {type(ex).__name__}: {ex}]"
        self.check(name, ok, f"exit code {r.returncode}\n{output}")
        return r

    # --- checks ------------------------------------------------------------------------------

    def check_command_line(self):
        # These three runs exercise CommandLineParser, which finds the options through reflection.
        self.expect("--help prints the usage", ["--help"],
                    lambda r: r.returncode == 0 and "Usage: camus-cli" in r.stdout)
        self.expect("-v prints the version", ["-v"],
                    lambda r: r.returncode == 0 and "CamusDb.SqlSh " in r.stdout + r.stderr)
        self.expect("an unknown option is reported", ["--bogus-option"],
                    lambda r: "Option 'bogus-option' is unknown." in r.stdout + r.stderr)

    def create_database(self):
        # The first statement can come before the gRPC endpoint is ready, so it gets a few tries.
        r = None
        for _ in range(10):
            r = self.run("-c", self.grpc, "--no-history", "-e", "CREATE DATABASE smoke; CREATE DATABASE demo")
            if r.returncode == 0:
                break
            time.sleep(1)
        self.check("CREATE DATABASE over gRPC", r.returncode == 0, f"exit code {r.returncode}\n{r.stdout}{r.stderr}")
        return r.returncode == 0

    def check_statements(self):
        grpc = self.grpc + ";Database=smoke"
        rest = self.rest + ";Database=smoke"
        rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]

        self.expect("CREATE TABLE and INSERT over gRPC",
                    ["-c", grpc, "--no-history", "-e",
                     "CREATE TABLE t (id INT64 PRIMARY KEY, name STRING); "
                     "INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'b')"],
                    lambda r: r.returncode == 0)
        self.expect("SELECT over gRPC as a table",
                    ["-c", grpc, "--no-history", "-e", "SELECT id, name FROM t ORDER BY id"],
                    lambda r: r.returncode == 0 and "2 rows in set" in r.stdout + r.stderr)
        self.expect("SELECT over gRPC as JSON",
                    ["-c", grpc, "--no-history", "--format", "json", "-e", "SELECT id, name FROM t ORDER BY id"],
                    lambda r: r.returncode == 0 and json.loads(r.stdout) == rows)
        self.expect("SELECT over REST as JSON",
                    ["-c", rest, "--no-history", "--format", "json", "-e", "SELECT id, name FROM t ORDER BY id"],
                    lambda r: r.returncode == 0 and json.loads(r.stdout) == rows)
        self.expect("SELECT over gRPC as YAML",
                    ["-c", grpc, "--no-history", "--format", "yaml", "-e", "SELECT id, name FROM t ORDER BY id"],
                    lambda r: r.returncode == 0 and "- id: 2" in r.stdout and 'name: "b"' in r.stdout)

        script = os.path.join(self.work, "count.sql")
        with open(script, "w", encoding="utf-8") as f:
            f.write("SELECT COUNT(*) AS n FROM t;\n")
        self.expect("-f runs a script file",
                    ["-c", grpc, "--no-history", "--format", "json", "-f", script],
                    lambda r: r.returncode == 0 and json.loads(r.stdout) == [{"n": 2}])
        self.expect("-f - reads the script from standard input",
                    ["-c", grpc, "--no-history", "--format", "json", "-f", "-"],
                    lambda r: r.returncode == 0 and json.loads(r.stdout) == [{"n": 2}],
                    stdin_text="SELECT COUNT(*) AS n FROM t;\n")
        # Without -e and -f, input from a pipe runs as -f - does. Before, the prompt failed on each read
        # of the pipe and printed the error again and again, without end.
        self.expect("piped input without -f runs as a script and stops at exit",
                    ["-c", grpc, "--no-history", "--format", "json"],
                    lambda r: r.returncode == 0 and json.loads(r.stdout) == [{"n": 2}],
                    stdin_text="SELECT COUNT(*) AS n FROM t;\nexit\nSELECT 1 AS after_exit;\n",
                    piped=True)

        csv_path = os.path.join(self.work, "t.csv")

        def csv_written(r):
            with open(csv_path, encoding="utf-8") as f:
                return r.returncode == 0 and f.read().splitlines() == ["id,name", "1,a", "2,b"]

        self.expect("\\export csv writes the file",
                    ["-c", grpc, "--no-history", "-e", f"{BACKSLASH}export csv to {csv_path} SELECT id, name FROM t ORDER BY id"],
                    csv_written)

        self.expect("a statement error gives exit code 1",
                    ["-c", grpc, "--no-history", "-e", "SELECT * FROM no_such_table"],
                    lambda r: r.returncode == 1)
        self.expect("--read-only refuses a write",
                    ["-c", grpc, "--no-history", "--read-only", "-e", "INSERT INTO t (id, name) VALUES (3, 'c')"],
                    lambda r: r.returncode == 1)

    def check_workload(self):
        self.expect("workload init bank",
                    ["workload", "init", "bank", "-c", self.grpc],
                    lambda r: r.returncode == 0 and "Bank workload initialized" in r.stdout)
        self.expect("workload run bank",
                    ["workload", "run", "bank", "-c", self.grpc, "--duration", "2"],
                    lambda r: r.returncode == 0 and "Done:" in r.stdout)

    def state_file(self, name):
        if IS_WINDOWS:
            return os.path.join(os.environ["LOCALAPPDATA"], "camusdb", name)
        return os.path.join(self.env["XDG_STATE_HOME"], "camusdb", name)

    def check_history_load(self):
        if IS_WINDOWS and not os.environ.get("CI"):
            self.skip("the history file loads", "on Windows the check writes the real history file; set CI to run it")
            return
        path = self.state_file("history.json")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # The text that the reflection serializer of earlier versions wrote: ' is escaped.
        with open(path, "w", encoding="utf-8") as f:
            f.write('["select 1","select ' + BACKSLASH + "u0027a" + BACKSLASH + 'u0027"]')
        self.expect("the history file loads",
                    ["-c", self.grpc + ";Database=smoke", "-e", "SELECT 1"],
                    lambda r: r.returncode == 0
                    and "Found invalid history" not in r.stdout + r.stderr
                    and "statement history is disabled" not in r.stdout + r.stderr)

    # --- checks with a terminal (pty) --------------------------------------------------------

    def drive(self, args, keys, extra_env=None):
        """Runs the shell in a pty and types the keys. Returns (ended, exit code, output). A shell that
        writes more than OUTPUT_LIMIT bytes is stopped: it loops."""
        import fcntl
        import pty
        import select
        import signal
        import struct
        import termios

        env = dict(self.env)
        env.pop("NO_COLOR", None)
        for name in SPECTRE_CI_VARIABLES:
            env.pop(name, None)
        env["TERM"] = "xterm-256color"
        env.update(extra_env or {})

        pid, fd = pty.fork()
        if pid == 0:
            os.execve(self.cli, [self.cli, *args], env)
        fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 120, 0, 0))

        out = bytearray()

        def read(seconds, quiet):
            # Reads for up to `seconds`. Stops early when no output came for `quiet` seconds.
            end = time.time() + seconds
            last = time.time()
            while time.time() < end and len(out) <= OUTPUT_LIMIT:
                ready, _, _ = select.select([fd], [], [], 0.1)
                if ready:
                    try:
                        data = os.read(fd, 65536)
                    except OSError:
                        return
                    if not data:
                        return
                    out.extend(data)
                    last = time.time()
                elif out and time.time() - last >= quiet:
                    return

        read(30, quiet=1.5)
        for key in keys:
            try:
                os.write(fd, key)
            except OSError:  # the shell ended
                break
            read(10, quiet=1.0)

        status = None
        end = time.time() + 15
        while time.time() < end and len(out) <= OUTPUT_LIMIT:
            done, st = os.waitpid(pid, os.WNOHANG)
            if done == pid:
                status = st
                break
            read(0.2, quiet=0.2)
        if status is None:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
        os.close(fd)
        code = os.waitstatus_to_exitcode(status) if status is not None else None
        return status is not None, code, out.decode("utf-8", errors="replace")

    def check_terminal(self):
        if IS_WINDOWS:
            self.skip("the prompt saves the history at exit", "no pty on Windows")
            self.skip("the TUI saves its tabs at Ctrl+Q", "no pty on Windows")
            self.skip("the prompt stops when it cannot read", "no pty on Windows")
            return

        # A line typed in one burst counts as a paste, so Enter goes on its own.
        ended, code, output = self.drive(
            ["-c", self.grpc + ";Database=smoke"],
            [b"select 42 as smoke_prompt;", b"\r", b"exit", b"\r"])
        history = self.read_json(self.state_file("history.json"))
        self.check("the prompt saves the history at exit",
                   ended and code == 0 and "Unhandled exception" not in output
                   and isinstance(history, list) and "select 42 as smoke_prompt;" in history,
                   f"ended={ended} exit code={code} history={history}\n{output}")

        ended, code, output = self.drive(
            ["--tui", "-c", self.grpc + ";Database=smoke"],
            [b"select 7 as smoke_tab;", b"\x11"])
        tabs = self.read_json(self.state_file("tui-tabs.json"))
        self.check("the TUI saves its tabs at Ctrl+Q",
                   ended and code == 0 and "Unhandled exception" not in output
                   and isinstance(tabs, dict) and tabs.get("tabs") == ["select 7 as smoke_tab;"],
                   f"ended={ended} exit code={code} tabs={tabs}\n{output}")

        # With GITHUB_ACTIONS set, Spectre.Console turns the prompts off, and each read of the prompt
        # fails. The shell must stop with exit code 1. Before, it printed the error again and again.
        ended, code, output = self.drive(
            ["-c", self.grpc + ";Database=smoke"], [], extra_env={"GITHUB_ACTIONS": "true"})
        self.check("the prompt stops when it cannot read",
                   ended and code == 1 and "The prompt cannot read input here." in output,
                   f"ended={ended} exit code={code}\n{output}")

    @staticmethod
    def read_json(path):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    # --- all ---------------------------------------------------------------------------------

    def run_all(self):
        print(f"Binary: {self.cli} ({os.path.getsize(self.cli) / 1024 / 1024:.1f} MB)", flush=True)
        self.check_command_line()

        if self.server is None:
            self.skip("the checks that need a server", "no --server")
            return
        try:
            self.start_server()
        except RuntimeError as ex:
            self.check("the server starts", False, f"{ex}\n{self.server_log_tail()}")
            return
        try:
            if self.create_database():
                self.check_statements()
                self.check_workload()
                self.check_history_load()
                self.check_terminal()
        finally:
            self.stop_server()


def main():
    parser = argparse.ArgumentParser(description="Smoke test for a Native AOT build of camus-cli.")
    parser.add_argument("--cli", required=True, help="the published binary")
    parser.add_argument("--server", help="the camusdb command of the CamusDB.Server tool; without it, only "
                        "the checks that need no server run")
    args = parser.parse_args()

    work = tempfile.mkdtemp(prefix="camus-aot-smoke-")
    smoke = Smoke(args.cli, args.server, work)
    try:
        smoke.run_all()
    finally:
        smoke.stop_server()

    if smoke.failures:
        print(f"\n{len(smoke.failures)} check(s) failed. The files are in {work}.")
        print("Server log:\n" + indent(smoke.server_log_tail()))
        return 1

    shutil.rmtree(work, ignore_errors=True)
    print("\nAll checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
