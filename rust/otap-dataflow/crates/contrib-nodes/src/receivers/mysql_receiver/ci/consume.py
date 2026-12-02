#!/usr/bin/env python3
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""Build and deliberately select real receiver tests inside an owned fixture."""

import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

import run as fixture

WORKSPACE = Path(__file__).resolve().parents[6]
PACKAGE = "otel-arrow-dfe-contrib-nodes"
ROOT = "receivers::mysql_receiver::"
OUTPUT_LIMIT = 256 * 1024
BUILD_LIMIT = 16 * 1024 * 1024
CLEANUP_TIMEOUT = 30


def names(module, *suffixes):
    return tuple(ROOT + module + "::" + suffix for suffix in suffixes)


SESSION = names("session::live_tests", "mysql_native_session",
                "inherited_transactions_are_rolled_back",
                "conversion_errors_retire_local_callbacks", "metadata_limits_retire_sessions")
EXECUTOR = names("execution::tests::live", *(
    "mysql_native_executor_" + suffix for suffix in (
        "modes", "union_snapshot", "grouped_snapshot", "byte_boundaries", "permanent_failures")))
ADAPTER = names("adapter::tests::live", *(
    "mysql_native_adapter_" + suffix for suffix in (
        "modes", "union_snapshot", "grouped_snapshot", "byte_boundaries", "permanent_failures",
        "availability_recovery")))
CONTROLLER = names("adapter::tests::live::controller", *(
    "mysql_native_controller_" + suffix for suffix in (
        "snapshot", "snapshot_limits", "scalar_restart", "permanent_nack", "byte_progression",
        "encoded_prefix", "permanent_and_timeout", "cancellation", "pressure", "reconnect",
        "exact_values")))
FACTORY = names("factory_tests", "mysql_native_factory_shared_runtime")
FACTORY_CHECKS = names("factory_tests", "factory_owns_exact_source_without_connecting",
                      "factory_redacts_lease_errors")
REGISTRATION = names("factory_tests", "mysql_factory_is_registered")[0]
# A single adapter module invocation intentionally includes all controller cases.
# No --test-threads override: the fixture's 64-connection cap supports this scope.
SCOPES = (
    (ROOT + "session::live_tests::", SESSION),
    (ROOT + "execution::tests::live::", EXECUTOR),
    (ROOT + "adapter::tests::live::", ADAPTER + CONTROLLER),
    (FACTORY[0], FACTORY),
)


class ConsumerError(RuntimeError):
    """Only fixed categories and runner-owned selectors may reach diagnostics."""


def require(condition, category):
    if not condition:
        raise ConsumerError(category)


class WindowsJob:
    """A gated bootstrap joins this non-breakaway job before it can spawn consumers."""

    def __init__(self):
        import ctypes
        from ctypes import wintypes

        class Limits(ctypes.Structure):
            _fields_ = [
                ("user", ctypes.c_int64), ("job", ctypes.c_int64), ("flags", wintypes.DWORD),
                ("minimum", ctypes.c_size_t), ("maximum", ctypes.c_size_t),
                ("count", wintypes.DWORD), ("affinity", ctypes.c_size_t),
                ("priority", wintypes.DWORD), ("scheduling", wintypes.DWORD),
            ]

        class Extended(ctypes.Structure):
            _fields_ = [("limits", Limits), ("io", ctypes.c_uint64 * 6),
                        ("memory", ctypes.c_size_t * 4)]

        class Accounting(ctypes.Structure):
            _fields_ = [("times", ctypes.c_int64 * 4), ("faults", wintypes.DWORD),
                        ("total", wintypes.DWORD), ("active", wintypes.DWORD),
                        ("terminated", wintypes.DWORD)]

        self.ctypes, self.accounting = ctypes, Accounting
        self.api = ctypes.WinDLL("kernel32", use_last_error=True)
        signatures = {
            "CreateJobObjectW": ([ctypes.c_void_p, wintypes.LPCWSTR], wintypes.HANDLE),
            "SetInformationJobObject": (
                [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD], wintypes.BOOL),
            "AssignProcessToJobObject": ([wintypes.HANDLE, wintypes.HANDLE], wintypes.BOOL),
            "TerminateJobObject": ([wintypes.HANDLE, wintypes.UINT], wintypes.BOOL),
            "QueryInformationJobObject": (
                [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
                 ctypes.c_void_p], wintypes.BOOL),
            "CloseHandle": ([wintypes.HANDLE], wintypes.BOOL),
            "PeekNamedPipe": (
                [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD, ctypes.c_void_p,
                 ctypes.c_void_p, ctypes.c_void_p], wintypes.BOOL),
        }
        for name, (arguments, result) in signatures.items():
            function = getattr(self.api, name)
            function.argtypes, function.restype = arguments, result
        self.handle = self.api.CreateJobObjectW(None, None)
        require(bool(self.handle), "process.job-create")
        limits = Extended()
        limits.limits.flags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE.
        if not self.api.SetInformationJobObject(
                self.handle, 9, ctypes.byref(limits), ctypes.sizeof(limits)):
            self.close()
            raise ConsumerError("process.job-configure")

    def assign(self, process):
        require(self.api.AssignProcessToJobObject(self.handle, int(process._handle)),
                "process.job-assign")

    def terminate(self):
        require(self.api.TerminateJobObject(self.handle, 1), "process.job-terminate")

    def empty(self):
        data = self.accounting()
        require(self.api.QueryInformationJobObject(
            self.handle, 1, self.ctypes.byref(data), self.ctypes.sizeof(data), None),
            "process.job-query")
        return data.active == 0

    def read(self, stream):
        import msvcrt
        available = self.ctypes.c_uint32()
        if not self.api.PeekNamedPipe(msvcrt.get_osfhandle(stream.fileno()), None, 0, None,
                                      self.ctypes.byref(available), None):
            require(self.ctypes.get_last_error() == 109, "process.capture")
            return b""  # ERROR_BROKEN_PIPE proves every inherited writer closed.
        return os.read(stream.fileno(), min(8192, available.value)) if available.value else None

    def close(self):
        if self.handle:
            handle, self.handle = self.handle, None
            require(self.api.CloseHandle(handle), "process.job-close")


def terminate_owned(process, job):
    if job:
        job.terminate()
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def tree_empty(process, job):
    if job:
        return job.empty()
    try:
        os.killpg(process.pid, 0)
    except ProcessLookupError:
        return True
    return False


def captured(command, *, timeout, limit=OUTPUT_LIMIT, env=None):
    """Bound capture, process-tree lifetime, and cleanup without pipe-reader threads."""
    output = [bytearray(), bytearray()]
    overflow = False
    job = WindowsJob() if os.name == "nt" else None
    process = None
    streams = []
    deadline = time.monotonic() + timeout

    def drain():
        nonlocal overflow
        for stream, destination in list(streams):
            if job:
                chunk = job.read(stream)
            else:
                try:
                    chunk = os.read(stream.fileno(), 8192)
                except BlockingIOError:
                    chunk = None
            if chunk == b"":
                streams.remove((stream, destination))
            elif chunk:
                remaining = limit - sum(map(len, output))
                destination.extend(chunk[:remaining])
                overflow |= len(chunk) > remaining

    try:
        launch = command
        if job:
            launch = [sys.executable, "-c",
                      "import subprocess,sys; "
                      "sys.exit(subprocess.call(sys.argv[1:],stdin=subprocess.DEVNULL)"
                      " if sys.stdin.buffer.read(1)==b'x' else 125)", *command]
        try:
            process = subprocess.Popen(
                launch, cwd=WORKSPACE, env=env, stdin=subprocess.PIPE if job else subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0,
                start_new_session=job is None,
            )
        except OSError:
            raise ConsumerError("process.unavailable") from None
        streams.extend(zip((process.stdout, process.stderr), output))
        if job:
            job.assign(process)
            process.stdin.write(b"x")
            process.stdin.close()
        else:
            for stream, _ in streams:
                os.set_blocking(stream.fileno(), False)
        while process.poll() is None:
            drain()
            require(time.monotonic() < deadline, "process.timeout")
            time.sleep(0.01)
        code = process.returncode
    finally:
        try:
            if process:
                # Kill descendants even if their original parent has already exited.
                terminate_owned(process, job)
                if process.stdin:
                    process.stdin.close()
                try:
                    process.wait(timeout=CLEANUP_TIMEOUT)
                except subprocess.TimeoutExpired:
                    raise ConsumerError("process.cleanup-timeout") from None
                cleanup_deadline = time.monotonic() + CLEANUP_TIMEOUT
                while streams or not tree_empty(process, job):
                    drain()
                    require(time.monotonic() < cleanup_deadline, "process.cleanup-timeout")
                    time.sleep(0.01)
        finally:
            if process:
                process.stdout.close()
                process.stderr.close()
            if job:
                job.close()
    require(not overflow, "process.output-limit")
    require(code == 0, "process.exit")
    return bytes(output[0])


def build(args):
    command = [
        "cargo", "test", "-p", PACKAGE, "--no-default-features",
        "--features", f"mysql,otel-arrow-dfe-otap/crypto-{args.crypto_provider}",
        "--locked", "--lib", "--no-run", "--message-format=json",
    ]
    if args.target_dir:
        command.extend(("--target-dir", args.target_dir))
    raw = captured(command, timeout=args.build_timeout, limit=BUILD_LIMIT)
    executables = set()
    try:
        for line in raw.splitlines():
            item = json.loads(line)
            if (item.get("reason") == "compiler-artifact"
                    and item.get("target", {}).get("name") == PACKAGE.replace("-", "_")
                    and item.get("target", {}).get("kind") == ["lib"]
                    and item.get("profile", {}).get("test") is True
                    and item.get("executable")):
                executables.add(item["executable"])
    except (ValueError, TypeError, AttributeError):
        raise ConsumerError("build.metadata") from None
    require(len(executables) == 1, "build.executable")
    selected = executables.pop()
    require(isinstance(selected, str), "build.executable")
    executable = Path(selected)
    require(executable.is_absolute() and executable.is_file()
            and os.access(executable, os.X_OK), "build.executable")
    print("build: passed", flush=True)
    return str(executable)


def environment(metadata=None):
    # Do not inherit stale metadata or optional evidence destinations from a caller.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("MYSQL_")}
    env.update(MYSQL_ASYNC_BUFFER_POOL_CAP="128", MYSQL_ASYNC_BUFFER_SIZE_CAP="4194304",
               MYSQL_ASYNC_BUFFER_INIT_CAP="0")
    if metadata is not None:
        env["MYSQL_FIXTURE_METADATA"] = str(metadata)
    return env


def listing(executable, selector, *, ignored=True):
    command = [executable, selector, "--list", "--format=terse"]
    if ignored:
        command.append("--ignored")
    raw = captured(command, timeout=60, env=environment())
    try:
        lines = raw.decode("ascii").splitlines()
    except UnicodeError:
        raise ConsumerError("selector.metadata") from None
    require(all(line.endswith(": test") for line in lines), "selector.metadata")
    return [line[:-6] for line in lines]


def verify_selectors(executable):
    for selector, expected in SCOPES:
        require(sorted(listing(executable, selector)) == sorted(expected), "selector.mismatch")
        print(f"selector: verified {selector} ({len(expected)})", flush=True)
    require(sorted(listing(executable, ROOT + "factory_tests::factory_", ignored=False))
            == sorted(FACTORY_CHECKS), "selector.factory")
    require(listing(executable, REGISTRATION, ignored=False) == [REGISTRATION],
            "selector.registration")


def consume(executable, selector, expected, *, metadata=None, timeout=600, ignored=True):
    command = [executable, selector, "--format=pretty"]
    if ignored:
        command.append("--ignored")
    if len(expected) == 1:
        command.append("--exact")
    print(f"consumer: running {selector} ({len(expected)})", flush=True)
    raw = captured(command, timeout=timeout, env=environment(metadata))
    # Exit zero alone is insufficient: libtest also succeeds when it runs zero tests.
    summaries = re.findall(
        rb"(?m)^test result: ok\. (\d+) passed; 0 failed; 0 ignored; "
        rb"0 measured; \d+ filtered out; finished in [^\r\n]+\r?$", raw)
    require(summaries == [str(len(expected)).encode("ascii")], "consumer.summary")
    passed = re.findall(rb"(?m)^test ([a-zA-Z0-9_:]+) \.\.\. ok\r?$", raw)
    require(sorted(passed) == sorted(name.encode("ascii") for name in expected),
            "consumer.selection")
    print(f"consumer: passed {selector} ({len(expected)})", flush=True)


def validate_metadata(path):
    try:
        require(path.is_file() and path.stat().st_size <= 16384, "fixture.metadata")
        metadata = json.loads(path.read_bytes())
        require(isinstance(metadata, dict)
                and all(isinstance(metadata.get(key), str) and metadata[key] for key in (
                    "host", "server_name", "database", "ca_file", "username_file", "password_file"))
                and type(metadata.get("port")) is int and 0 < metadata["port"] <= 65535,
                "fixture.metadata")
        require(all(Path(metadata[key]).is_file() for key in (
            "ca_file", "username_file", "password_file")), "fixture.metadata")
    except (OSError, ValueError, TypeError):
        raise ConsumerError("fixture.metadata") from None


def run(args, *, fixture_factory=None):
    executable = build(args)
    verify_selectors(executable)
    consume(executable, REGISTRATION, (REGISTRATION,), ignored=False,
            timeout=args.consumer_timeout)
    consume(executable, ROOT + "factory_tests::factory_", FACTORY_CHECKS,
            ignored=False, timeout=args.consumer_timeout)
    with (fixture_factory or fixture.running_fixture)() as owned:
        owned.preflight()
        validate_metadata(owned.metadata_path)
        for selector, expected in SCOPES:
            consume(executable, selector, expected, metadata=owned.metadata_path,
                    timeout=args.consumer_timeout)
    print("receiver integration: passed; owned cleanup completed", flush=True)


def positive(value):
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("deadline must be positive")
    return parsed


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-dir", help="private Cargo target directory")
    parser.add_argument("--crypto-provider", choices=("ring", "aws-lc", "openssl", "symcrypt"),
                        default="ring")
    parser.add_argument("--build-timeout", type=positive, default=1800)
    parser.add_argument("--consumer-timeout", type=positive, default=600)
    return parser.parse_args()


def main(args=None, *, fixture_factory=None):
    try:
        run(args or arguments(), fixture_factory=fixture_factory)
    except ConsumerError as error:
        print(f"receiver integration failed: {error}", file=sys.stderr)
        return 1
    except fixture.FixtureError:
        print("receiver integration failed: fixture.lifecycle; details suppressed", file=sys.stderr)
        return 1
    except (OSError, ValueError):
        print("receiver integration failed: io.metadata; details suppressed", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("receiver integration interrupted; owned cleanup awaited", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, fixture.interrupt)
    sys.exit(main())
