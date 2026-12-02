# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

import argparse
import contextlib
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import consume


def options(**kwargs):
    return argparse.Namespace(**dict(
        target_dir=None, crypto_provider="ring",
        build_timeout=1800, consumer_timeout=600, **kwargs))


def artifact(executable):
    return json.dumps({
        "reason": "compiler-artifact", "target": {
            "name": consume.PACKAGE.replace("-", "_"), "kind": ["lib"]},
        "profile": {"test": True}, "executable": executable,
    }).encode()


def successful(expected):
    return ("\n".join(f"test {name} ... ok" for name in expected)
            + f"\ntest result: ok. {len(expected)} passed; 0 failed; 0 ignored; "
            "0 measured; 500 filtered out; finished in 1.00s\n").encode()


class ConsumerTests(unittest.TestCase):
    # Scenario: Cargo reports a freshly built test executable from the committed dependency graph.
    # Guarantees: Only the opt-in MySQL/provider library target is built, with the lockfile enforced.
    def test_build_command_and_artifact(self):
        args = options()
        args.target_dir = "private-target"
        with tempfile.TemporaryDirectory() as directory:
            executable = Path(directory) / ("test.exe" if os.name == "nt" else "test")
            executable.touch()
            executable.chmod(0o700)
            with patch.object(consume, "captured", return_value=artifact(str(executable))) as run:
                self.assertEqual(consume.build(args), str(executable))
        command = run.call_args.args[0]
        self.assertEqual(command[:4], ["cargo", "test", "-p", consume.PACKAGE])
        self.assertIn("--no-default-features", command)
        self.assertIn("mysql,otel-arrow-dfe-otap/crypto-ring", command)
        self.assertIn("--lib", command)
        self.assertIn("--no-run", command)
        self.assertIn("--message-format=json", command)
        self.assertEqual(command[-2:], ["--target-dir", "private-target"])
        self.assertIn("--locked", command)

    # Scenario: The discovery manifest invokes the runner without driver-source overrides.
    # Guarantees: The default command needs no temporary source preparation or lockfile rewrite.
    def test_manifest_uses_pinned_dependency(self):
        manifest = json.loads(Path(__file__).with_name("integration-test.json").read_bytes())
        with patch.object(sys, "argv", ["consume.py", *manifest["command"][2:]]):
            args = consume.arguments()
        self.assertEqual(args.crypto_provider, "ring")
        self.assertEqual(len(manifest["command"]), 2)

    # Scenario: Build metadata is malformed, ambiguous, absent, non-test, or points at no file.
    # Guarantees: No stale guessed executable can become the fixture's consumer.
    def test_invalid_build_executables(self):
        for raw in (
            b"private", b"null", b"{}", b"", artifact("relative"), artifact(123),
            artifact(str(Path.cwd() / "does-not-exist")),
            artifact("one") + b"\n" + artifact("two"),
            artifact("one").replace(b'"test": true', b'"test": false'),
        ):
            with self.subTest(raw=raw), patch.object(consume, "captured", return_value=raw):
                with self.assertRaises(consume.ConsumerError):
                    consume.build(options())

    # Scenario: The ignored-test listing exactly matches all documented native scopes.
    # Guarantees: All 26 live cases and two ordinary factory cases are deliberately discovered.
    def test_selector_contract(self):
        def listed(_exe, selector, **kwargs):
            if selector == consume.REGISTRATION:
                self.assertFalse(kwargs["ignored"])
                return [consume.REGISTRATION]
            for scope, expected in consume.SCOPES:
                if selector == scope:
                    return list(reversed(expected))
            self.assertFalse(kwargs["ignored"])
            return list(consume.FACTORY_CHECKS)

        with patch.object(consume, "listing", side_effect=listed):
            consume.verify_selectors("exe")
        self.assertEqual(sum(len(expected) for _, expected in consume.SCOPES), 26)
        self.assertEqual(len(consume.ADAPTER + consume.CONTROLLER), 16)
        self.assertEqual(len(consume.FACTORY_CHECKS), 2)

    # Scenario: Ordinary factory tests are absent or drift while ignored live selectors remain valid.
    # Guarantees: Discovery rejects a missing factory precheck before provisioning the server.
    def test_factory_selector_drift(self):
        def listed(_exe, selector, **kwargs):
            for scope, expected in consume.SCOPES:
                if selector == scope:
                    return list(expected)
            self.assertFalse(kwargs["ignored"])
            return list(consume.FACTORY_CHECKS[:-1])

        with patch.object(consume, "listing", side_effect=listed):
            with self.assertRaisesRegex(consume.ConsumerError, "selector.factory"):
                consume.verify_selectors("exe")

    # Scenario: Registration discovery is empty, duplicated, or still names the former parent-module test.
    # Guarantees: Only the exact folder-local registration test permits fixture provisioning.
    def test_registration_selector_drift(self):
        for registrations in ([], [consume.REGISTRATION] * 2,
                              ["receivers::mysql_factory_is_feature_gated"]):
            def listed(_exe, selector, **kwargs):
                if selector == consume.REGISTRATION:
                    self.assertFalse(kwargs["ignored"])
                    return registrations
                for scope, expected in consume.SCOPES:
                    if selector == scope:
                        return list(expected)
                return list(consume.FACTORY_CHECKS)

            with self.subTest(registrations=registrations), \
                    patch.object(consume, "listing", side_effect=listed):
                with self.assertRaisesRegex(consume.ConsumerError, "selector.registration"):
                    consume.verify_selectors("exe")

    # Scenario: Feature drift removes, duplicates, or adds ignored cases under a selected module.
    # Guarantees: Discovery fails before fixture creation rather than passing with zero/partial tests.
    def test_selector_drift(self):
        for listed in ([], list(consume.SESSION[:-1]), list(consume.SESSION) * 2,
                       [*consume.SESSION, "unexpected"]):
            with self.subTest(listed=listed), patch.object(consume, "listing", return_value=listed):
                with self.assertRaisesRegex(consume.ConsumerError, "selector.mismatch"):
                    consume.verify_selectors("exe")

    # Scenario: libtest emits a normal ignored listing or unexpected diagnostics.
    # Guarantees: Listing is bounded, ignored-only, and rejects unstructured or non-ASCII output.
    def test_listing(self):
        raw = b"".join(name.encode() + b": test\n" for name in consume.SESSION)
        with patch.object(consume, "captured", return_value=raw) as run:
            self.assertEqual(consume.listing("exe", "scope"), list(consume.SESSION))
        self.assertEqual(run.call_args.args[0], [
            "exe", "scope", "--list", "--format=terse", "--ignored"])
        for raw in (b"private", b"\xff", b"scope: benchmark\n"):
            with patch.object(consume, "captured", return_value=raw):
                with self.assertRaises(consume.ConsumerError):
                    consume.listing("exe", "scope")

    # Scenario: A combined adapter/controller consumer reports all expected cases as passed.
    # Guarantees: One normal parallel harness process runs all 16 with scoped fixture metadata.
    def test_parallel_consumer(self):
        selector, expected = consume.SCOPES[2]
        with patch.object(consume, "captured", return_value=successful(expected)) as run:
            consume.consume("exe", selector, expected, metadata="private.json")
        command = run.call_args.args[0]
        self.assertEqual(command, ["exe", selector, "--format=pretty", "--ignored"])
        self.assertEqual(run.call_args.kwargs["env"]["MYSQL_FIXTURE_METADATA"], "private.json")
        self.assertNotIn("--test-threads=1", command)
        self.assertNotIn("--exact", command)

    # Scenario: A consumer exits successfully but runs zero, ignores cases, or runs wrong tests.
    # Guarantees: Exit zero alone never qualifies production-path coverage.
    def test_consumer_summary_and_names(self):
        expected = consume.FACTORY
        for raw in (
            b"", successful(()), successful(expected).replace(b"0 ignored", b"1 ignored"),
            successful(("private",)), successful(expected) * 2,
        ):
            with self.subTest(raw=raw), patch.object(consume, "captured", return_value=raw):
                with self.assertRaises(consume.ConsumerError):
                    consume.consume("exe", expected[0], expected)
        with patch.object(consume, "captured", return_value=successful(expected)) as run:
            consume.consume("exe", expected[0], expected)
        self.assertIn("--exact", run.call_args.args[0])

    # Scenario: A caller has stale fixture/evidence/profile environment variables.
    # Guarantees: Consumers get only the owned metadata, safe fixed profile, and no evidence paths.
    def test_environment(self):
        with patch.dict(os.environ, {
            "MYSQL_FIXTURE_METADATA": "stale", "MYSQL_SESSION_EVIDENCE": "private",
            "MYSQL_TRANSACTION_EVIDENCE": "private", "MYSQL_ASYNC_BUFFER_POOL_CAP": "999",
        }):
            env = consume.environment("owned")
            self.assertEqual(env["MYSQL_FIXTURE_METADATA"], "owned")
            self.assertEqual(env["MYSQL_ASYNC_BUFFER_POOL_CAP"], "128")
            self.assertNotIn("MYSQL_SESSION_EVIDENCE", env)
            self.assertNotIn("MYSQL_TRANSACTION_EVIDENCE", env)
            self.assertNotIn("MYSQL_FIXTURE_METADATA", consume.environment())

    # Scenario: Fixture metadata or referenced private files are missing or malformed.
    # Guarantees: Invalid metadata fails explicitly without exposing its content.
    def test_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "connection.json"
            for raw in (None, b"private", b"{}", b"null", b"x" * 16385):
                if raw is not None:
                    path.write_bytes(raw)
                with self.assertRaisesRegex(consume.ConsumerError, "fixture.metadata"):
                    consume.validate_metadata(path)
            secret = Path(directory) / "private"
            secret.touch()
            metadata = dict(host="localhost", port=1, server_name="localhost", database="db",
                            ca_file=str(secret), username_file=str(secret), password_file=str(secret))
            path.write_text(json.dumps(metadata))
            consume.validate_metadata(path)
            for port in (True, 0, 65536, "private"):
                path.write_text(json.dumps(dict(metadata, port=port)))
                with self.assertRaises(consume.ConsumerError):
                    consume.validate_metadata(path)

    def orchestration(self, *, build_error=None, consumer_error=None, cleanup_error=None):
        events = []
        owned = Mock(metadata_path=Path("owned.json"))
        owned.preflight.side_effect = lambda: events.append("preflight")

        @contextlib.contextmanager
        def fixture():
            events.append("start")
            try:
                yield owned
            finally:
                events.append("cleanup")
                if cleanup_error:
                    raise cleanup_error

        def build(_args):
            events.append("build")
            if build_error:
                raise build_error
            return "exe"

        def consumer(_exe, selector, _expected, **kwargs):
            events.append(selector)
            if "start" in events:
                self.assertNotIn("cleanup", events)
                self.assertEqual(kwargs["metadata"], owned.metadata_path)
                if consumer_error:
                    raise consumer_error
            else:
                self.assertFalse(kwargs["ignored"])

        with patch.object(consume, "build", side_effect=build), \
                patch.object(consume, "verify_selectors",
                             side_effect=lambda _: events.append("verify")), \
                patch.object(consume, "validate_metadata",
                             side_effect=lambda _: events.append("metadata")), \
                patch.object(consume, "consume", side_effect=consumer):
            status = consume.main(options(), fixture_factory=fixture)
        return status, events

    # Scenario: The entire integration runner completes against a scoped fake fixture.
    # Guarantees: Build/discovery/driver checks precede start and every live consumer precedes cleanup.
    def test_build_before_fixture_and_cleanup(self):
        status, events = self.orchestration()
        self.assertEqual(status, 0)
        self.assertEqual(events[:3], ["build", "verify", consume.REGISTRATION])
        self.assertLess(events.index(consume.ROOT + "factory_tests::factory_"),
                        events.index("start"))
        self.assertEqual(events[events.index("start") + 1:events.index("cleanup")],
                         ["preflight", "metadata", *(scope for scope, _ in consume.SCOPES)])
        self.assertEqual(events[-1], "cleanup")

    # Scenario: Build, a live consumer, timeout, interruption, or cleanup fails.
    # Guarantees: Failures are nonzero, cleanup is awaited after entry, and build failure never starts.
    def test_failure_timeout_and_cleanup(self):
        for error in (consume.ConsumerError("process.exit"),
                      consume.ConsumerError("process.timeout"), KeyboardInterrupt()):
            with self.subTest(error=type(error)):
                status, events = self.orchestration(consumer_error=error)
                self.assertNotEqual(status, 0)
                self.assertEqual(events[-1], "cleanup")
        status, events = self.orchestration(build_error=consume.ConsumerError("process.exit"))
        self.assertEqual(status, 1)
        self.assertEqual(events, ["build"])
        status, events = self.orchestration(
            cleanup_error=consume.fixture.FixtureError("private"))
        self.assertEqual(status, 1)
        self.assertEqual(events[-1], "cleanup")

    # Scenario: A registration or factory consumer fails before server startup.
    # Guarantees: Preflight test failures never provision a server or become successful skips.
    def test_factory_failure_never_starts_fixture(self):
        factory = Mock()
        with patch.object(consume, "build", return_value="exe"), \
                patch.object(consume, "verify_selectors"), \
                patch.object(consume, "consume",
                             side_effect=[None, consume.ConsumerError("process.exit")]):
            self.assertEqual(consume.main(options(), fixture_factory=factory), 1)
        factory.assert_not_called()

    # Scenario: Child processes fail or exceed the capture budget with secret-bearing output.
    # Guarantees: Both streams are bounded in memory and no raw diagnostics reach console/errors.
    def test_bounded_private_capture(self):
        output = io.StringIO()
        for script, limit, category in (
            ("import sys; print('private'); sys.exit(2)", 1024, "process.exit"),
            ("import sys; sys.stdout.write('private'*10000); "
             "sys.stderr.write('private'*10000)", 100, "process.output-limit"),
        ):
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                with self.assertRaisesRegex(consume.ConsumerError, category) as caught:
                    consume.captured([sys.executable, "-c", script], timeout=30, limit=limit)
            self.assertNotIn("private", str(caught.exception))
        self.assertEqual(output.getvalue(), "")

    # Scenario: A real root exits, times out, or is interrupted with a pipe-inheriting child alive.
    # Guarantees: The entire owned tree is terminated, pipes close, and the child's listener is gone.
    def test_inherited_pipe_descendant_cleanup(self):
        monotonic = time.monotonic
        for mode in ("exit", "timeout", "interrupt"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                ready = Path(directory) / "ready.json"
                pending = Path(directory) / "ready.tmp"
                child = (
                    "import json,socket,time; from pathlib import Path; "
                    "s=socket.socket(); s.bind(('127.0.0.1',0)); s.listen(); "
                    f"Path({str(pending)!r}).write_text(json.dumps(s.getsockname()[1])); "
                    f"Path({str(pending)!r}).replace({str(ready)!r}); "
                    "print('private-child',flush=True); time.sleep(120)"
                )
                root = (
                    "import subprocess,sys,time; from pathlib import Path; "
                    f"subprocess.Popen([sys.executable,'-c',{child!r}],close_fds=False); "
                    f"ready=Path({str(ready)!r}); deadline=time.monotonic()+60\n"
                    "while not ready.is_file():\n"
                    " if time.monotonic()>deadline: sys.exit(2)\n"
                    " time.sleep(0.01)\n"
                    + ("sys.exit(0)\n" if mode == "exit" else "time.sleep(120)\n")
                )
                interrupted = False

                def clock():
                    nonlocal interrupted
                    if ready.is_file():
                        if mode == "interrupt" and not interrupted:
                            interrupted = True
                            raise KeyboardInterrupt
                        if mode == "timeout":
                            return monotonic() + 1000
                    return monotonic()

                output = io.StringIO()
                with patch.object(consume.time, "monotonic", side_effect=clock), \
                        contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                    if mode == "exit":
                        consume.captured([sys.executable, "-c", root], timeout=90)
                    else:
                        error = KeyboardInterrupt if mode == "interrupt" else consume.ConsumerError
                        with self.assertRaises(error):
                            consume.captured([sys.executable, "-c", root], timeout=90)
                self.assertEqual(output.getvalue(), "")
                self.assertTrue(ready.is_file(), "descendant reached the owned boundary")
                port = json.loads(ready.read_text())
                with self.assertRaises(ConnectionRefusedError):
                    socket.create_connection(("127.0.0.1", port), timeout=5)

    # Scenario: OS ownership accounting cannot confirm that an already exited tree is empty.
    # Guarantees: The cleanup deadline fails explicitly instead of claiming success or waiting forever.
    def test_unconfirmed_tree_cleanup(self):
        with patch.object(consume, "tree_empty", return_value=False), \
                patch.object(consume, "CLEANUP_TIMEOUT", 0.5):
            with self.assertRaisesRegex(consume.ConsumerError, "^process.cleanup-timeout$"):
                consume.captured([sys.executable, "-c", "print('private')"], timeout=30)

    # Scenario: A required executable is missing on this host.
    # Guarantees: The failure is explicit and original path/OS diagnostics are suppressed.
    def test_missing_process(self):
        with patch.object(consume.subprocess, "Popen", side_effect=FileNotFoundError("private")):
            with self.assertRaisesRegex(consume.ConsumerError, "^process.unavailable$"):
                consume.captured(["private"], timeout=1)


if __name__ == "__main__":
    unittest.main()
