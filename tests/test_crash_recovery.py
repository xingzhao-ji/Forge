"""Crash a real Forge process with SIGKILL, then resume its workflow from SQLite.

The runtime tests stop Forge cleanly. Here a separate Python process runs a
workflow and is killed with SIGKILL mid-run, so nothing in it gets to clean up:
only what Forge already committed to SQLite survives. A new process reopens the
same data directory, submits nothing, and has to finish the workflow.
"""
from collections import Counter
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from forge import ForgeRuntime
from forge.executors import BaseExecutor
from forge.models import ExecutionResult

REPO_ROOT = Path(__file__).resolve().parents[1]
STEPS = [f"step-{number:02d}" for number in range(1, 13)]
NODES = STEPS + ["join"]
TIMEOUT_SECONDS = 60


class RecordStep(BaseExecutor):
    """Synthetic task: about 0.3 s of work, then one durable log line per execution."""

    task_type = "test.record"

    def __init__(self, side_effect_log):
        self.side_effect_log = side_effect_log

    def execute(self, ctx, task):
        time.sleep(0.3)
        # The line is on disk before Forge commits success, like a real external side effect.
        with open(self.side_effect_log, "a", encoding="utf-8") as log:
            log.write(f"{task['node_id']} {os.getpid()}\n")
            log.flush()
            os.fsync(log.fileno())
        return ExecutionResult(outputs={"pid": os.getpid()}, artifacts=[], logs=[])


def _forbid_network(*args, **kwargs):
    raise AssertionError("Network forbidden in tests")


def run_worker(data_dir, side_effect_log, mode):
    """Body of a child process: "submit" runs until killed, "resume" runs to a terminal state."""
    socket.socket.connect = _forbid_network
    runtime = ForgeRuntime(data_dir)
    runtime.registry.register(RecordStep(side_effect_log))
    # Test-only tuning of this process's scheduler: the 5 s hard-minimum lease and a faster poll.
    runtime.scheduler.lease_ttl_seconds = 5
    runtime.scheduler.poll_interval_seconds = 0.1
    if mode == "submit":
        nodes = [{"id": step, "type": "test.record", "max_attempts": 3} for step in STEPS]
        nodes.append({"id": "join", "type": "test.record", "max_attempts": 3, "depends_on": STEPS})
        runtime.create_workflow({"name": "crash-recovery fixture", "nodes": nodes})
        runtime.start()
        while True:  # the test ends this process with SIGKILL
            time.sleep(1)
    runtime.start()
    try:
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            workflows = runtime.list_workflows()
            if workflows and all(w["status"] in ("completed", "failed", "cancelled") for w in workflows):
                return 0
            time.sleep(0.05)
        return 1
    finally:
        runtime.stop()


@unittest.skipUnless(hasattr(signal, "SIGKILL"), "SIGKILL is not available on this platform")
class CrashRecoveryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="forge-crash-test-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.data_dir = self.root / "data"
        self.db_path = self.data_dir / "forge.sqlite3"
        self.side_effect_log = self.root / "side-effects.log"
        self.workers = []
        self.addCleanup(self.stop_workers)

    def stop_workers(self):
        for worker, output in self.workers:
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=TIMEOUT_SECONDS)
            output.close()

    def start_worker(self, mode):
        output = open(self.root / f"worker-{len(self.workers) + 1}.log", "w+b")
        path = os.pathsep.join(filter(None, [str(REPO_ROOT), os.environ.get("PYTHONPATH")]))
        worker = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "--crash-worker",
             str(self.data_dir), str(self.side_effect_log), mode],
            cwd=REPO_ROOT, env=dict(os.environ, PYTHONPATH=path),
            stdout=output, stderr=subprocess.STDOUT,
        )
        self.workers.append((worker, output))
        return worker

    def output_of(self, worker):
        for candidate, output in self.workers:
            if candidate is worker:
                output.flush()
                output.seek(0)
                return output.read().decode("utf-8", "replace")[-4000:]
        return ""

    def query(self, sql):
        # Read-only connection: the test observes the database; only Forge processes write to it.
        connection = sqlite3.connect(f"{self.db_path.as_uri()}?mode=ro", uri=True, timeout=10)
        try:
            return connection.execute(sql).fetchall()
        finally:
            connection.close()

    def task_states(self):
        return dict(self.query("SELECT node_id, status FROM tasks"))

    def test_sigkill_mid_run_then_new_process_resumes_without_rerunning_finished_tasks(self):
        first = self.start_worker("submit")
        deadline = time.monotonic() + TIMEOUT_SECONDS
        counts = Counter()
        while not (counts["succeeded"] >= 4 and counts["running"] >= 1):
            if first.poll() is not None:
                self.fail("worker exited before the kill:\n" + self.output_of(first))
            if time.monotonic() > deadline:
                self.fail(f"never saw 4 finished tasks and 1 running task; last counts {dict(counts)}")
            time.sleep(0.02)
            try:
                counts = Counter(self.task_states().values())
            except sqlite3.Error:  # database or schema not created yet
                counts = Counter()
            if counts["succeeded"] == len(NODES):
                self.fail("workflow finished before the kill")
        os.kill(first.pid, signal.SIGKILL)
        self.assertEqual(first.wait(timeout=TIMEOUT_SECONDS), -signal.SIGKILL)

        # The killed process has exited, so this is exactly the state it left behind.
        at_kill = self.task_states()
        finished = {node for node, status in at_kill.items() if status == "succeeded"}
        in_flight = {node for node, status in at_kill.items() if status == "running"}
        not_started = {node for node, status in at_kill.items() if status == "queued"}
        self.assertGreaterEqual(len(finished), 4, at_kill)
        self.assertGreaterEqual(len(in_flight), 1, at_kill)
        self.assertEqual(finished | in_flight | not_started, set(NODES), at_kill)

        second = self.start_worker("resume")  # same data directory, nothing resubmitted
        try:
            code = second.wait(timeout=TIMEOUT_SECONDS + 10)
        except subprocess.TimeoutExpired:
            self.fail("resumed worker did not finish:\n" + self.output_of(second))
        self.assertEqual(code, 0, "resumed worker did not finish the workflow:\n" + self.output_of(second))

        self.assertEqual(self.query("SELECT status FROM workflows"), [("completed",)])
        self.assertEqual(set(self.task_states().values()), {"succeeded"})
        attempt_counts = dict(self.query("SELECT node_id, attempt_count FROM tasks"))
        attempts = {node: [] for node in NODES}
        for node, number, status, error_code in self.query(
                "SELECT t.node_id, a.attempt_no, a.status, a.error_code FROM task_attempts a "
                "JOIN tasks t ON t.task_id = a.task_id ORDER BY a.attempt_no"):
            attempts[node].append((number, status, error_code))
        lines = self.side_effect_log.read_text(encoding="utf-8").splitlines()
        runs = {node: [] for node in NODES}
        for line in lines:
            node, pid = line.split()
            runs[node].append(int(pid))
        context = f"at kill: {at_kill}\nruns: {runs}\nattempts: {attempts}"

        for node in finished:  # finished before the crash: never executed again
            self.assertEqual(runs[node], [first.pid], context)
            self.assertEqual(attempt_counts[node], 1, context)
            self.assertEqual(attempts[node], [(1, "succeeded", None)], context)
        for node in in_flight:  # stranded as running: lease expired, then re-run by the new process
            self.assertEqual(attempts[node], [(1, "abandoned", "lease_expired"), (2, "succeeded", None)], context)
            # At-least-once: the killed attempt may have written its line before success was committed.
            self.assertIn(runs[node], ([second.pid], [first.pid, second.pid]), context)
        for node in not_started:
            self.assertEqual(runs[node], [second.pid], context)
            self.assertEqual(attempts[node], [(1, "succeeded", None)], context)
        self.assertTrue(all(1 <= len(pids) <= 2 for pids in runs.values()), context)
        abandoned = {json.loads(payload)["node_id"] for (payload,) in self.query(
            "SELECT payload_json FROM workflow_events WHERE event_type = 'task.abandoned'")}
        self.assertEqual(abandoned, in_flight, context)
        self.assertEqual(lines[-1], f"join {second.pid}", context)  # the join ran after every step


if __name__ == "__main__":
    if sys.argv[1:2] == ["--crash-worker"]:
        sys.exit(run_worker(*sys.argv[2:5]))
    unittest.main()
