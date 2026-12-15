"""Kill a Forge worker with SIGKILL mid-run, start a fresh one, and watch it resume.

    python3 demo/crash_recovery.py                  # from the repository root
    python3 demo/crash_recovery.py --data-dir DIR   # keep the SQLite file afterwards

Worker A (a separate Python process) submits a 13-task workflow: 12 independent
steps and a join that needs all 12. Each step works for 2.5 s, appends
"<task> <pid>" to a side-effect log, and only then does Forge record it as
succeeded. Mid-run the demo sends SIGKILL to worker A, then starts worker B on
the same data directory without resubmitting anything. B leaves the stranded
tasks alone until their leases expire, retries them, and finishes the workflow.
The closing lines check the side-effect log: tasks that finished before the
kill ran exactly once, and tasks that were in flight ran again in B.

One setting differs from Forge's defaults: the task lease is 5 s (the minimum)
instead of 30 s, so the recovery happens within the demo.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))  # run as a script from a checkout

from forge import ForgeRuntime  # noqa: E402
from forge.executors import BaseExecutor  # noqa: E402
from forge.models import ExecutionResult  # noqa: E402

STEPS = [f"step-{number:02d}" for number in range(1, 13)]
NODES = STEPS + ["join"]
STEP_SECONDS = 2.5  # synthetic work per task, well inside the lease
LEASE_SECONDS = 5  # demo setting: Forge's default lease is 30 s and its minimum is 5 s
REFRESH_SECONDS = 0.2
WIDTH, EVENT_LINES = 99, 11  # stay one column inside a 100-column terminal
INTRO_PAUSE_SECONDS = 2.5  # pacing: time to read the title and the lease setting before anything moves
KILL_DELAY_SECONDS = 0.5  # pacing: let the second wave start working so the kill lands mid-task
AFTER_KILL_PAUSE_SECONDS = 1.5  # pacing: time to read the stranded state before worker B starts
TERMINAL = {"completed", "failed", "cancelled"}
STATE_COLORS = {"queued": "2", "running": "33", "retry_wait": "35", "succeeded": "32", "failed": "31"}
WORKER_COLORS = {"A": "36", "B": "94"}


class DemoStep(BaseExecutor):
    task_type = "demo.step"

    def __init__(self, side_effect_log: str):
        self.side_effect_log = side_effect_log

    def execute(self, ctx, task):
        time.sleep(STEP_SECONDS)  # the task's synthetic work
        # The side effect is on disk before Forge records success, like a write to another system.
        with open(self.side_effect_log, "a", encoding="utf-8") as log:
            log.write(f"{task['node_id']} {os.getpid()}\n")
            log.flush()
            os.fsync(log.fileno())
        return ExecutionResult(outputs={"pid": os.getpid()}, artifacts=[], logs=[], provider_used="local")


def run_worker(data_dir: str, side_effect_log: str, mode: str) -> int:
    """A worker process: "submit" runs until it is killed; "resume" runs the stored work to the end."""
    runtime = ForgeRuntime(data_dir)
    runtime.registry.register(DemoStep(side_effect_log))
    runtime.scheduler.lease_ttl_seconds = LEASE_SECONDS
    if mode == "submit":
        nodes = [{"id": step, "type": DemoStep.task_type} for step in STEPS]
        nodes.append({"id": "join", "type": DemoStep.task_type, "depends_on": STEPS})
        runtime.create_workflow({"name": "crash-recovery demo", "nodes": nodes})
    runtime.start()
    try:
        while mode == "submit" or any(w["status"] not in TERMINAL for w in runtime.list_workflows()):
            time.sleep(0.1)
    finally:
        runtime.stop()
    return 0


def epoch(value):
    return datetime.fromisoformat(value).timestamp() if value else None


def names(nodes) -> str:
    nodes = sorted(nodes)
    if len(nodes) > 5:  # keep long lists inside the 100-column frame
        return "steps " + " ".join(node[-2:] for node in nodes if node != "join") + (
            " + join" if "join" in nodes else "")
    return " ".join(nodes)


class Demo:
    def __init__(self, data_dir: Path, live: bool, color: bool):
        self.data_dir = data_dir
        self.db_path = data_dir / "forge.sqlite3"
        self.side_effect_log = data_dir / "side-effects.log"
        self.live, self.color = live, color
        self.started = time.monotonic()
        self.events = []
        self.workers = {}  # label -> (process, log file)
        self.worker_state = {"A": "-", "B": "-"}
        self.tasks = {}
        self.run_labels = {}
        self.claimed_by = {}
        self.event_cursor = 0
        self.kill_cursor = None
        self.drawn = 0
        self.proof = []

    # Output -----------------------------------------------------------------
    def paint(self, text: str, code: str) -> str:
        return f"\x1b[{code}m{text}\x1b[0m" if self.color and code else text

    def event(self, text: str, code: str = "") -> None:
        stamp = f"{time.monotonic() - self.started:5.1f}s"
        text = text[:WIDTH - len(stamp) - 2]
        self.events.append((stamp, text, code))
        if not self.live:
            print(f"{stamp}  {text}", flush=True)

    def cell(self, node: str) -> str:
        task = self.tasks.get(node)
        if not task:
            return " " * 48
        status, attempt = task["status"], task["attempt_count"]
        runs = self.run_labels.get(node, [])
        now = time.time()
        note = ""
        if status == "queued" and node == "join":
            note = "needs all 12 steps"
        elif status == "running" and self.claimed_by.get(node) == "A" and self.worker_state["A"] != "running":
            left = (epoch(task["lease_expires_at"]) or now) - now
            note = f"stranded, lease {left:.1f}s" if left > 0 else "stranded, expired"
        elif status == "running":
            note = f"in {self.claimed_by.get(node, '?')}"
        elif status == "retry_wait":
            left = (epoch(task["next_run_at"]) or now) - now
            busy = self.count("running") >= 4  # the default group runs at most 4 tasks at once
            note = f"retry in {left:.1f}s" if left > 0 else ("due, workers busy" if busy else "due")
        elif status == "succeeded":
            note = "ran in " + ", ".join(runs)
        state = self.paint(f"{status:<11}", STATE_COLORS.get(status, ""))
        if note.startswith("stranded"):
            note_text = self.paint(f"{note:<20}", "1;33")
        else:
            note_text = f"{note:<20}"
        return f"{node:<9}{state}{(str(attempt) if attempt else '-'):<8}{note_text}"

    def frame(self) -> list[str]:
        title = self.paint("Forge crash recovery", "1") + ": real runtime, real SQLite file, real kill -9"
        lines = [title, self.paint(f"Demo setting: task lease shortened to {LEASE_SECONDS} s (default 30 s) "
                                   "so recovery is visible.", "36"), ""]
        header = self.paint(f"{'TASK':<9}{'STATE':<11}{'ATTEMPT':<8}{'NOTE':<20}", "1")
        lines.append(header + "  " + header)
        left, right = NODES[:7], NODES[7:]
        for row in range(7):
            lines.append(self.cell(left[row]) + "  " + (self.cell(right[row]) if row < len(right) else ""))
        counts = {status: 0 for status in ("queued", "running", "retry_wait", "succeeded")}
        for task in self.tasks.values():
            counts[task["status"]] = counts.get(task["status"], 0) + 1
        summary = "  ".join(self.paint(f"{status} {count}", STATE_COLORS[status])
                            for status, count in counts.items())
        plain = "  ".join(f"{status} {count}" for status, count in counts.items())
        workers = [self.worker_label(label) for label in ("A", "B")]
        gap = " " * max(2, (WIDTH - len(plain) - sum(len(text) for text, _ in workers)) // 2)
        lines += ["", summary + gap + gap.join(self.paint(text, code) for text, code in workers), ""]
        event_rows = min(EVENT_LINES, 14 - len(self.proof))  # the whole frame stays within 29 rows
        for stamp, text, code in self.events[-event_rows:]:
            lines.append(f"{stamp}  " + self.paint(text, code))
        lines += [""] * (event_rows - min(event_rows, len(self.events)))
        return lines + [""] + self.proof

    def worker_label(self, label: str) -> tuple:
        entry = self.workers.get(label)
        state = self.worker_state[label]
        text = f"{label} pid {entry[0].pid} {state}" if entry else f"{label} not started"
        return text, ("1;31" if state.startswith("killed") else WORKER_COLORS[label])

    def draw(self) -> None:
        if not self.live:
            return
        lines = self.frame()
        out = [f"\x1b[{self.drawn}A\r" if self.drawn else ""]
        out += [line + "\x1b[K\n" for line in lines]
        sys.stdout.write("".join(out) + "\x1b[J")
        sys.stdout.flush()
        self.drawn = len(lines)

    # State ------------------------------------------------------------------
    def runs(self) -> dict:
        labels = {entry[0].pid: label for label, entry in self.workers.items()}
        out = {}
        if self.side_effect_log.exists():
            for line in self.side_effect_log.read_text(encoding="utf-8").splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[1].isdigit():  # skip a line that is still being written
                    out.setdefault(parts[0], []).append(labels.get(int(parts[1]), parts[1]))
        return out

    def poll(self) -> None:
        try:
            connection = sqlite3.connect(f"{self.db_path.as_uri()}?mode=ro", uri=True, timeout=10)
        except sqlite3.Error:
            return  # the first worker has not created the database yet
        try:
            connection.row_factory = sqlite3.Row
            rows = connection.execute("SELECT node_id, status, attempt_count, lease_expires_at, next_run_at "
                                      "FROM tasks").fetchall()
            new = connection.execute("SELECT event_id, event_type, payload_json FROM workflow_events "
                                     "WHERE event_id > ? ORDER BY event_id", (self.event_cursor,)).fetchall()
        except sqlite3.Error:
            return  # schema not created yet
        finally:
            connection.close()
        self.tasks = {row["node_id"]: dict(row) for row in rows}
        self.run_labels = self.runs()
        expired, started, retried, completed = [], [], [], False
        for row in new:
            self.event_cursor = row["event_id"]
            payload = json.loads(row["payload_json"] or "{}")
            if row["event_type"] == "task.started":
                worker = "A" if self.kill_cursor is None else "B"
                self.claimed_by[payload["node_id"]] = worker
                if worker == "B":
                    (retried if payload.get("attempt_no", 1) > 1 else started).append(payload["node_id"])
            elif row["event_type"] == "task.abandoned":
                expired.append(payload["node_id"])
            elif row["event_type"] == "workflow.completed":
                completed = True
        if expired:
            self.event(f"leases expired: {names(expired)} -> retry_wait (attempt 1 abandoned)", "35")
        if "join" in started:
            self.event("B started join: all 12 steps have succeeded", "94")
        if retried:
            self.event(f"B started attempt 2 of {names(retried)}", "33")
        if completed:
            self.event(f"workflow completed: all {len(NODES)} tasks succeeded", "32")

    def count(self, status: str) -> int:
        return sum(1 for task in self.tasks.values() if task["status"] == status)

    def wait(self, seconds: float, until=None) -> None:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.poll()
            self.draw()
            if until and until():
                return
            time.sleep(REFRESH_SECONDS)
        if until:
            logs = [(self.data_dir / f"worker-{label}.log").read_text(errors="replace")[-2000:]
                    for label in self.workers]
            raise RuntimeError("the demo timed out. Worker output:\n" + "\n".join(logs))

    def start_worker(self, label: str, mode: str):
        log = open(self.data_dir / f"worker-{label}.log", "wb")
        process = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "--worker",
             str(self.data_dir), str(self.side_effect_log), mode],
            cwd=REPO_ROOT, stdout=log, stderr=subprocess.STDOUT,
        )
        self.workers[label] = (process, log)
        self.worker_state[label] = "running"
        return process

    # Story ------------------------------------------------------------------
    def run(self) -> int:
        self.draw()
        time.sleep(INTRO_PAUSE_SECONDS)  # pacing only
        a = self.start_worker("A", "submit")
        self.wait(30, until=lambda: len(self.tasks) == len(NODES))
        self.event(f"worker A (pid {a.pid}) submitted 12 independent {STEP_SECONDS:g} s steps + a join "
                   "that needs all 12", "36")
        self.wait(60, until=lambda: self.count("succeeded") >= 4 and self.count("running") == 4)
        self.wait(KILL_DELAY_SECONDS)
        os.kill(a.pid, signal.SIGKILL)
        self.event(f"kill -9: SIGKILL sent to worker A (pid {a.pid}) with {self.count('running')} tasks mid-run",
                   "1;31")
        a.wait(timeout=30)
        self.worker_state["A"] = "killed"
        self.poll()  # A is dead, so every event it wrote is in this read
        at_kill = {node: task["status"] for node, task in self.tasks.items()}
        self.kill_cursor = self.event_cursor  # later task.started events come from B
        self.event(f"worker A is gone. SQLite says: {self.count('succeeded')} succeeded, "
                   f"{self.count('running')} running (stranded), {self.count('queued')} queued", "31")
        self.wait(AFTER_KILL_PAUSE_SECONDS)
        b = self.start_worker("B", "resume")
        self.event(f"worker B started (pid {b.pid}) on the same SQLite file; nothing resubmitted", "94")
        self.event("B leaves the stranded tasks alone until their leases expire", "94")
        self.wait(120, until=lambda: b.poll() is not None)
        self.worker_state["B"] = f"exited {b.returncode}"
        self.poll()
        self.event(f"worker B stopped cleanly (exit code {b.returncode})" if b.returncode == 0
                   else f"worker B failed (exit code {b.returncode})", "94" if b.returncode == 0 else "1;31")
        ok = self.check(at_kill, b.returncode)
        self.draw()
        if not self.live:  # one task per line fits narrow terminals and logs
            table = [self.paint(f"{'TASK':<9}{'STATE':<11}{'ATTEMPT':<8}NOTE", "1")]
            table += [self.cell(node).rstrip() for node in NODES]
            print("\n".join(table + [""] + self.proof))
        return 0 if ok else 1

    def attempts(self) -> dict:
        connection = sqlite3.connect(f"{self.db_path.as_uri()}?mode=ro", uri=True, timeout=10)
        try:
            rows = connection.execute("SELECT t.node_id, a.attempt_no, a.status, a.error_code FROM task_attempts a "
                                      "JOIN tasks t ON t.task_id = a.task_id ORDER BY a.attempt_no").fetchall()
        finally:
            connection.close()
        out = {}
        for node, number, status, error_code in rows:
            out.setdefault(node, []).append((number, status, error_code))
        return out

    def check(self, at_kill: dict, exit_code: int) -> bool:
        runs, attempts = self.runs(), self.attempts()
        finished = [node for node, status in at_kill.items() if status == "succeeded"]
        in_flight = [node for node, status in at_kill.items() if status == "running"]
        queued = [node for node, status in at_kill.items() if status == "queued"]
        twice = [node for node in in_flight if runs.get(node) == ["A", "B"]]
        once = [(1, "succeeded", None)]
        recovered = [(1, "abandoned", "lease_expired"), (2, "succeeded", None)]
        problems = [node for node in finished if runs.get(node) != ["A"] or attempts.get(node) != once]
        problems += [node for node in in_flight if runs.get(node) not in (["B"], ["A", "B"])
                     or attempts.get(node) != recovered]
        problems += [node for node in queued if runs.get(node) != ["B"] or attempts.get(node) != once]
        completed = all(task["status"] == "succeeded" for task in self.tasks.values())
        label = self.paint("PROOF", "1;32")
        example = sorted(in_flight)[0] if in_flight else ""
        self.proof = [
            f"{label}  done before the kill: {names(finished)} -> each ran exactly once, in A",
            f"       in flight at the kill: {names(in_flight)} -> re-run in B after lease expiry",
            f"       Forge's attempt rows for {example}: 1 abandoned (lease_expired), 2 succeeded",
        ]
        if twice:
            self.proof.append(f"       at-least-once: {names(twice)} also wrote its line in A just before "
                              "the kill, so it ran twice")
        if problems or not completed or exit_code != 0:
            self.proof = [self.paint(f"CHECK FAILED: unexpected runs for {names(problems)}; "
                                     f"workflow completed: {completed}", "1;31")]
            return False
        return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, help="empty directory to keep the SQLite file and logs in")
    parser.add_argument("--plain", action="store_true", help="print events as lines instead of a live table")
    parser.add_argument("--worker", nargs=3, metavar=("DATA_DIR", "LOG", "MODE"), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        return run_worker(*args.worker)
    if not hasattr(signal, "SIGKILL"):
        parser.error("this demo needs SIGKILL (Linux or macOS)")
    if args.data_dir and args.data_dir.exists() and any(args.data_dir.iterdir()):
        parser.error("--data-dir must be empty or not exist yet")
    data_dir = args.data_dir or Path(tempfile.mkdtemp(prefix="forge-crash-demo-"))
    data_dir.mkdir(parents=True, exist_ok=True)
    columns, rows = shutil.get_terminal_size()
    live = sys.stdout.isatty() and not args.plain and columns >= 100 and rows >= 30
    if sys.stdout.isatty() and not args.plain and not live:
        print(f"The live table needs a 100x30 terminal (this one is {columns}x{rows}); printing events instead.")
    demo = Demo(data_dir.resolve(), live=live, color=sys.stdout.isatty() and not os.environ.get("NO_COLOR"))
    if live:
        sys.stdout.write("\x1b[?25l")  # hide the cursor while the table redraws
    try:
        return demo.run()
    finally:
        for process, log in demo.workers.values():
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        if live:
            sys.stdout.write("\x1b[?25h")
            sys.stdout.flush()
        if not args.data_dir:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
