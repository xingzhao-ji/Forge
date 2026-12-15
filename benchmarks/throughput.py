"""Measure Forge task throughput on this machine. Standard library only.

    python3 benchmarks/throughput.py            # both modes, 5 runs each
    python3 benchmarks/throughput.py --json results.json

end-to-end   ForgeRuntime with its default settings (4 workers, 0.5 s poll,
             30 s lease, 8 claims per tick, 4 running tasks per group) runs
             independent no-op tasks, timed from the first submission until
             every task has succeeded.
store-cycle  The same store calls the scheduler and dispatcher make for each
             task (recover leases, claim, load, complete, record provider
             success, refresh workflow state), driven directly on the runtime's
             ForgeStore by a 4-thread pool. A new claim is made as soon as a task
             finishes; there is no poll sleep.

Every run uses a fresh SQLite file (WAL, SQLite's default synchronous setting)
and checks that each task succeeded on its first attempt.
"""
from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # run from a checkout without installing

from forge import ForgeRuntime  # noqa: E402
from forge.executors import BaseExecutor  # noqa: E402
from forge.models import ExecutionResult  # noqa: E402

TIMEOUT_SECONDS = 600


class NoOp(BaseExecutor):
    task_type = "bench.noop"

    def execute(self, ctx, task):
        return ExecutionResult(outputs={}, artifacts=[], logs=[], provider_used="local")


def submit_all(runtime: ForgeRuntime, tasks: int, per_workflow: int) -> None:
    for first in range(0, tasks, per_workflow):
        count = min(per_workflow, tasks - first)
        runtime.create_workflow({
            "name": f"throughput {first // per_workflow + 1}",
            "nodes": [{"id": f"noop-{index:03d}", "type": NoOp.task_type} for index in range(count)],
        })


def read_only(db_path: str) -> sqlite3.Connection:
    return sqlite3.connect(f"{Path(db_path).as_uri()}?mode=ro", uri=True, timeout=30)


def verify(db_path: str, tasks: int) -> None:
    connection = read_only(db_path)
    try:
        once = connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE status = 'succeeded' AND attempt_count = 1").fetchone()[0]
        open_workflows = connection.execute(
            "SELECT COUNT(*) FROM workflows WHERE status != 'completed'").fetchone()[0]
    finally:
        connection.close()
    if once != tasks or open_workflows:
        raise RuntimeError(f"expected {tasks} tasks succeeded on attempt 1, got {once}; "
                           f"{open_workflows} workflows not completed")


def run_end_to_end(base_dir: str | None, tasks: int, per_workflow: int) -> float:
    with tempfile.TemporaryDirectory(prefix="forge-bench-", dir=base_dir) as directory:
        runtime = ForgeRuntime(directory)
        runtime.registry.register(NoOp())
        runtime.start()
        reader = read_only(runtime.db_path)
        try:
            start = time.perf_counter()
            submit_all(runtime, tasks, per_workflow)
            while reader.execute("SELECT COUNT(*) FROM tasks WHERE status = 'succeeded'").fetchone()[0] < tasks:
                if time.perf_counter() - start > TIMEOUT_SECONDS:
                    raise RuntimeError("end-to-end run timed out")
                time.sleep(0.005)  # completion check every 5 ms; Forge's own timing is untouched
            elapsed = time.perf_counter() - start
        finally:
            reader.close()
            runtime.stop()
        verify(runtime.db_path, tasks)
    return elapsed


def run_store_cycle(base_dir: str | None, tasks: int, per_workflow: int) -> float:
    with tempfile.TemporaryDirectory(prefix="forge-bench-", dir=base_dir) as directory:
        # Never started: it supplies the same store, seeded registry and claim settings.
        runtime = ForgeRuntime(directory)
        runtime.registry.register(NoOp())
        store, scheduler = runtime.store, runtime.scheduler

        def run_task(task):  # the dispatcher's store calls for a successful local task
            loaded = store.load_task_for_execution(task["task_id"])
            store.complete_task(loaded["task_id"], outputs={}, artifacts=[], logs=[], provider_used="local")
            store.record_provider_success(provider="local", modality="default")
            store.refresh_workflow_state(loaded["workflow_id"])

        pool = ThreadPoolExecutor(max_workers=4)
        try:
            start = time.perf_counter()
            submit_all(runtime, tasks, per_workflow)
            pending, finished = set(), 0
            while finished < tasks:
                if time.perf_counter() - start > TIMEOUT_SECONDS:
                    raise RuntimeError("store-cycle run timed out")
                store.recover_expired_leases()
                for task in store.claim_runnable_tasks(
                    scheduler.worker_id,
                    limits=scheduler.limits,
                    lease_ttl_seconds=scheduler.lease_ttl_seconds,
                    max_tasks=scheduler.max_claims_per_tick,
                    attempt_planner=scheduler.attempt_planner,
                ):
                    pending.add(pool.submit(run_task, task))
                if not pending:
                    raise RuntimeError("no task could be claimed")
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    future.result()
                finished += len(done)
            elapsed = time.perf_counter() - start
        finally:
            pool.shutdown(wait=True)
            runtime.stop()
        verify(runtime.db_path, tasks)
    return elapsed


def cpu_model() -> str:
    try:
        if sys.platform.startswith("linux"):
            for line in Path("/proc/cpuinfo").read_text().splitlines():
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
        if sys.platform == "darwin":
            return subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True,
                                  text=True, check=True).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return platform.processor() or "unknown"


def filesystem_type(path: str) -> str:
    try:
        if sys.platform.startswith("linux"):
            lines = subprocess.run(["df", "-T", path], capture_output=True, text=True, check=True).stdout.splitlines()
            return lines[-1].split()[1]
        mount_point = subprocess.run(["df", path], capture_output=True, text=True,
                                     check=True).stdout.splitlines()[-1].split()[-1]
        for line in subprocess.run(["mount"], capture_output=True, text=True, check=True).stdout.splitlines():
            if f" on {mount_point} (" in line:
                return line.split(" (", 1)[1].split(",")[0].rstrip(")")
    except (OSError, IndexError, subprocess.SubprocessError):
        pass
    return "unknown"


def sqlite_settings(base_dir: str | None) -> dict:
    with tempfile.TemporaryDirectory(prefix="forge-bench-", dir=base_dir) as directory:
        runtime = ForgeRuntime(directory)
        runtime.stop()
        connection = sqlite3.connect(runtime.db_path)
        try:
            journal = connection.execute("PRAGMA journal_mode").fetchone()[0]
            synchronous = connection.execute("PRAGMA synchronous").fetchone()[0]
        finally:
            connection.close()
    names = {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}
    return {"journal_mode": journal, "synchronous": f"{synchronous} ({names.get(synchronous, '?')})"}


def environment(base_dir: str | None) -> dict:
    db_dir = base_dir or tempfile.gettempdir()
    return {
        "date": datetime.now().astimezone().isoformat(timespec="seconds"),
        "os": platform.platform(),
        "cpu_count": os.cpu_count(),
        "cpu_model": cpu_model(),
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        **sqlite_settings(base_dir),
        "db_directory": db_dir,
        "filesystem": filesystem_type(db_dir),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["all", "end-to-end", "store-cycle"], default="all")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--tasks", type=int, default=200, help="no-op tasks per run (default 200)")
    parser.add_argument("--per-workflow", type=int, default=50, help="tasks per workflow, at most 100 (default 50)")
    parser.add_argument("--dir", help="directory for the SQLite files (default: the system temp directory)")
    parser.add_argument("--json", type=Path, help="also write the results to this JSON file")
    args = parser.parse_args()
    if args.runs < 1 or args.tasks < 1 or not 1 <= args.per_workflow <= 100:
        parser.error("--runs and --tasks must be positive; --per-workflow must be 1 to 100")

    env = environment(args.dir)
    print("Forge throughput benchmark")
    for key, value in env.items():
        print(f"  {key:<13} {value}")
    workflows = (args.tasks + args.per_workflow - 1) // args.per_workflow
    print(f"  workload      {args.tasks} independent no-op tasks in {workflows} workflows per run\n")
    print(f"{'mode':<12} {'run':>3} {'tasks':>6} {'seconds':>9} {'tasks/s':>9}")

    modes = {"end-to-end": run_end_to_end, "store-cycle": run_store_cycle}
    selected = list(modes) if args.mode == "all" else [args.mode]
    results = {"environment": env, "tasks_per_run": args.tasks, "tasks_per_workflow": args.per_workflow,
               "modes": {}}
    for mode in selected:
        runs = []
        for number in range(1, args.runs + 1):
            seconds = modes[mode](args.dir, args.tasks, args.per_workflow)
            runs.append({"seconds": round(seconds, 3), "tasks_per_second": round(args.tasks / seconds, 1)})
            print(f"{mode:<12} {number:>3} {args.tasks:>6} {seconds:>9.3f} {args.tasks / seconds:>9.1f}", flush=True)
        median = statistics.median(run["tasks_per_second"] for run in runs)
        results["modes"][mode] = {"runs": runs, "median_tasks_per_second": median}
        print(f"{mode:<12} median {median:.1f} tasks/s\n", flush=True)
    if args.json:
        args.json.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
