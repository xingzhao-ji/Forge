# Throughput benchmark

Measured on December 15, 2026 in a Linux container, not on my laptop. The numbers
below are copied from one full run of `benchmarks/throughput.py` (standard library
only). They describe this machine and this workload: no-op tasks, so they measure
Forge's own overhead, not the speed of any real executor.

## Command

```bash
python3 benchmarks/throughput.py
```

The recorded run also passed `--json <file>` to keep the raw numbers. Defaults: 5
runs per mode, 200 independent no-op tasks per run, 50 tasks per workflow (4
workflows). Every run uses a fresh SQLite file in the system temp directory, and
after each run the script checks that all 200 tasks succeeded on their first
attempt and every workflow completed.

| Mode | What it times |
| --- | --- |
| `end-to-end` | `ForgeRuntime` with its default settings runs the tasks. Timed from the first `create_workflow` call until all 200 tasks have succeeded (a separate read-only connection checks every 5 ms). |
| `store-cycle` | The same store calls the scheduler and dispatcher make for each task, driven directly on the runtime's `ForgeStore` by a 4-thread pool, with no poll sleep: `recover_expired_leases` and `claim_runnable_tasks` (same worker id, claim limits, lease, claims per call and routing planner as the scheduler), then `load_task_for_execution`, `complete_task`, `record_provider_success` and `refresh_workflow_state` per task. A new claim is made as soon as any task finishes. |

## Environment

| | |
| --- | --- |
| Started | 2026-12-15T00:27:56+00:00 |
| OS | Linux-6.18.44-fc-v1607-x86_64-with-glibc2.39 (Linux container) |
| CPU | 4 CPUs, Intel(R) Xeon(R) Processor @ 2.30GHz |
| Python | 3.13.18 |
| SQLite | 3.53.1, journal mode WAL, synchronous 2 (FULL) |
| Database directory | `/tmp`, ext4 (`df -T`) |
| Load average (1 min) | 0.02 before the run, 0.15 after |

Forge sets `journal_mode = WAL` and `foreign_keys = ON` on every connection
(`forge/store.py:111-116`) and leaves `synchronous` at SQLite's default, which
reads back as 2 (FULL) on this build.

## Results

| Run | end-to-end seconds | end-to-end tasks/s | store-cycle seconds | store-cycle tasks/s |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 25.335 | 7.9 | 0.995 | 201.0 |
| 2 | 24.835 | 8.1 | 1.000 | 199.9 |
| 3 | 25.300 | 7.9 | 0.943 | 212.1 |
| 4 | 25.295 | 7.9 | 1.085 | 184.3 |
| 5 | 25.331 | 7.9 | 1.164 | 171.8 |
| **Median** | 25.300 | **7.9** | 1.000 | **199.9** |

## What bounds the end-to-end number

With default settings the scheduler's timing sets the pace, not SQLite:

- `ForgeScheduler._run_loop` recovers expired leases, claims runnable tasks, hands
  them to the dispatcher, then waits `poll_interval_seconds` before claiming again
  (`forge/scheduler.py:48-64`). The default is 0.5 s (`forge/scheduler.py:18`).
- Task types outside the llm, image and video prefixes, such as `bench.noop`, fall
  in the `default` claim group (`forge/store.py:61-68`), which allows 4 running
  tasks (`ClaimLimits.default_max`, `forge/store.py:54`). The claim loop skips
  candidates once 4 are running (`forge/store.py:1414`) and counts each claim it
  makes (`forge/store.py:1538`).
- `max_claims_per_tick` is 8 (`forge/scheduler.py:20`), so the 4-task cap binds
  first. The dispatcher has 4 worker threads (`forge/runtime.py:35`).

The store-cycle runs show that the store work for 200 tasks takes about 1 s, an
average of 5 ms per task, so each batch of 4 claimed tasks is done long before the
next tick and the scheduler sleeps out the rest of the 0.5 s. That gives a ceiling
of 4 tasks per 0.5 s, or 8 tasks/s. 200 tasks need 50 ticks, about 25 s, which is
what every end-to-end run measured.

Refilling a slot as soon as a task finishes, by having the dispatcher wake the
scheduler instead of the scheduler always sleeping the full 0.5 s poll interval,
would raise this ceiling; Forge does not do that today.

## What the store-cycle number means

It is the rate of Forge's per-task SQLite work on this machine: every store call
opens its own connection (`forge/store.py:111-116`) and each write runs in a
`BEGIN IMMEDIATE` transaction on one database file. It still respects the 4-task
running cap. It skips the executor call and the dispatcher's in-memory provider
router update. Read it as the cost of the store work alone once the poll sleep is
out of the way, not as a SQLite limit or a comparison with any other system.
Individual runs ranged from 171.8 to 212.1 tasks/s.
