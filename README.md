# Forge

[![Python CI](https://github.com/xingzhao-ji/Forge/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/xingzhao-ji/Forge/actions/workflows/ci.yml?query=branch%3Amain)

A local workflow runtime built with Python and SQLite. Forge persists dependent
task graphs, claims runnable work, executes it with four workers, and records
attempts, artifacts and events. It supports idempotent submission, retries,
cancellation/resume, model-routing metadata and server-sent event adapters.

This is a standalone source extraction of Jared Ji's existing Forge project.
The private application's files and history are excluded. The bundled tasks are
deterministic local text operations; no API keys or external services are needed.

## Recorded demos

[Watch the 25.6-second crash-recovery recording](docs/demos/Forge-crash-recovery.mp4).
One process runs a 13-task workflow and is killed with `kill -9` while four tasks
are running. A second process opens the same SQLite file without resubmitting
anything, waits for the four stranded leases to expire, re-runs those tasks and
finishes the workflow. The four tasks that finished before the kill do not run
again. The recording shortens the task lease to 5 seconds (the default is 30) so
recovery fits on screen. Rerun it with `python3 demo/crash_recovery.py`; the
[capture notes](docs/demos/README.md#crash-recovery-after-kill--9) cover the
settings and the terminal cast of the same run.

[![Worker A killed with four tasks stranded as running while worker B waits for their leases](docs/demos/Forge-crash-recovery.png)](docs/demos/Forge-crash-recovery.mp4)

[Watch the 94.6-second runtime walkthrough](docs/demos/Forge-real-runtime-walkthrough.mp4)
or browse the [screenshots and capture notes](docs/demos/README.md#runtime-walkthrough).
The silent recording shows the real local pipeline, the 28 tests that passed at
the time and source code using synthetic data. Its terminal presentation was
added for recording and is not a shipped Forge web interface. The
[15-minute presentation runbook](docs/demos/Forge-15-minute-demo-runbook.txt)
is a timed speaking plan, not a 15-minute video.

[![Forge completing the local two-task pipeline](docs/demos/Forge-01-real-pipeline.png)](docs/demos/Forge-real-runtime-walkthrough.mp4)

## Quick start

Use Python 3.10 or newer with SQLite support. The latest verification used
Python 3.13.18 and 3.12.3. The runtime has no third-party dependencies. From a
clean checkout:

```sh
git clone https://github.com/xingzhao-ji/Forge.git
cd Forge
python3 -m forge
python3 -m unittest discover -s tests -v
```

The command runs the actual scheduler, workers and SQLite store on synthetic text:
`parse.text.extract` feeds `text.stats`. It prints persisted events and the final
outputs, including five words. Its temporary database is removed on exit.
To retain synthetic state, use `python3 -m forge --data-dir ./demo-state`.
This is a runnable command-line example, not a hosted web demo.

Optional installation into a virtual environment:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
forge-demo
```

The optional package build uses setuptools. Running directly from the checkout
requires no package downloads.

## Interactive feature demo

The [browser interface and server](demo/README.md) run the actual Python/SQLite
engine. Try the dependent text workflow, inspect outputs and events, replay an
idempotent submission, or observe a labeled transient failure recover through
Forge's real retry mechanism. The demo adds four integration checks to the suite
and was exercised in Chromium.

Run instructions and bounded public-host configuration are in the demo guide.
**Public hosting is pending; no live URL is claimed yet.**

## Architecture

```mermaid
flowchart LR
  Submission[Workflow submission] --> Runtime[Runtime]
  Runtime --> Store[(SQLite store)]
  Scheduler[Scheduler] --> Store
  Scheduler --> Dispatcher[Four-worker dispatcher]
  Dispatcher --> Executors[Registered executors]
  Executors --> Store
  Store --> Events[Persisted events]
  Events --> API[HTTP / SSE adapters]
```

| Module | Responsibility |
| --- | --- |
| [runtime.py](forge/runtime.py) | Compose components under an explicit data directory; register local tasks |
| [store.py](forge/store.py) | Validate DAGs and idempotency, persist state transitions and attempts, claim tasks and recover expired leases |
| [scheduler.py](forge/scheduler.py), [dispatcher.py](forge/dispatcher.py) | Poll runnable work and execute it with a bounded thread pool; classify errors and schedule retries |
| [executors.py](forge/executors.py), [local_tasks.py](forge/local_tasks.py) | Executor contracts, registry, original inline-text parser and a small deterministic counting example |
| [routing.py](forge/routing.py), [registry.py](forge/registry.py) | Rank supplied model metadata, preserve attempt plans, and manage registry snapshots |
| [api.py](forge/api.py) | Framework-neutral workflow/status/cancel/resume/registry and SSE handlers |

The HTTP adapters accept an application's handler object; this repository does
not start an HTTP server by default or import the private workspace gateway.
The optional `demo/` wrapper provides a restricted standalone browser server. The routing
engine handles metadata only. Cloud-provider executors and private provider
configuration are not included.

Use `ForgeRuntime(data_directory)` as a context manager, or call `start()` and
`stop()`. Register custom `BaseExecutor` implementations before starting work.
After stopping, create a new runtime pointing at the same directory to reopen
persisted state. Custom executors are trusted Python code.

## Verification and limits

On December 15, 2026, **33 tests passed** on Linux with Python 3.13.18 (three
runs in a row) and with Python 3.12.3. The suite contains 22 retained
store/registry/routing tests, six standalone integration checks, four demo
wrapper checks and one crash-recovery test. The integration checks use real
temporary SQLite databases and workers to verify dependent outputs, idempotent API
submission, SSE cursor replay, persistence after reopening, transient retry,
cancellation/resume, and the four-worker bound. The crash-recovery test
([tests/test_crash_recovery.py](tests/test_crash_recovery.py)) runs a 13-task
workflow in a separate Python process, kills it with SIGKILL mid-run, and starts a
new process on the same data directory without resubmitting. It asserts that the
workflow completes, that tasks finished before the kill ran exactly once, and that
tasks caught running were recorded as abandoned (`lease_expired`) and re-run.
Network connections are blocked in the integration tests. Provider names and
scores in routing fixtures are synthetic test metadata, not provider benchmarks.

Throughput, measured on December 15, 2026 in a 4-CPU Linux container: with default
settings, Forge ran 200 independent no-op tasks at a median of **7.9 tasks/s** end
to end. The scheduler sets that ceiling, not SQLite: it runs at most four tasks
at once and claims new work only every 0.5 seconds. The same store calls with the
poll sleep removed ran at a median of 199.9 tasks/s. Method, raw runs and the
code-level explanation are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

This is a single-process local runtime, not a distributed queue. Four workers are
a per-process bound. Cancellation does not forcibly interrupt running Python
code. The scheduler polls every 0.5 seconds; its default task lease is 30 seconds.
The bundled dispatcher does not renew long-running task leases, so arbitrary
long-running jobs and exactly-once external side effects are not guaranteed.
After a crash, tasks that were running stay claimed until their lease expires,
and until then they count toward the running-task caps. Forge then retries them
while attempts remain, so recovery is at-least-once: a side effect made just
before the crash can happen twice.
The stop path waits for workers; custom executors must finish or bound their work.
Add authentication and request/resource limits before exposing the API adapters
through any network server.

No production adoption, throughput improvement, upstream contribution or live
cloud-provider validation is claimed. The older private workspace's **7.634 ms
to 0.647 ms** measurement concerned refresh of unchanged synthetic note files.
That note-index helper is not included here, and the result is not a Forge
workflow-throughput benchmark.

## Provenance and license

[Provenance](docs/PROVENANCE.md) and [source hashes/change boundaries](docs/PROVENANCE.json)
describe the extraction. No personal notes/photos, existing runtime database,
credentials, unrelated application routes or private Git history are included.
The source is public for review; [LICENSE.md](LICENSE.md) grants no new blanket
open-source license. Python, SQLite and setuptools retain their own licenses.
