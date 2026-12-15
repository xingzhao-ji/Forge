# Recorded Forge demonstrations

## Crash recovery after kill -9

[Watch or download the MP4](Forge-crash-recovery.mp4) ·
[Terminal cast of the same run](Forge-crash-recovery.cast) ·
[Demo source](../../demo/crash_recovery.py)

[![Worker A killed with four tasks stranded as running while worker B waits for their leases](Forge-crash-recovery.png)](Forge-crash-recovery.mp4)

A real run, recorded on December 15, 2026 in a Linux container. Worker A submits a
13-task workflow (12 independent 2.5-second steps and a join that needs all 12) and
is killed with SIGKILL while four tasks are running. Worker B opens the same SQLite
file and submits nothing. The four stranded tasks still say `running`, and they
count toward Forge's cap of four running tasks, so B starts nothing until their
leases expire. Forge then records each stranded attempt as abandoned
(`lease_expired`) and retries it in B; B also runs the remaining tasks and the
join, and the workflow completes. The closing proof comes from a side-effect log
that every task appends to before Forge records its success: the four tasks that
finished before the kill ran exactly once, in A, and the four in flight ran again
in B.

Demo settings, also stated on screen: the task lease is shortened to 5 seconds
(Forge's default is 30 and its minimum is 5) so recovery fits in the recording.
Each task sleeps 2.5 seconds as its synthetic work. The scheduler keeps its
default 0.5-second poll. Three pauses give time to read the screen (2.5 s before
worker A starts, 0.5 s before the kill, 1.5 s before worker B starts); each is
commented in the source.

### Capture details

- Recorded from a 100 x 30 pseudo-terminal into an asciicast v2 file with real
  timestamps (18.7 seconds, 90 output events), then played back in a browser
  with asciinema-player and screen-captured.
- H.264 MP4, 1280 x 720, 25 fps, 640 frames, 25.6 seconds; no audio stream. The
  final screen is held for about 7 seconds.
- The process IDs on screen are from that run. `python3 demo/crash_recovery.py`
  reruns it; the live table needs a 100 x 30 terminal, and smaller terminals get
  a plain event log with the same checks.
- Recovery is at-least-once: a task killed after its side effect but before Forge
  records success runs twice. The demo reports that case when it happens; it did
  not happen in this run.

This recording shows recovery from a killed process on one machine. It does not
test power loss, an operating-system crash or more than one machine.

## Runtime walkthrough

[Watch or download the MP4](Forge-real-runtime-walkthrough.mp4) ·
[Read the 15-minute presentation runbook](Forge-15-minute-demo-runbook.txt)

The 94.6-second silent recording shows the actual local `python -m forge`
pipeline, a passing 28-test run, and source browsing. It uses synthetic text and
no provider calls. The terminal presentation was added for this recording;
it is not a shipped Forge frontend or a hosted interactive application.

The source captured is commit
[`2e357f6`](https://github.com/xingzhao-ji/Forge/tree/2e357f60b36d66abf2da3ffaf1313ba5d6788542).
The runbook outlines a separate 15-minute explanation and live demonstration;
the short video is supporting footage, not that complete presentation.

### Screenshots

![Actual local pipeline and persisted outputs](Forge-01-real-pipeline.png)

![All 28 tests passing in the capture environment](Forge-02-test-results.png)

![The runtime composition source](Forge-03-runtime-source.png)

### Capture details

- H.264 MP4, 1280 × 720, 15 fps, 1,419 frames, 94.6 seconds; no audio stream.
- The original MP4, three screenshots and runbook are preserved byte for byte.
- Publication checks fully decoded the video, inspected the screenshots and
  sampled video frames, and scanned the runbook, file metadata and OCR of 95
  one-second video samples for recognizable credentials and personal paths.
- The walkthrough was a documentation-only upload and claimed no new runtime or
  test result. See the main [verification scope](../../README.md#verification-and-limits).

The note-index refresh measurement is not a workflow-throughput result; Forge's
own throughput measurement is in [BENCHMARKS.md](../BENCHMARKS.md). This
recording establishes local synthetic execution, not adoption, production
scalability or live cloud-provider behavior.
