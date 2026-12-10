# End-to-end benchmarks

How `benchmarks/` measures pika, and what a change to it must keep. `benchmarks/README.md` covers running it and reading the report.

## How it works

A variant is a client plus, for pika's own clients, the tree its pika comes from. With `--baseline`, each pika client runs on both trees and is compared with itself on the baseline. Without it, every client runs on the candidate and is compared with the first.

Every run is a fresh interpreter, `python -m benchmarks.worker`, started with the tree as its working directory and the repository root on `PYTHONPATH`. The working directory leads `sys.path`, so the tree's `pika` wins over the one beside the harness, and the worker refuses to run if `pika.__file__` is anywhere else. The `bench` environment sets `skip-install` so no installed pika can shadow either. A git ref is extracted with `git archive` to a temporary directory, `pika/` only, so every variant runs the same harness code.

The runner goes workload by workload. Each round runs every variant that implements the workload once, rotating which goes first, so a drift in the broker or the machine lands on all variants alike. Each run is appended to `runs.jsonl` as it ends. `benchmarks.report` pairs the runs of a round, divides each variant by its reference, and reports the median of those ratios with the signed-rank p and the rounds paired, in the shape of Go's benchstat: `~` for no detectable change and a geomean row per table. Pairing is what lets a hosted runner do this: its noise moves both runs of a round together. `report.render` writes the report once, as Markdown: `report.md` holds it, GitHub shows it, and rich prints it in colour in a terminal, with 🟢 and 🔴 marking the changes beyond the noise.

## Invariants

**Each run checks what it measured.** A drain checks every delivery's size and sequence number, confirms are counted and a nack fails the run, and a prefill waits for the exact queue depth. Without that, a path that loses or skips work shows up as faster. Checks in client callbacks record the first problem rather than raising, because most clients swallow an exception there.

**A run lasts about a second or more.** The counts are sized for `pika.Connection` on a laptop. At a quarter of a second per run, one stall of the machine moved a single run by up to half, and an A/A session of identical trees showed per-round changes of -26% to +46%. Clients that wait for each confirm take ten to twenty seconds on the confirm workloads.

**Nothing caps a publish workload's queue.** A 1 MiB publish run leaves 1 GiB queued until the run deletes it. Capping it with `x-max-length-bytes` and `drop-head` was tried: the broker's dropping cost `pika.Connection` about 20% of its publish rate, measured alternating capped and uncapped runs (52 to 56k against 66 to 69k msg/s), so the cap changed what was measured.

**A verdict is the Wilcoxon signed-rank test on the per-round changes.** `scipy.stats.wilcoxon` is exact at these sample sizes, and a change is better or worse when p is below 0.05 and the median moved at least 2%. Its best two-sided p is 2/2\*\*rounds, so below 6 rounds nothing can be called, and the report says so. The default is 10 rounds, the minimum benchstat advises: at 6, one disturbed round hides any change. Calling a change whenever its interquartile range excluded zero was tried first, and called 5 of 17 comparisons between identical trees better or worse at 6 rounds. Requiring every round to agree was tried next; it is the same test at 6 rounds but cannot tolerate one disturbed round at 8 or more. Each comparison is tested on its own and nothing corrects for the twenty or so in a session, so expect about one false call per session between identical trees. Nothing gates on it.

**The timed span covers the workload, not its setup.** Connecting, declaring, consuming for latency and prefilling are outside it. A publish without confirms ends on a passive `queue.declare` on the same channel: the broker handles a channel's frames in order, so its reply means every publish arrived. A publish with confirms ends on the last confirm. Publishes reuse one body, so building bodies is not measured.

**Confirms follow each client's own model, so the clients do not do the same protocol work.** `pika.Connection` and aio-pika keep publishing and collect confirms as they come. `BlockingConnection` and py-amqp wait for each confirm before the next publish, which is the only way they confirm. Read the client comparison of a `-confirm` workload as what an application gets from each library, not as a measure of encoding speed.

**Latency is from the publish call to the consumer callback**, one message in flight at a time. For `pika.Connection` that includes the hand-off from the IOLoop thread to the channel's worker thread.

**CPU time is `time.process_time` over the timed span**, so it includes every thread of the worker, the IOLoop thread among them.

**Queues are durable and expire.** RabbitMQ 4.3 refuses a queue that is neither durable nor exclusive, and an exclusive queue cannot be prefilled by one connection and drained by another. `x-expires` removes a queue a killed worker left behind.

## Event-loop lag

`pika-asyncio` drains on an `AsyncioConnection` while a 1 ms `call_at` timer re-arms itself on the same loop. Each firing records how late it ran, and `lag_p99_ms` is the 99th percentile of that lateness. Deliveries are dispatched on the loop, so the lag is how long pika's delivery handling holds it; this is the figure #1853 reported. The queue is filled and deleted through a `BlockingConnection`, outside the timed span. `--count drain-1KiB=20000 --count drain-1MiB=64` gives #1853's message counts.

## The soak

`soak` loads one `pika.Connection` from eight publisher threads, each on its own channel with at most 500 publishes unconfirmed, while two consumers with a 0.2 ms callback read behind a `work_queue_maxsize` of 20. The consumers are slower than the publishers, so the IOLoop keeps blocking on a full work pool, which is the back-pressure path. The queue is capped by `x-max-length` with `reject-publish`, so the broker nacks the excess instead of growing without bound, which exercises the nack path too.

After `--soak-seconds` it closes the connection while publishers are still publishing and consumers still have a backlog. Then it reads what is left in the queue and fails the run if a confirmed message was neither consumed nor still queued, if a publisher thread outlives the close, if the connection leaves a thread behind, or if a publisher raised before the stop. A message consumed but whose ack lost the race with the close stays queued, which counts as present.

## Rejected designs

- Broker-free microbenchmarks of frame encoding and decoding, reported through CodSpeed (#1879). The changes that mattered in 1.5.1 were system calls, GIL contention and cross-connection blocking, none of which a microbenchmark can see.
- pyperf and pytest-benchmark. Both time one callable per process and compare sessions collected separately, so two trees cannot be interleaved in one session. Both record one timing per sample, where a run here yields throughput, CPU time and latency percentiles together.

## Known gaps

- The report does not record the broker version; the workflow log does.
