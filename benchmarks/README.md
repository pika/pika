# Benchmarks

End-to-end benchmarks of pika against a live RabbitMQ broker. They answer "is this change faster or slower?" by running two pika trees in alternation against the same broker, and "how does pika compare?" by running several clients the same way. They report and never gate. How the harness works, and why, is in [`docs/internal/benchmarks.md`](../docs/internal/benchmarks.md).

## Run

Start a broker and see what there is to run:

```bash
hatch run rabbitmq
hatch run bench:list
```

Compare your working tree with `main`, or with a release:

```bash
hatch run bench:run --baseline main
hatch run bench:run --baseline 1.5.1 --workload publish-1KiB --workload drain-1KiB
```

A tree is a git ref of this repository or a directory holding a `pika/` package. `--candidate` defaults to this checkout, uncommitted changes included.

Compare clients on this checkout. The first client is the reference:

```bash
hatch run bench:run --client pika --client pika-blocking --client aio-pika --client py-amqp
```

Soak `pika.Connection` under concurrent load, then close it under that load:

```bash
hatch run bench:run --workload soak --soak-seconds 600
# AsyncioConnection draining a prefilled queue, with event-loop lag, at #1853's counts
hatch run bench:run --baseline main --client pika-asyncio --count drain-1KiB=20000 --count drain-1MiB=64
```

`--url amqps://guest:guest@localhost:5671/` with `--ca-certs`, `--client-cert` and `--client-key` runs over TLS, against the broker `hatch run rabbitmq-tls` starts. `--rounds` sets how many times each variant runs each workload; the default is at least 10 and lets every variant go first equally often. `--count WORKLOAD=COUNT` changes how many messages a workload moves.

## Reduce machine noise

Frequency scaling, turbo boost and CPU idle states move results between runs, and are the likely cause of a latency median that jumps between two levels. On Linux, [pyperf](https://pyperf.readthedocs.io/en/latest/system.html) can set the machine up for benchmarking, and undo it afterwards. It needs root, and changes the whole machine until reset:

```bash
uvx pyperf system show         # what is set now, and what it advises
sudo "$(command -v uvx)" pyperf system tune    # performance governor, no turbo, and more
sudo "$(command -v uvx)" pyperf system reset   # back to the defaults
```

On a CPU with fast and slow cores, where `pyperf system show` lists two maximum frequencies, a thread lands on either kind, so pin the session to one kind. Every worker inherits the pinning:

```bash
taskset -c 0-7 uv run hatch run bench:run --baseline main
```

For the most stable figures, also isolate a CPU with the `isolcpus` kernel parameter and run on it; see the pyperf page. Compare runs only with runs made under the same settings.

## Read the results

Progress lines are coloured in a terminal. The report is Markdown, which rich renders in the terminal with better in green and worse in red; `report --markdown` prints it as is. Each session writes a directory under `benchmark-results/`, and prints its report as it ends:

- `report.md`: the same report as Markdown, for a gist, a discussion or a pull request.
- `runs.jsonl`: one JSON object per run, with every measurement and any error.
- `meta.json`: the trees and the commits behind them, the workloads, Python and the platform.

The report opens with insights, then has one table per metric:

- Better and Worse: the changes beyond the noise, per compared variant, with their p-value. A change counts when the Wilcoxon signed-rank test (`scipy.stats.wilcoxon`) on its per-round changes gives p below 0.05 and the median moved at least 2%. The default of 10 rounds, as benchstat advises, tolerates one or two disturbed rounds; at 6 every round would have to agree. Each comparison is tested on its own, so among twenty comparisons of identical trees expect about one false call.
- Within noise: how many comparisons did not change beyond the noise.
- Ranking: when three or more clients are compared, the best and worst per workload.

A cell is the median over rounds. A change column reads as in benchstat: `+4.0% (p=0.012 n=10)` is the median of the per-round changes against the reference, the Wilcoxon signed-rank p, and the rounds paired; `~ (p=0.430 n=10)` means no detectable change. It is marked 🟢 when better beyond the noise and 🔴 when worse. With more than one workload, a last `geomean` row sums up each column, so one figure says how a variant moved overall. The report also records the machine: CPU, frequency governor, turbo and load at the start, since these move results between machines and weeks. Read the sign against the table title: throughput is better higher, CPU time and latency lower. To see the noise on your machine, compare a clean checkout with itself: `hatch run bench:run --baseline HEAD`.

A run that fails, including a soak that finds a lost message or a leaked thread, is listed under "Failed runs", is left out of the tables, and makes the command exit 1.

Re-render a report, or several sessions one after the other; `--markdown` prints what `report.md` holds:

```bash
hatch run bench:report benchmark-results/20261209T101747Z benchmark-results/20261209T103012Z
hatch run bench:report --markdown benchmark-results/20261209T101747Z > report.md
```

Or load the runs into pandas, which the `bench` environment has:

```python
import pandas as pd

runs = pd.read_json('benchmark-results/20261209T101747Z/runs.jsonl', lines=True)
runs.groupby(['workload', 'variant'])['msg_per_s'].describe()
```

## Weekly run

`.github/workflows/benchmarks.yaml` runs every Monday on `main`: the comparison with the latest release, the client comparison and a 10-minute soak. The reports are in the run's summary and its `benchmark-results` artifact. When the repository variable `BENCHMARK_DISCUSSION` holds a discussion number, each run also comments the reports there. Run it by hand from the Actions tab to pick another baseline or to measure a branch.
