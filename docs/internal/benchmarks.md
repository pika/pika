# Benchmarks

Pika has two kinds of performance measurement, and only one runs in CI. It reports on pull requests and does not block a merge.

## CodSpeed microbenchmarks

`tests/benchmarks/` holds broker-free benchmarks of the per-message hot paths: frame marshal and decode, field-table encode and decode, `Connection._marshal_message`, decoding a stream of deliveries through `ContentFrameAssembler`, and the same stream fed through `Connection._on_data_available` to a consumer callback in 64KiB reads. `.github/workflows/benchmarks.yaml` runs them on every push to `main` and every pull request, and CodSpeed comments on the pull request with each benchmark's change against `main`.

Run them locally with `hatch run bench:run`. Locally the plugin measures wall time, which is fine for a quick look but not comparable with CI.

For CPU, CI uses CodSpeed's `simulation` mode, which runs the code under Valgrind and counts instructions and simulated cache misses rather than time. That is why it works on shared GitHub runners, where wall time drifts by tens of percent between runs, and why the workflow uses a single Python version.

The workflow also runs CodSpeed's `memory` mode, which traces calls into the C allocator and reports peak memory, bytes allocated and allocation count per benchmark. CPython serves small objects from its own pymalloc arenas, so small-object churn appears as arena traffic rather than per object. What it catches well is an extra copy of a message body, which is why the benchmarks include 1 MiB workloads. Keep each benchmark under about 2M allocations, where the instrument's overhead starts to dominate.

Invariants a change must keep:

- No benchmark touches a socket, a broker or an IOLoop. Anything that needs one belongs in `utils/` below.
- Inputs are built at import or outside the measured callable, so a benchmark times only the path it names.
- Each benchmark asserts on its result, so a benchmark of a broken path fails instead of getting faster.
- Files are named `bench_*.py`, which `python_files` does not match, so `hatch run test` skips them and the main matrix does not need `pytest-codspeed`.

`test_marshal_publish` calls `Connection._marshal_message` unbound on a namespace holding only `_body_max_length`. If that method starts reading other connection state, the benchmark fails with an `AttributeError` and needs a fuller stand-in. `test_receive_deliveries` instead uses a real `Connection` with no-op adapter methods and a `Channel` forced open, so it breaks if opening either starts to need a transport.

Wall-time numbers from a broker were rejected for CI: on hosted runners the run-to-run spread is larger than the regressions worth catching.

## Broker benchmarks

`utils/benchmark_prefilled_drain.py` and `utils/benchmark_asyncio_loop_lag.py` measure end-to-end drain time, consumer CPU and loop lag against a live broker. They stay out of CI because their figures are a measurement rather than a verdict; see each script's docstring for how to run it.
