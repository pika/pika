"""
Run workloads against variants in interleaved rounds, one subprocess per run.

A variant is a client plus, for pika's own clients, the tree its pika comes from. Every round runs
each variant once, rotating which goes first, so drift in the broker or the machine spreads over all
of them. Each run is appended to `runs.jsonl` as it finishes, so an interrupted session keeps what
it measured.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from rich.markup import escape

from benchmarks.clients import CLIENTS

if TYPE_CHECKING:
    import contextlib

    from benchmarks.workloads import Broker, Workload

LOGGER = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]

#: Seconds a run may take beyond a soak's own duration before it is killed.
RUN_TIMEOUT = 900.0

#: benchstat asks for at least 10 runs; with 6, a single disturbed round hides any change.
MIN_ROUNDS = 10


@dataclasses.dataclass(frozen=True)
class Variant:
    """
    One thing being measured.

    Changes are reported against the `reference` variant of the same `group`.
    """

    label: str
    client: str
    source: str
    group: str
    reference: bool


def plan_variants(clients: list[str], candidate: str, baseline: str | None,
                  sources: dict[str, Path]) -> list[Variant]:
    """
    Pair every client with the trees to measure.

    With a baseline, each client is measured on both trees and compared with itself on the baseline.
    Without one, each client is measured on the candidate and compared with the first client.

    :param clients: Client names, in the order given
    :param candidate: The candidate as given on the command line, used in labels
    :param baseline: The baseline as given, or None
    :param sources: Directory holding the `pika` package, by `'candidate'` and `'baseline'`
    """
    if baseline is None:
        return [
            Variant(client, client, str(sources['candidate']), 'clients',
                    index == 0) for index, client in enumerate(clients)
        ]
    others = [client for client in clients if not CLIENTS[client].pika]
    if others:
        raise ValueError(f'{", ".join(others)} has no pika tree to compare; '
                         'drop --baseline or the client')
    if baseline == candidate:
        raise ValueError('the baseline and the candidate are the same')
    return [
        Variant(f'{client}@{spec}', client, str(sources[side]), client,
                side == 'baseline')
        for client in clients
        for side, spec in (('baseline', baseline), ('candidate', candidate))
    ]


def default_rounds(variants: int) -> int:
    """
    Pick the fewest rounds, at least `MIN_ROUNDS`, that let every variant go first equally often.

    :param variants: How many variants take turns
    """
    return -(-MIN_ROUNDS // variants) * variants


def round_order(variants: list[Variant], round_number: int) -> list[Variant]:
    """
    Rotate the variants so each goes first in turn.

    :param variants: All variants of a workload
    :param round_number: Zero-based round
    """
    shift = round_number % len(variants)
    return variants[shift:] + variants[:shift]


def materialize(spec: str, stack: contextlib.ExitStack) -> Path:
    """
    Resolve a tree to a directory that holds a `pika` package.

    A directory is used as given. Anything else is a git ref of this repository, whose `pika/` is
    extracted to a temporary directory that `stack` removes.

    :param spec: A directory or a git ref
    :param stack: Cleans up what a ref extracts
    """
    path = Path(spec)
    if path.is_dir():
        if not (path / 'pika' / '__init__.py').is_file():
            raise ValueError(f'{spec} is a directory without a pika package')
        return path.resolve()
    directory = Path(
        stack.enter_context(tempfile.TemporaryDirectory(prefix='pika-bench-')))
    archive = directory / 'pika.tar'
    completed = subprocess.run(
        ['git', 'archive', '--output',
         str(archive), spec, 'pika'],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False)
    if completed.returncode:
        raise ValueError(f'{spec} is neither a directory nor a git ref: '
                         f'{completed.stderr.strip()}')
    shutil.unpack_archive(archive, directory)
    return directory


def describe_source(spec: str) -> str:
    """
    Name the commit behind a tree, for the record: a ref's hash, or `git describe` of a directory.

    :param spec: A directory or a git ref
    """
    path = Path(spec)
    command = ['git', 'describe', '--always', '--dirty'
              ] if path.is_dir() else ['git', 'rev-parse', '--short', spec]
    completed = subprocess.run(command,
                               cwd=path if path.is_dir() else REPO_ROOT,
                               capture_output=True,
                               text=True,
                               check=False)
    return completed.stdout.strip() or 'unknown'


def run_one(variant: Variant, workload: Workload,
            broker: Broker) -> dict[str, Any]:
    """
    Run one workload with one variant in a fresh interpreter and return its row.

    :param variant: What to measure
    :param workload: The scenario
    :param broker: Where the worker connects
    """
    config = {
        'client': variant.client,
        'source': variant.source,
        'workload': dataclasses.asdict(workload),
        'broker': dataclasses.asdict(broker),
    }
    env = dict(os.environ)
    env['PYTHONPATH'] = os.pathsep.join(
        filter(None, [str(REPO_ROOT), env.get('PYTHONPATH')]))
    row: dict[str, Any] = {'status': 'ok'}
    try:
        # The tree is the working directory, so it leads sys.path and its pika wins.
        completed = subprocess.run([sys.executable, '-m', 'benchmarks.worker'],
                                   cwd=variant.source,
                                   env=env,
                                   input=json.dumps(config),
                                   capture_output=True,
                                   text=True,
                                   timeout=workload.seconds + RUN_TIMEOUT,
                                   check=False)
    except subprocess.TimeoutExpired:
        return {
            'status': 'failed',
            'error': f'timed out after {workload.seconds + RUN_TIMEOUT} s'
        }
    if completed.returncode:
        lines = completed.stderr.strip().splitlines()
        return {
            'status': 'failed',
            'error': lines[-1] if lines else f'exit {completed.returncode}'
        }
    row.update(json.loads(completed.stdout))
    problems = row.pop('problems', None)
    if problems:
        row.update(status='failed', error='; '.join(problems))
    return row


def run(variants: list[Variant], workloads: list[Workload], rounds: int,
        broker: Broker, runs_path: Path) -> int:
    """
    Run every workload with every variant that supports it, appending each run to `runs_path`.

    Returns the number of failed runs.

    :param variants: What to measure
    :param workloads: The scenarios
    :param rounds: Runs per variant and workload
    :param broker: Where workers connect
    :param runs_path: The JSON Lines file to append to
    """
    plan = [
        (workload, supported)
        for workload in workloads
        if (supported :=
            [v for v in variants if workload.kind in CLIENTS[v.client].kinds])
    ]
    total = sum(len(supported) for _, supported in plan) * rounds
    done = failed = 0
    with runs_path.open('a', encoding='utf-8') as runs:
        for workload, supported in plan:
            for round_number in range(rounds):
                for position, variant in enumerate(
                        round_order(supported, round_number)):
                    started = time.monotonic()
                    row = {
                        'workload': workload.name,
                        'kind': workload.kind,
                        'variant': variant.label,
                        'client': variant.client,
                        'group': variant.group,
                        'reference': variant.reference,
                        'round': round_number,
                        'position': position,
                        **run_one(variant, workload, broker),
                    }
                    runs.write(json.dumps(row) + '\n')
                    runs.flush()
                    done += 1
                    failed += row['status'] != 'ok'
                    LOGGER.info('[%d/%d] %s round %d/%d %s: %s in %.1f s',
                                done,
                                total,
                                workload.name,
                                round_number + 1,
                                rounds,
                                variant.label,
                                _headline(row),
                                time.monotonic() - started,
                                extra={'markup': True})
    return failed


def machine() -> dict[str, Any]:
    """Record what moves results between machines and weeks; a value it cannot read is None."""

    def read(path: str) -> str | None:
        try:
            return Path(path).read_text(encoding='utf-8').strip()
        except OSError:
            return None

    cpuinfo = read('/proc/cpuinfo') or ''
    model = next((line.split(':', 1)[1].strip()
                  for line in cpuinfo.splitlines()
                  if line.startswith('model name')), None)
    no_turbo = read('/sys/devices/system/cpu/intel_pstate/no_turbo')
    boost = read('/sys/devices/system/cpu/cpufreq/boost')
    turbo = {
        '0': 'on',
        '1': 'off'
    }.get(no_turbo or '') or {
        '1': 'on',
        '0': 'off'
    }.get(boost or '')
    return {
        'cpu':
            model or platform.processor() or None,
        'cpus':
            os.cpu_count(),
        'governor':
            read('/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor'),
        'turbo':
            turbo,
        'load':
            os.getloadavg()[0] if hasattr(os, 'getloadavg') else None,
    }


def _headline(row: dict[str, Any]) -> str:
    if row['status'] != 'ok':
        return f'[bold red]FAILED {escape(row["error"])}[/]'
    if 'p99_ms' in row:
        return f'p50 {row["p50_ms"]:.3f} ms, p99 {row["p99_ms"]:.3f} ms'
    return f'{row["msg_per_s"]:,.0f} msg/s'
