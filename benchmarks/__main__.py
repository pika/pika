"""
End-to-end benchmarks of pika against a live RabbitMQ broker.

See `benchmarks/README.md` for how to run them and read the results.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import datetime
import json
import logging
import platform
import sys
from pathlib import Path

import pandas as pd
from rich.console import Console
from rich.logging import RichHandler
from rich.markdown import Markdown
from rich.theme import Theme

from benchmarks import report, runner
from benchmarks.clients import CLIENTS
from benchmarks.workloads import WORKLOADS, Broker

LOGGER = logging.getLogger('benchmarks')

DEFAULT_CANDIDATE_LABEL = 'working-tree'

#: Colours `report.render`'s emphasis: bold marks a change for the better, italic for the worse.
THEME = Theme({'markdown.strong': 'bold green', 'markdown.em': 'bold red'})

CONSOLE = Console(theme=THEME)


def build_parser() -> argparse.ArgumentParser:
    """Define the command line."""
    parser = argparse.ArgumentParser(
        prog='python -m benchmarks',
        description=
        'End-to-end benchmarks of pika against a live RabbitMQ broker.')
    commands = parser.add_subparsers(dest='command', required=True)

    run = commands.add_parser(
        'run',
        help='measure, then write runs.jsonl, meta.json and report.md',
        description=
        'Measure clients or pika trees in interleaved rounds against one broker. '
        'With --baseline, compare each pika client on two trees; without it, compare the clients '
        'with each other on the candidate tree.')
    run.add_argument('--baseline',
                     metavar='TREE',
                     help='directory or git ref of pika to compare against')
    run.add_argument(
        '--candidate',
        metavar='TREE',
        help='directory or git ref of pika to measure (default: this checkout)')
    run.add_argument(
        '--client',
        action='append',
        choices=CLIENTS,
        help='client to measure, repeatable; the first is the reference when '
        'comparing clients (default: pika)')
    run.add_argument('--workload',
                     action='append',
                     choices=WORKLOADS,
                     help='workload to run, repeatable (default: all but soak)')
    run.add_argument(
        '--rounds',
        type=int,
        help='runs per variant and workload (default: the fewest, at least '
        f'{runner.MIN_ROUNDS}, that let every variant go first equally often)')
    run.add_argument('--soak-seconds',
                     type=float,
                     help=f'how long the soak workload runs (default: '
                     f'{WORKLOADS["soak"].seconds:g})')
    run.add_argument(
        '--count',
        action='append',
        metavar='WORKLOAD=COUNT',
        help='messages a workload moves instead of its default, repeatable; '
        'drain-1KiB=20000 drain-1MiB=64 are the counts of #1853')
    run.add_argument('--url',
                     default='amqp://guest:guest@localhost:5672/',
                     help='broker URL; amqps:// for TLS (default: %(default)s)')
    run.add_argument('--ca-certs',
                     help='CA bundle that signed the broker certificate')
    run.add_argument('--client-cert',
                     help='for a broker that requires a client certificate')
    run.add_argument('--client-key')
    run.add_argument(
        '--output',
        type=Path,
        help='directory to write (default: benchmark-results/<UTC time>)')

    show = commands.add_parser('report',
                               help='print the report of earlier sessions')
    show.add_argument('directories', nargs='+', type=Path, metavar='DIRECTORY')
    show.add_argument(
        '--markdown',
        action='store_true',
        help='print Markdown, as report.md holds, instead of rendering it')

    commands.add_parser('list', help='describe the workloads and clients')
    return parser


def run(args: argparse.Namespace) -> int:
    """
    Measure what the command line asks for and write the session directory.

    :param args: The parsed `run` command line
    """
    clients = args.client or ['pika']
    workloads = [WORKLOADS[name] for name in args.workload or []] or [
        workload for workload in WORKLOADS.values() if workload.default
    ]
    if args.soak_seconds is not None:
        workloads = [
            dataclasses.replace(w, seconds=args.soak_seconds)
            if w.kind == 'soak' else w for w in workloads
        ]
    for item in args.count or []:
        name, _, count = item.partition('=')
        if name not in WORKLOADS or not count.isdigit() or int(count) < 1:
            raise SystemExit(
                f'--count {item}: expected WORKLOAD=COUNT, such as '
                'drain-1KiB=20000')
        workloads = [
            dataclasses.replace(w, count=int(count)) if w.name == name else w
            for w in workloads
        ]
    broker = Broker.from_url(args.url,
                             ca_certs=args.ca_certs,
                             client_cert=args.client_cert,
                             client_key=args.client_key)
    candidate = args.candidate or str(runner.REPO_ROOT)
    candidate_label = args.candidate or DEFAULT_CANDIDATE_LABEL
    started = datetime.datetime.now(datetime.UTC)
    output = args.output or Path('benchmark-results') / started.strftime(
        '%Y%m%dT%H%M%SZ')
    output.mkdir(parents=True, exist_ok=True)

    with contextlib.ExitStack() as stack:
        sources = {'candidate': runner.materialize(candidate, stack)}
        trees = {candidate_label: runner.describe_source(candidate)}
        if args.baseline:
            sources['baseline'] = runner.materialize(args.baseline, stack)
            trees = {
                args.baseline: runner.describe_source(args.baseline),
                **trees
            }
        variants = runner.plan_variants(clients, candidate_label, args.baseline,
                                        sources)
        rounds = args.rounds or runner.default_rounds(len(variants))
        meta = {
            'title':
                f'{args.baseline} vs {candidate_label}'
                if args.baseline else f'Clients on {candidate_label}',
            'started':
                started.isoformat(timespec='seconds'),
            'rounds':
                rounds,
            'variants': [variant.label for variant in variants],
            'sources':
                trees,
            'workloads': [
                dataclasses.asdict(workload) for workload in workloads
            ],
            'broker':
                f'{broker.host}:{broker.port}',
            'python':
                platform.python_version(),
            'platform':
                platform.platform(terse=True),
            'machine':
                runner.machine(),
        }
        (output / 'meta.json').write_text(json.dumps(meta, indent=2),
                                          encoding='utf-8')
        LOGGER.info('Writing to %s: %d variants, %d workloads, %d rounds',
                    output, len(variants), len(workloads), rounds)
        try:
            failed = runner.run(variants, workloads, rounds, broker,
                                output / 'runs.jsonl')
        finally:
            if (output / 'runs.jsonl').exists() and (
                    output / 'runs.jsonl').stat().st_size:
                markdown = report.render(*report.load(output))
                (output / 'report.md').write_text(markdown, encoding='utf-8')
                CONSOLE.print(Markdown(markdown))
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    """
    Run the command line.

    :param argv: Arguments, or None to read `sys.argv`
    """
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO,
                        format='%(message)s',
                        handlers=[
                            RichHandler(console=Console(stderr=True),
                                        show_level=False,
                                        show_path=False)
                        ])
    if args.command == 'run':
        return run(args)
    if args.command == 'list':
        CONSOLE.print(Markdown(catalogue()))
        return 0
    text = '\n'.join(
        report.render(*report.load(directory))
        for directory in args.directories)
    if args.markdown:
        print(text)
    else:
        CONSOLE.print(Markdown(text))
    return 0


def catalogue() -> str:
    """Describe the workloads and the clients that run each, as Markdown."""
    workloads = pd.DataFrame([{
        'workload':
            w.name,
        'clients':
            ', '.join(c.name for c in CLIENTS.values() if w.kind in c.kinds),
        'default':
            '' if w.default else 'no',
        'what it measures':
            w.description,
    } for w in WORKLOADS.values()])
    clients = pd.DataFrame([{
        'client': c.name,
        'library': c.description
    } for c in CLIENTS.values()])
    return (f'### Workloads\n\n{workloads.to_markdown(index=False)}\n\n'
            f'### Clients\n\n{clients.to_markdown(index=False)}\n')


if __name__ == '__main__':
    sys.exit(main())
