"""Tests for the parts of `benchmarks/` that do not need a broker."""

from __future__ import annotations

import asyncio
import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pytest

# The default environment installs the harness's libraries only on the Python the `bench` one pins.
pd = pytest.importorskip('pandas')

from rich.console import Console  # noqa: E402
from rich.markdown import Markdown  # noqa: E402

from benchmarks import __main__ as cli  # noqa: E402
from benchmarks import report, runner, workloads  # noqa: E402
from benchmarks.clients import CLIENTS, pika_asyncio  # noqa: E402
from benchmarks.clients.pika_connection import ConfirmTracker  # noqa: E402
from pika import spec  # noqa: E402
from tests.base.asyncio_loop import new_pika_asyncio_loop  # noqa: E402


class BrokerFromUrlTests(unittest.TestCase):

    def test_defaults_to_the_local_broker(self):
        broker = workloads.Broker.from_url('amqp://localhost')
        self.assertEqual(broker, workloads.Broker())

    def test_reads_credentials_port_and_an_escaped_vhost(self):
        broker = workloads.Broker.from_url(
            'amqp://u%40x:p%2Fw@host:5673/my%2Fvhost')
        self.assertEqual((broker.username, broker.password, broker.host,
                          broker.port, broker.vhost),
                         ('u@x', 'p/w', 'host', 5673, 'my/vhost'))

    def test_amqps_turns_on_tls_and_its_port(self):
        broker = workloads.Broker.from_url('amqps://host', ca_certs='ca.pem')
        self.assertEqual((broker.tls, broker.port, broker.ca_certs),
                         (True, 5671, 'ca.pem'))

    def test_rejects_another_scheme(self):
        with self.assertRaises(ValueError):
            workloads.Broker.from_url('http://localhost')


class BodyTests(unittest.TestCase):

    def test_a_body_carries_its_sequence_and_size(self):
        body = workloads.make_body(70000, 1024)
        self.assertEqual(len(body), 1024)
        self.assertEqual(workloads.read_sequence(body), 70000)
        workloads.check_body(body, 70000, 1024)

    def test_check_body_rejects_the_wrong_size_or_sequence(self):
        body = workloads.make_body(3, 64)
        with self.assertRaisesRegex(workloads.BenchmarkError, 'bytes'):
            workloads.check_body(body, 3, 65)
        with self.assertRaisesRegex(workloads.BenchmarkError, 'out of order'):
            workloads.check_body(body, 4, 64)

    def test_drain_counter_reports_the_first_problem_after_the_last_delivery(
            self):
        counter = workloads.DrainCounter(3, 16)
        bodies = [workloads.make_body(s, 16) for s in (0, 2, 1)]
        self.assertEqual([counter.add(body) for body in bodies],
                         [False, False, True])
        with self.assertRaisesRegex(workloads.BenchmarkError,
                                    'got 2, expected 1'):
            counter.finish()


class WaitForDepthTests(unittest.TestCase):

    def test_returns_once_the_queue_holds_every_message(self):
        depths = iter([1, 2, 3])
        workloads.wait_for_depth(lambda: next(depths), 3)

    def test_raises_with_the_last_depth_seen_when_time_runs_out(self):
        with self.assertRaisesRegex(workloads.BenchmarkError, 'holds 2'):
            workloads.wait_for_depth(lambda: 2, 3, timeout=0.1)

    def test_raises_when_the_queue_holds_more(self):
        with self.assertRaisesRegex(workloads.BenchmarkError, 'holds 4'):
            workloads.wait_for_depth(lambda: 4, 3)


class ResultTests(unittest.TestCase):

    def test_throughput_divides_by_the_timed_span(self):
        watch = workloads.Stopwatch()
        watch.wall, watch.cpu = 2.0, 0.5
        self.assertEqual(
            workloads.throughput(1000, watch), {
                'messages': 1000,
                'seconds': 2.0,
                'msg_per_s': 500.0,
                'cpu_us_per_msg': 500.0
            })

    def test_latency_reports_the_median_and_99th_percentile(self):
        watch = workloads.Stopwatch()
        watch.wall, watch.cpu = 1.0, 0.1
        result = workloads.round_trips([i / 1000 for i in range(1, 101)], watch)
        self.assertAlmostEqual(result['p50_ms'], 50.5)
        self.assertAlmostEqual(result['p99_ms'], 99.01)


def _confirm(tag, multiple=False, ack=True):
    method = spec.Basic.Ack if ack else spec.Basic.Nack
    return mock.Mock(method=method(delivery_tag=tag, multiple=multiple))


class ConfirmTrackerTests(unittest.TestCase):

    def test_counts_single_and_multiple_acks_once_each(self):
        tracker = ConfirmTracker()
        for frame in (_confirm(2), _confirm(5), _confirm(3, multiple=True),
                      _confirm(4)):
            tracker.on_confirm(frame)
        self.assertEqual(tracker.resolved, 5)
        self.assertEqual(tracker.acked(), {1, 2, 3, 4, 5})
        tracker.wait(5, timeout=0)

    def test_a_multiple_nack_covers_only_the_tags_not_yet_resolved(self):
        tracker = ConfirmTracker()
        tracker.on_confirm(_confirm(2))
        tracker.on_confirm(_confirm(3, multiple=True, ack=False))
        self.assertEqual(tracker.nacked, {1, 3})
        self.assertEqual(tracker.acked(), {2})
        with self.assertRaisesRegex(workloads.BenchmarkError, 'nacked 2'):
            tracker.wait(3, timeout=0)

    def test_wait_raises_when_confirms_are_missing(self):
        tracker = ConfirmTracker()
        tracker.on_confirm(_confirm(1))
        with self.assertRaisesRegex(workloads.BenchmarkError, '1 of 2'):
            tracker.wait(2, timeout=0)

    def test_has_room_while_the_window_is_not_full(self):
        tracker = ConfirmTracker()
        tracker.on_confirm(_confirm(2, multiple=True))
        self.assertTrue(tracker.has_room(4, window=3, timeout=0))
        self.assertFalse(tracker.has_room(5, window=3, timeout=0))


class AsyncioDrainTests(unittest.TestCase):
    """Feed deliveries to `pika_asyncio.Drain` directly, since a broker is the only other source."""

    def setUp(self):
        self.loop = new_pika_asyncio_loop()
        self.addCleanup(self.loop.close)

    def drain(self, count, size=64):
        drain = pika_asyncio.Drain(self.loop, None, 'queue', count, size)
        drain.watch.__enter__()
        return drain

    def deliver(self, drain, sequences, size=64):
        for sequence in sequences:
            drain._on_message(None, None, None,
                              workloads.make_body(sequence, size))

    def test_the_last_expected_delivery_completes_the_run(self):
        drain = self.drain(3)
        self.deliver(drain, range(3))
        self.assertIsNone(drain.done.result())
        drain.counter.finish()
        self.assertEqual(drain.counter.received, 3)

    def test_a_delivery_out_of_order_fails_the_run(self):
        drain = self.drain(3)
        self.deliver(drain, [0, 2, 1])
        with self.assertRaisesRegex(workloads.BenchmarkError,
                                    'got 2, expected 1'):
            drain.counter.finish()

    def test_an_unexpected_close_fails_the_run(self):
        drain = self.drain(2)
        drain._on_close(None, Exception('boom'))
        with self.assertRaisesRegex(workloads.BenchmarkError,
                                    'connection closed'):
            drain.done.result()


class LagSamplerTests(unittest.TestCase):

    def test_samples_are_non_negative_and_stop_with_the_sampler(self):
        loop = new_pika_asyncio_loop()
        self.addCleanup(loop.close)
        sampler = pika_asyncio.LagSampler(loop)
        sampler.start()
        loop.run_until_complete(asyncio.sleep(0.05))
        sampler.stop()
        taken = len(sampler.lateness)
        loop.run_until_complete(asyncio.sleep(0.02))
        self.assertGreater(taken, 0)
        self.assertEqual(len(sampler.lateness), taken)
        self.assertGreaterEqual(min(sampler.lateness), 0)

    def test_p99_is_in_ms_and_absent_without_a_firing(self):
        sampler = pika_asyncio.LagSampler(None)
        self.assertIsNone(sampler.p99_ms())
        sampler.lateness = [0.004]
        self.assertEqual(sampler.p99_ms(), 4)
        sampler.lateness = [i / 1000 for i in range(1, 101)]
        self.assertAlmostEqual(sampler.p99_ms(), 99.01)


SOURCES = {'candidate': Path('cand'), 'baseline': Path('base')}


class PlanTests(unittest.TestCase):

    def test_without_a_baseline_every_client_is_compared_with_the_first(self):
        variants = runner.plan_variants(['pika', 'aio-pika'], 'working-tree',
                                        None, SOURCES)
        self.assertEqual([(v.label, v.group, v.reference) for v in variants],
                         [('pika', 'clients', True),
                          ('aio-pika', 'clients', False)])
        self.assertEqual({v.source for v in variants}, {str(Path('cand'))})

    def test_with_a_baseline_each_client_is_compared_with_itself(self):
        variants = runner.plan_variants(['pika', 'pika-blocking'], 'main',
                                        '1.5.1', SOURCES)
        self.assertEqual([
            (v.label, v.group, v.reference, v.source) for v in variants
        ], [
            ('pika@1.5.1', 'pika', True, str(Path('base'))),
            ('pika@main', 'pika', False, str(Path('cand'))),
            ('pika-blocking@1.5.1', 'pika-blocking', True, str(Path('base'))),
            ('pika-blocking@main', 'pika-blocking', False, str(Path('cand'))),
        ])

    def test_a_baseline_refuses_a_client_without_a_pika_tree(self):
        with self.assertRaisesRegex(ValueError, 'py-amqp'):
            runner.plan_variants(['pika', 'py-amqp'], 'main', '1.5.1', SOURCES)

    def test_a_baseline_must_differ_from_the_candidate(self):
        with self.assertRaisesRegex(ValueError, 'same'):
            runner.plan_variants(['pika'], 'main', 'main', SOURCES)

    def test_default_rounds_let_every_variant_go_first_equally_often(self):
        self.assertEqual([runner.default_rounds(n) for n in (1, 2, 3, 4, 7)],
                         [10, 10, 12, 12, 14])

    def test_each_variant_goes_first_once_per_cycle(self):
        variants = runner.plan_variants(['pika', 'pika-blocking', 'aio-pika'],
                                        'wt', None, SOURCES)
        firsts = [runner.round_order(variants, r)[0].label for r in range(3)]
        self.assertEqual(sorted(firsts), sorted(v.label for v in variants))


class RunTests(unittest.TestCase):

    def test_a_workload_no_chosen_client_runs_is_skipped(self):
        variants = runner.plan_variants(['pika-asyncio'], 'wt', None, SOURCES)
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(
                runner, 'run_one', return_value={
                    'status': 'ok',
                    'msg_per_s': 1.0
                }):
            runs = Path(directory) / 'runs.jsonl'
            runner.run(variants, [
                workloads.WORKLOADS['publish-1KiB'],
                workloads.WORKLOADS['drain-1KiB']
            ], 2, workloads.Broker(), runs)
            lines = runs.read_text().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertTrue(all('drain-1KiB' in line for line in lines))


class MaterializeTests(unittest.TestCase):

    def test_a_directory_is_used_as_given(self):
        with contextlib.ExitStack() as stack:
            self.assertEqual(runner.materialize(str(runner.REPO_ROOT), stack),
                             runner.REPO_ROOT)

    def test_a_directory_without_pika_is_refused(self):
        with contextlib.ExitStack() as stack, self.assertRaisesRegex(
                ValueError, 'without'):
            runner.materialize(str(runner.REPO_ROOT / 'docs'), stack)

    def test_a_git_ref_is_extracted_and_removed_afterwards(self):
        with contextlib.ExitStack() as stack:
            directory = runner.materialize('HEAD', stack)
            self.assertTrue((directory / 'pika' / '__init__.py').is_file())
        self.assertFalse(directory.exists())

    def test_an_unknown_ref_is_refused(self):
        with contextlib.ExitStack() as stack, self.assertRaisesRegex(
                ValueError, 'git ref'):
            runner.materialize('no-such-ref-for-pika-benchmarks', stack)


def _runs(candidate=(110.0, 180.0, 104.0)):
    rows = []
    for round_number, (base,
                       cand) in enumerate(zip((100.0, 200.0) * 4, candidate)):
        for label, value, reference in (('pika@base', base, True),
                                        ('pika@cand', cand, False)):
            rows.append({
                'workload': 'publish-1KiB',
                'variant': label,
                'group': 'pika',
                'reference': reference,
                'round': round_number,
                'status': 'ok',
                'error': None,
                'msg_per_s': value,
            })
    rows.append({
        'workload': 'drain-1KiB',
        'variant': 'pika@cand',
        'group': 'pika',
        'reference': False,
        'round': 0,
        'status': 'failed',
        'error': 'delivery out of order',
        'msg_per_s': None,
    })
    return pd.DataFrame(rows)


META = {
    'title': 'base vs cand',
    'started': '2026-01-01T00:00:00+00:00',
    'python': '3.14.0',
    'platform': 'Linux',
    'rounds': 3,
    'variants': ['pika@base', 'pika@cand'],
    'sources': {
        'base': 'abc1234',
        'cand': 'def5678'
    },
}

THROUGHPUT, CPU = report.METRICS[0], report.METRICS[1]

#: Six rounds against a base of 100, 200, 100, 200, 100, 200: every round faster, by a median of 7.5%.
IMPROVED = (110.0, 220.0, 104.0, 210.0, 103.0, 230.0)


class ReportTests(unittest.TestCase):

    def test_a_change_that_is_not_significant_is_a_tilde(self):
        table = report.metric_table(_runs(), THROUGHPUT, META['variants'])
        self.assertRegex(
            table, r'publish-1KiB\s*\|\s*100\s*\|\s*110\s*\|\s*~ '
            r'\(p=0\.\d{3} n=3\)\s*\|')

    def test_a_change_beyond_the_noise_is_marked_with_its_p_and_rounds(self):
        table = report.metric_table(_runs(IMPROVED), THROUGHPUT,
                                    META['variants'])
        self.assertIn('🟢 **+7.5%** (p=0.031 n=6)', table)

    def test_a_table_of_several_workloads_ends_with_their_geomean(self):
        runs = _runs(IMPROVED)
        other = runs[runs['workload'] == 'publish-1KiB'].assign(
            workload='drain-1KiB', msg_per_s=lambda f: f['msg_per_s'] * 4)
        table = report.metric_table(pd.concat([runs, other]), THROUGHPUT,
                                    META['variants'])
        last = table.splitlines()[-1]
        self.assertRegex(last, r'geomean\s*\|\s*300\s*\|\s*320\s*\|\s*\+7\.5%')

    def test_the_geomean_leaves_out_a_workload_one_variant_did_not_run(self):
        runs = _runs(IMPROVED)
        only_base = runs[runs['variant'] == 'pika@base'].assign(
            workload='threaded-publish')
        table = report.metric_table(pd.concat([runs, only_base]), THROUGHPUT,
                                    META['variants'])
        self.assertNotIn('geomean', table)

    def test_the_machine_is_described_without_what_could_not_be_read(self):
        self.assertEqual(
            report.describe_machine({
                'cpu': 'Xeon',
                'cpus': 4,
                'governor': None,
                'turbo': 'off',
                'load': 0.5
            }), 'Xeon, 4 CPUs, turbo off, load 0.50 at start')
        self.assertIn('cpus', runner.machine())

    def test_a_change_whose_range_excludes_zero_is_better_or_worse_by_the_metric(
            self):
        change = report.paired_changes(_runs(IMPROVED), THROUGHPUT).iloc[0]
        self.assertEqual(report.verdict(change, THROUGHPUT), report.BETTER)
        self.assertEqual(report.verdict(change, CPU), report.WORSE)

    def test_the_signed_rank_test_is_exact_for_a_few_rounds(self):
        change = report.paired_changes(_runs(IMPROVED), THROUGHPUT).iloc[0]
        self.assertAlmostEqual(change.p, 2 / 2**6)

    def test_one_disagreeing_round_of_eight_can_still_be_beyond_the_noise(self):
        change = report.paired_changes(_runs((*IMPROVED, 108.0, 198.0)),
                                       THROUGHPUT).iloc[0]
        self.assertLess(change.p, report.ALPHA)
        self.assertEqual(report.verdict(change, THROUGHPUT), report.BETTER)

    def test_a_change_is_within_noise_with_too_few_rounds_or_too_small_a_move(
            self):
        three_rounds = report.paired_changes(_runs((110.0, 220.0, 104.0)),
                                             THROUGHPUT)
        one_percent = report.paired_changes(_runs((101.0, 202.0) * 3),
                                            THROUGHPUT)
        for changes in (three_rounds, one_percent):
            self.assertEqual(report.verdict(changes.iloc[0], THROUGHPUT),
                             report.SAME)

    def test_insights_warn_when_there_are_too_few_rounds(self):
        self.assertIn('Too few rounds', report.change_insights(_runs())[0])

    def test_a_metric_no_run_measured_has_no_table(self):
        self.assertIsNone(
            report.metric_table(_runs(), report.METRICS[2], META['variants']))

    def test_a_variant_without_a_reference_gets_no_change(self):
        runs = _runs()
        self.assertEqual(
            report.comparisons(runs[runs['variant'] != 'pika@base']), [])

    def test_insights_name_what_changed_beyond_the_noise(self):
        self.assertEqual(report.change_insights(_runs(IMPROVED)), [
            ('🟢 **Better**: pika@cand vs pika@base: '
             'publish-1KiB throughput (+7.5%, p=0.031)'),
            'Within noise: pika@cand vs pika@base: 0 of 1 comparisons',
        ])

    def test_insights_rank_three_or_more_clients(self):
        rows = [{
            'workload': 'drain-1KiB',
            'variant': client,
            'group': 'clients',
            'reference': client == 'pika',
            'round': 0,
            'status': 'ok',
            'msg_per_s': rate,
        } for client, rate in (('pika', 300.0), ('aio-pika', 100.0), ('py-amqp',
                                                                      200.0))]
        self.assertEqual(
            report.ranking_insights(pd.DataFrame(rows)),
            [('Ranking: drain-1KiB throughput: best pika (300 msg/s), '
              'worst aio-pika (100 msg/s), 3.0x apart')])

    def test_markdown_puts_insights_first_and_lists_failed_runs(self):
        markdown = report.render(_runs(), META)
        self.assertLess(markdown.index('### Insights'),
                        markdown.index('### Throughput'))
        self.assertIn('- 🔴 *Failed*: 1 runs failed', markdown)
        self.assertIn('### Failed runs (1)', markdown)
        self.assertNotIn('| drain-1KiB', markdown.split('### Failed')[0])

    def test_a_session_without_failures_has_no_error_column_and_no_failed_section(
            self):
        runs = _runs().query('status == "ok"').drop(columns='error')
        self.assertNotIn('Failed', report.render(runs, META))


class ConsoleTests(unittest.TestCase):

    def test_better_prints_in_green_and_worse_in_red(self):
        out = io.StringIO()
        Console(file=out, force_terminal=True, width=200,
                theme=cli.THEME).print(
                    Markdown(report.render(_runs(IMPROVED), META)))
        text = out.getvalue()
        self.assertRegex(text, r'\x1b\[1;32m\+7\.5%')
        self.assertRegex(text, r'\x1b\[1;31mFailed')
        self.assertNotIn('**', text)


class CommandLineTests(unittest.TestCase):

    def test_a_malformed_count_is_refused(self):
        for item in ('drain-1KiB', 'nope=5', 'drain-1KiB=0'):
            with self.subTest(item=item), self.assertRaises(SystemExit):
                cli.main(['run', '--count', item])

    def test_list_names_every_workload_and_client(self):
        catalogue = cli.catalogue()
        for name in [*workloads.WORKLOADS, *CLIENTS]:
            self.assertIn(f'| {name} ', catalogue)

    def test_report_prints_the_markdown_of_each_session(self):
        out = io.StringIO()
        loaded = mock.patch.object(report, 'load', return_value=(_runs(), META))
        with loaded, contextlib.redirect_stdout(out):
            self.assertEqual(cli.main(['report', '--markdown', 'a', 'b']), 0)
        self.assertEqual(out.getvalue().count('## base vs cand'), 2)

    def test_every_workload_kind_is_implemented_by_its_clients(self):
        import importlib

        for client in CLIENTS.values():
            if client.pika:
                module = importlib.import_module(client.module)
                for kind in client.kinds:
                    self.assertTrue(
                        callable(getattr(module, kind.replace('-', '_'))),
                        (client.name, kind))

    def test_every_workload_splits_evenly_across_its_threads(self):
        for workload in workloads.WORKLOADS.values():
            self.assertEqual(workload.count % workload.threads, 0,
                             workload.name)
