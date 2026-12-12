"""
Analyse the runs of one or more sessions into tables and insights.

`render` writes it as Markdown, which `report.md` holds, GitHub shows, and rich prints in colour.

A table shows the median of every variant per workload. For every variant that has a reference, it
also shows the median of its per-round changes against that reference, with their interquartile
range. Pairing by round is what makes the change meaningful: both runs of a round share whatever the
broker and the machine were doing at the time.

A change counts as beyond the noise when the Wilcoxon signed-rank test on its per-round changes,
`scipy.stats.wilcoxon`, gives p below `ALPHA` and the median moved at least `MIN_CHANGE` percent.
The test is exact for these sample sizes, and below `MIN_ROUNDS_TO_CALL` rounds no outcome can reach
`ALPHA`. Each comparison is tested on its own, so among twenty comparisons of identical trees expect
about one false call.
"""

from __future__ import annotations

import dataclasses
import json
from typing import TYPE_CHECKING, Any

import pandas as pd
from scipy import stats

if TYPE_CHECKING:
    from pathlib import Path

ALPHA = 0.05
MIN_CHANGE = 2.0
#: The fewest rounds whose two-sided exact p-value, 2 / 2**rounds at best, can fall below ALPHA.
MIN_ROUNDS_TO_CALL = 6

BETTER = 'better'
WORSE = 'worse'
SAME = 'same'

#: How a verdict is marked, in a table cell and an insight.
MARKS = {BETTER: '🟢', WORSE: '🔴', SAME: ''}
#: Emphasis around a verdict: bold for better and italic for worse, which the terminal colours.
EMPHASIS = {BETTER: '**', WORSE: '*', SAME: ''}


@dataclasses.dataclass(frozen=True)
class Metric:
    """A column of `runs.jsonl` that gets a table."""

    column: str
    title: str
    short: str
    unit: str
    higher_is_better: bool
    format: str

    @property
    def heading(self) -> str:
        """Name the metric, its unit and which way is better."""
        better = 'higher' if self.higher_is_better else 'lower'
        return f'{self.title} ({self.unit}, {better} is better)'


METRICS = (
    Metric('msg_per_s', 'Throughput', 'throughput', 'msg/s', True, '{:,.0f}'),
    Metric('cpu_us_per_msg', 'CPU time per message, all threads',
           'CPU per message', 'us', False, '{:,.1f}'),
    Metric('p50_ms', 'Round-trip latency, median', 'median latency', 'ms',
           False, '{:,.3f}'),
    Metric('p99_ms', 'Round-trip latency, p99', 'p99 latency', 'ms', False,
           '{:,.3f}'),
    Metric('close_ms', 'Close under load', 'close time', 'ms', False,
           '{:,.0f}'),
    Metric('lag_p99_ms', 'Event-loop lag while draining, p99', 'p99 loop lag',
           'ms', False, '{:,.3f}'),
)

METRIC_BY_COLUMN = {metric.column: metric for metric in METRICS}


def load(directory: Path) -> tuple[pd.DataFrame, dict[str, Any]]:
    """
    Read a session's runs and metadata.

    :param directory: What `python -m benchmarks run` wrote
    """
    runs = pd.read_json(directory / 'runs.jsonl',
                        lines=True,
                        dtype={'error': str})
    meta = json.loads((directory / 'meta.json').read_text(encoding='utf-8'))
    return runs, meta


def comparisons(runs: pd.DataFrame) -> list[tuple[str, str]]:
    """
    List `(variant, reference)` pairs: every variant against the reference of its group.

    :param runs: Rows of `runs.jsonl`
    """
    rows = runs.drop_duplicates('variant').to_dict('records')
    references = {
        row['group']: row['variant'] for row in rows if row['reference']
    }
    return [(row['variant'], references[row['group']])
            for row in rows
            if not row['reference'] and row['group'] in references]


def measured(runs: pd.DataFrame, metric: Metric) -> pd.DataFrame:
    """
    Keep the successful runs that measured `metric`.

    :param runs: Rows of `runs.jsonl`
    :param metric: The column wanted
    """
    if metric.column not in runs:
        return runs.iloc[0:0].assign(**{metric.column: pd.Series(dtype=float)})
    return runs[(runs['status'] == 'ok') & runs[metric.column].notna()]


def paired_changes(runs: pd.DataFrame, metric: Metric) -> pd.DataFrame:
    """
    Summarise the per-round changes of every compared variant, in percent of its reference.

    Returns one row per workload and variant: the median `change`, the Wilcoxon signed-rank `p`
    value, and the number of `rounds` paired.

    :param runs: Rows of `runs.jsonl`
    :param metric: The column to compare
    """
    columns = ['workload', 'variant', 'reference', 'change', 'p', 'rounds']
    ok = measured(runs, metric)
    if ok.empty:
        return pd.DataFrame(columns=columns)
    paired = ok.pivot_table(index=['workload', 'round'],
                            columns='variant',
                            values=metric.column,
                            sort=False)
    frames = []
    for variant, reference in comparisons(runs):
        if variant in paired and reference in paired:
            change = ((paired[variant] / paired[reference] - 1) * 100).dropna()
            grouped = change.groupby(level='workload', sort=False)
            frames.append(
                pd.DataFrame({
                    'change': grouped.median(),
                    'p': grouped.apply(signed_rank_p),
                    'rounds': grouped.count(),
                }).reset_index().assign(variant=variant, reference=reference))
    if not frames:
        return pd.DataFrame(columns=columns)
    return pd.concat(frames, ignore_index=True)[columns]


def signed_rank_p(changes: pd.Series) -> float:
    """
    Return the two-sided Wilcoxon signed-rank p-value that the median change is zero.

    :param changes: Per-round changes, in percent
    """
    if len(changes) < 2 or not changes.any():
        return 1.0
    return float(stats.wilcoxon(changes).pvalue)


def verdict(change: Any, metric: Metric) -> str:
    """
    Call a change `BETTER` or `WORSE` when it is beyond the noise, and `SAME` otherwise.

    :param change: A row of `paired_changes`
    :param metric: Which way is better
    """
    if change.p >= ALPHA or abs(change.change) < MIN_CHANGE:
        return SAME
    return BETTER if (change.change > 0) == metric.higher_is_better else WORSE


def format_change(change: Any, metric: Metric) -> str:
    """
    Render a change as benchstat does: `~` when it is not significant, else its median, marked when
    beyond the noise.

    :param change: A row of `paired_changes`
    :param metric: Which way is better
    """
    stats_text = f'(p={change.p:.3f} n={change.rounds})'
    if change.p >= ALPHA:
        return f'~ {stats_text}'
    tone = verdict(change, metric)
    text = f'{EMPHASIS[tone]}{change.change:+.1f}%{EMPHASIS[tone]} {stats_text}'
    return f'{MARKS[tone]} {text}' if MARKS[tone] else text


def metric_table(runs: pd.DataFrame, metric: Metric,
                 variants: list[str]) -> str | None:
    """
    Render one metric's table, or return None when no run measured it.

    With more than one workload that every variant ran, a last `geomean` row gives the geometric
    mean of each column, as benchstat does, so one figure sums up how a variant moved across
    workloads.

    :param runs: Rows of `runs.jsonl`
    :param metric: The column to tabulate
    :param variants: Variant labels in the order to show them
    """
    ok = measured(runs, metric)
    if ok.empty:
        return None
    medians = ok.pivot_table(index='workload',
                             columns='variant',
                             values=metric.column,
                             aggfunc='median',
                             sort=False)
    medians = medians[[v for v in variants if v in medians]]
    table = medians.map(lambda value: ''
                        if pd.isna(value) else metric.format.format(value))
    changes = paired_changes(runs, metric)
    for change in changes.itertuples():
        table.loc[change.workload,
                  f'{change.variant} vs {change.reference}'] = (format_change(
                      change, metric))
    # Only workloads every variant ran, or the geomeans of different variants are not comparable.
    common = medians.dropna()
    if len(common) > 1:
        geomean = {
            variant: metric.format.format(stats.gmean(values))
            for variant, values in common.items()
        }
        changes = changes[changes['workload'].isin(common.index)]
        for column, group in changes.groupby(changes['variant'] + ' vs ' +
                                             changes['reference'],
                                             sort=False):
            ratio = stats.gmean(1 + group['change'] / 100)
            geomean[column] = f'{(ratio - 1) * 100:+.1f}%'
        table.loc['geomean'] = pd.Series(geomean)
    table.index.name = 'workload'
    return f'### {metric.heading}\n\n' + _markdown(
        table.fillna('').reset_index())


def change_insights(runs: pd.DataFrame) -> list[str]:
    """
    Say, per compared variant, what changed beyond the noise and how much did not.

    :param runs: Rows of `runs.jsonl`
    """
    changes = pd.concat([
        paired_changes(runs, metric).assign(metric=metric.column)
        for metric in METRICS
    ],
                        ignore_index=True)
    insights = []
    if not changes.empty and changes['rounds'].max() < MIN_ROUNDS_TO_CALL:
        insights.append(f'🟡 Too few rounds: {changes["rounds"].max()} '
                        'rounds cannot tell a change from noise; run '
                        f'{MIN_ROUNDS_TO_CALL} or more')
    for variant, reference in comparisons(runs):
        found: dict[str, list[str]] = {BETTER: [], WORSE: [], SAME: []}
        for change in changes[changes['variant'] == variant].itertuples():
            metric = METRIC_BY_COLUMN[str(change.metric)]
            found[verdict(change, metric)].append(
                f'{change.workload} {metric.short} '
                f'({change.change:+.1f}%, p={change.p:.3f})')
        insights.extend(
            f'{MARKS[tone]} {EMPHASIS[tone]}{tone.capitalize()}{EMPHASIS[tone]}: '
            f'{variant} vs {reference}: '
            f'{", ".join(found[tone])}'
            for tone in (BETTER, WORSE)
            if found[tone])
        insights.append(f'Within noise: {variant} vs {reference}: '
                        f'{len(found[SAME])} of '
                        f'{sum(map(len, found.values()))} comparisons')
    return insights


def ranking_insights(runs: pd.DataFrame) -> list[str]:
    """
    Name the best and worst variant per workload, for groups of three variants or more.

    :param runs: Rows of `runs.jsonl`
    """
    sizes = runs.drop_duplicates('variant').groupby('group')['variant'].count()
    insights = []
    for group in sizes[sizes > 2].index:
        in_group = runs[runs['group'] == group]
        for metric in (METRICS[0], METRICS[2]):
            medians = measured(in_group, metric).groupby(
                ['workload', 'variant'], sort=False)[metric.column].median()
            for workload, values in medians.groupby(level='workload',
                                                    sort=False):
                if len(values) < 2:
                    continue
                values = values.droplevel('workload').sort_values(
                    ascending=not metric.higher_is_better)
                best, worst = values.index[0], values.index[-1]
                ratio = max(values.iloc[0], values.iloc[-1]) / min(
                    values.iloc[0], values.iloc[-1])
                insights.append(
                    'Ranking: '
                    f'{workload} {metric.short}: best {best} '
                    f'({metric.format.format(values.iloc[0])} {metric.unit}), worst {worst} '
                    f'({metric.format.format(values.iloc[-1])} {metric.unit}), '
                    f'{ratio:.1f}x apart')
    return insights


def render(runs: pd.DataFrame, meta: dict[str, Any]) -> str:
    """
    Render the report of one session as Markdown.

    :param runs: Rows of `runs.jsonl`
    :param meta: What `meta.json` recorded
    """
    trees = ', '.join(
        f'`{label}` is {commit}' for label, commit in meta['sources'].items())
    failed = runs[runs['status'] != 'ok']
    insights = change_insights(runs) + ranking_insights(runs)
    if not failed.empty:
        insights.append(f'🔴 *Failed*: {len(failed)} runs failed; see '
                        '"Failed runs"')
    lines = [
        f'## {meta["title"]}',
        '',
        f'- Started {meta["started"]}, Python {meta["python"]} on {meta["platform"]}',
        f'- Trees: {trees}',
        *([f'- Machine: {describe_machine(meta["machine"])}']
          if meta.get('machine') else []),
        (f'- Rounds: {meta["rounds"]}. A cell is the median over rounds. A change is the median '
         'of the per-round changes against the reference, with the Wilcoxon signed-rank p over '
         f'n paired rounds; ~ means p is {ALPHA:g} or more, no detectable change. '
         f'{MARKS[BETTER]} and {MARKS[WORSE]} mark a significant change of at least '
         f'{MIN_CHANGE:g}%. The geomean row sums up a column across workloads.'
        ),
        '',
        '### Insights',
        '',
        *(f'- {insight}' for insight in insights),
    ]
    for metric in METRICS:
        table = metric_table(runs, metric, meta['variants'])
        if table:
            lines += ['', table]
    if not failed.empty:
        lines += [
            '', f'### Failed runs ({len(failed)})', '',
            _markdown(failed[['workload', 'variant', 'round', 'error']])
        ]
    return '\n'.join(lines) + '\n'


def describe_machine(machine: dict[str, Any]) -> str:
    """
    Describe what `runner.machine` recorded, leaving out what it could not read.

    :param machine: The `machine` entry of `meta.json`
    """
    parts = [
        machine.get('cpu'),
        machine.get('cpus') and f'{machine["cpus"]} CPUs',
        machine.get('governor') and f'governor {machine["governor"]}',
        machine.get('turbo') and f'turbo {machine["turbo"]}',
        machine.get('load') and f'load {machine["load"]:.2f} at start',
    ]
    return ', '.join(part for part in parts if part)


def _markdown(frame: pd.DataFrame) -> str:
    return frame.to_markdown(index=False,
                             colalign=['left'] + ['right'] *
                             (len(frame.columns) - 1),
                             disable_numparse=True)
