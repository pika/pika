"""
The release, as a command per step.

`release.py <operation>` is the only entry point for cutting a release, so there is one place to look
up what the release can do. The decisions live in modules beside it, each with unit tests, because a
version becomes a PyPI release and a documentation directory that nobody can take back:
`release_version.py` owns the version arithmetic and what a pushed tag means, and `tag_release.py`
owns the preconditions for tagging.

The flow, which is also the order these operations run in:

    release.py bump --bump minor --prerelease-tag a1   # branch, write, commit
    release.py changelog                              # the HISTORY.md entry
    release.py pr                                     # push, open the PR
    #                                                 # ... review and merge ...
    release.py check                                  # changes nothing
    release.py tag --push                             # this publishes

`bump` comes first because `changelog` commits, and it cannot commit to `main`.

Each step stops rather than chaining into the next. Merging is not automated: the whole
point of releasing from a tag is that the tagged commit is one a human approved and `tests-passed`
has seen, and a script that merged its own pull request would hand that back.

`--` forwards the rest of the arguments to the tool an operation drives, so `pr` can take any flag
`gh pr create` accepts without this file growing a passthrough for each one:

    release.py pr -- --draft --reviewer michaelklishin

Every operation that changes something takes `--dry-run`, which prints the git, `gh` and file
changes it would make and makes none of them. `compute`, `classify` and `check` have no such flag
because they only read.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import re
import subprocess
import sys
import tempfile

_HERE = pathlib.Path(__file__).resolve().parent
_ROOT = _HERE.parent

if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import changelog  # noqa: E402
import release_version  # noqa: E402
import tag_release  # noqa: E402

CheckFailed = tag_release.CheckFailed

#: Release branches have been named this since 1.3.0: `pika-1.4.2`, `pika-1.4.1`.
#: Reused rather than invented, so the history reads consistently.
BRANCH = 'pika-{version}'

#: And bump commits have been subjects of this form over the same span.
COMMIT_SUBJECT = 'pika {version}'

#: Version entries in `HISTORY.md`. Matched as a literal rather than by parsing
#: headings, because the upgrade notes contain fenced code blocks whose contents
#: include lines starting with `#`.
HISTORY_ENTRY = '## ['

#: Everything below this heading is hand-written history for 1.3.0 and earlier
#: that the generator does not reproduce. `changelog` must never reach it.
HISTORY_FLOOR = '## Version History'

#: Applied by `pr` unless `--label` or `--assignee` names others. A version bump
#: is packaging work, and AGENTS.md asks for a label and an assignee.
DEFAULT_LABELS = ('A-packaging',)
DEFAULT_ASSIGNEES = ('lukebakken',)

#: The two files that declare the version, and how to find it in each.
VERSION_FILES = (
    (pathlib.Path('pyproject.toml'), 'PYPROJECT_VERSION'),
    (pathlib.Path('pika/__init__.py'), 'INIT_VERSION'),
)

#: The heading the upgrade notes live under, in both files that carry them.
#: The comparison anchors here rather than on the first `### ` so the paragraph
#: introducing the sections is compared too.
UPGRADE_HEADING = '## Upgrading'

#: Prepended to the generated release notes. Paired with the `## Upgrading`
#: section in `HISTORY.md`; `check` verifies the two still agree.
PREAMBLE = pathlib.Path('.github/release-notes-preamble.md')


def run(command: tuple[str, ...], dry_run: bool = False) -> str:
    """
    Run *command* in the repository root, or print it under `--dry-run`.

    :param command: The argument vector.
    :param dry_run: Print rather than run.
    :returns: Captured stdout, or the empty string under `--dry-run`.
    :raises CheckFailed: if the command fails.
    """
    if dry_run:
        print('  would run: ' + ' '.join(command))
        return ''
    result = subprocess.run(command,
                            cwd=_ROOT,
                            capture_output=True,
                            text=True,
                            check=False)
    if result.returncode != 0:
        raise CheckFailed(f'{" ".join(command[:3])} failed: '
                          f'{result.stderr.strip() or result.stdout.strip()}')
    return result.stdout.strip()


def resolve_version(args: argparse.Namespace) -> str:
    """
    Return the version an operation should act on.

    Either stated outright with `--version`, or computed from a bump the way the
    old workflow did it. Computing is the default path for `bump`, because
    picking the next version in a pre-release cycle is the step that used to be
    got wrong: every value except `none` increments the base version.

    :param args: Parsed arguments, with `version`, `bump` and `prerelease_tag`.
    :returns: The version to act on.
    :raises CheckFailed: if the arguments do not name one.
    """
    if args.version and args.bump:
        raise CheckFailed('--version and --bump are alternatives; pass one')
    if args.version:
        return str(args.version)
    if not args.bump:
        raise CheckFailed('pass --version, or --bump to compute one')

    current = tag_release.version_in(pathlib.Path('pyproject.toml'),
                                     tag_release.PYPROJECT_VERSION, _ROOT)
    mode = 'prerelease' if args.prerelease_tag else 'release'
    try:
        return release_version.compute(current,
                                       args.bump,
                                       mode,
                                       prerelease_tag=args.prerelease_tag)
    except ValueError as exc:
        raise CheckFailed(str(exc)) from exc


def write_version(version: str, dry_run: bool = False) -> None:
    """
    Write *version* into both files that declare it.

    :param version: The version to write.
    :param dry_run: Report rather than write.
    """
    edits = (
        (pathlib.Path('pyproject.toml'), tag_release.PYPROJECT_VERSION,
         f'version = "{version}"'),
        (pathlib.Path('pika/__init__.py'), tag_release.INIT_VERSION,
         f"__version__ = '{version}'"),
    )
    for path, pattern, replacement in edits:
        target = _ROOT / path
        with target.open(encoding='utf-8', newline='') as handle:
            body = handle.read()
        updated, count = pattern.subn(replacement, body, count=1)
        if count != 1:
            raise CheckFailed(f'{path} does not declare a version to replace')
        if dry_run:
            print(f'  would write {path}: {replacement}')
            continue
        with target.open('w', encoding='utf-8', newline='') as handle:
            handle.write(updated)
        print(f'  {path}: {replacement}')


def current_branch() -> str:
    """
    Return the branch currently checked out.

    :returns: The branch name.
    """
    return tag_release.git('rev-parse', '--abbrev-ref', 'HEAD')


def require_clean_main() -> None:
    """
    Refuse unless `main` is checked out, clean, and level with the remote.

    :raises CheckFailed: on the first condition that does not hold.
    """
    branch = current_branch()
    if branch != tag_release.RELEASE_BRANCH:
        raise CheckFailed(f'on branch {branch!r}, not '
                          f'{tag_release.RELEASE_BRANCH!r}')
    dirty = tag_release.git('status', '--porcelain')
    if dirty:
        raise CheckFailed('working tree is not clean:\n' + dirty)
    tag_release.git(
        'fetch', '--quiet', 'origin',
        f'+refs/heads/{tag_release.RELEASE_BRANCH}:'
        f'refs/remotes/origin/{tag_release.RELEASE_BRANCH}')
    head = tag_release.git('rev-parse', 'HEAD')
    remote = tag_release.git('rev-parse',
                             f'origin/{tag_release.RELEASE_BRANCH}')
    if head != remote:
        raise CheckFailed(
            f'HEAD is {head[:12]} but origin/{tag_release.RELEASE_BRANCH} is '
            f'{remote[:12]}; pull first')


def notes_agree() -> str:
    """
    Report whether the upgrade notes still match between their two homes.

    The two are a pair: `HISTORY.md` renders on the documentation site and the preamble is prepended
    to the GitHub release notes. They drifted by hand twice while being written, which is why this is
    checked rather than trusted.

    Agreement means the preamble *starts with* what `HISTORY.md` says, not that the two are equal.
    The preamble is allowed to add release-notes-only material after the shared sections, and does:
    it ends by pointing at the changelog, which would be self-referential in the changelog itself.

    An absent or empty preamble agrees vacuously, because `release.yaml` treats both as "generated
    notes only" and RELEASE.md tells you to delete the file when a release needs no guidance.

    :returns: The empty string when they agree, else what differs.
    """
    preamble_path = _ROOT / PREAMBLE
    if not preamble_path.is_file():
        return ''
    published_text = preamble_path.read_text(encoding='utf-8')
    if not published_text.strip():
        return ''
    history_text = (_ROOT / 'HISTORY.md').read_text(encoding='utf-8')

    def region(text: str) -> list[str] | None:
        """
        Return the upgrade notes in *text* as lines, or None if absent.

        Anchored on the `## Upgrading` heading rather than the first `### ` so the introductory
        paragraph under it is compared too; anchoring deeper let a reworded intro pass. `find`
        returning -1 is checked rather than used as a slice bound, which silently produced an empty
        region and an unconditional pass.
        """
        start = text.find(UPGRADE_HEADING)
        if start < 0:
            return None
        # Any `## ` heading, not the next `## [` version entry: RELEASE.md
        # keeps the previous `## Upgrading` section between them.
        rest = text[start + len(UPGRADE_HEADING):]
        offset, fence = None, False
        for match in re.finditer(r'^(```|~~~|## )', rest, re.MULTILINE):
            if match.group(1) in ('```', '~~~'):
                fence = not fence
                continue
            if not fence:
                offset = match.start()
                break
        end = (len(text) if offset is None else start + len(UPGRADE_HEADING) +
               offset)
        return text[start:end].strip().splitlines()

    shared = region(history_text)
    published = region(published_text)
    if shared is None:
        return f'HISTORY.md has no {UPGRADE_HEADING!r} section to compare'
    if published is None:
        return f'{PREAMBLE} has no {UPGRADE_HEADING!r} section to compare'

    # Compared as lines, not with `startswith` on the raw text: `splitlines`
    # collapses CRLF where `startswith` does not, which reported a drift that was
    # only a line ending and printed a negative count for it.
    if published[:len(shared)] == shared:
        return ''
    for number, (one, two) in enumerate(zip(shared, published), start=1):
        if one != two:
            # Windowed on the first differing character rather than truncated at
            # a fixed width, or a difference past the cut prints two lines that
            # look identical.
            column = next((at for at, (left, right) in enumerate(zip(one, two))
                           if left != right), min(len(one), len(two)))
            start = max(column - 24, 0)
            return (f'they diverge at line {number}, column {column + 1} of '
                    f'the notes:\n'
                    f'    HISTORY.md: ...{one[start:column + 48]}\n'
                    f'    {PREAMBLE}: ...{two[start:column + 48]}')
    return (f'{PREAMBLE} stops after {len(published)} lines, {len(shared)} '
            f'expected; the notes are truncated rather than reworded')


def notes_version_problem(version: str) -> str:
    """
    Report whether the preamble's notes are for *version*, rather than left from the last release.

    After a release both files still hold that release's notes, and `notes_agree` passes them, so
    without this check the next release would prepend the previous one's notes (#1927). A heading
    may name the version or its base version, so `## Upgrading to 1.6.0` also serves 1.6.0b1. An
    absent or empty preamble passes, as in `notes_agree`.

    :param version: The version about to be released.
    :returns: The empty string when the notes are for *version*, else the problem.
    """
    preamble_path = _ROOT / PREAMBLE
    if not preamble_path.is_file():
        return ''
    text = preamble_path.read_text(encoding='utf-8')
    if not text.strip():
        return ''
    try:
        expected = release_version.Version(version).base_version
    except release_version.InvalidVersion:
        # `readiness` already reports the unparseable version through `classify`.
        return ''
    named = re.findall(rf'^{UPGRADE_HEADING} to (\S+)\s*$', text, re.MULTILINE)
    # Every heading, not the first: an old section kept below the new one would publish too.
    stale = [heading for heading in named if heading not in (version, expected)]
    if named and not stale:
        return ''
    found = (f'the notes for {", ".join(stale)}'
             if stale else f'no {UPGRADE_HEADING!r} to X.Y.Z heading')
    return (
        f'{PREAMBLE} has {found}, not for {expected}; update it, or delete it if '
        f'{version} needs no upgrade notes')


def refuse_backwards(version: str) -> None:
    """
    Refuse a version that does not move past what has already been published.

    `compute` only refuses a version equal to the current one, which is not the same thing. On
    `main` at 1.4.0 the documented `--bump none --prerelease-tag b1` yields `1.4.0b1`, which sorts
    below both 1.4.0 and the published 1.4.4, and every other guard passes it: `classify` calls it a
    pre-release, and PyPI has no such version to collide with. It would publish a pre-release of a
    version that shipped a year ago.

    :param version: The version about to be tagged or published.
    :raises CheckFailed: if *version* does not sort above the newest release.
    """
    newest = previous_release()
    if release_version.Version(version) <= release_version.Version(newest):
        raise CheckFailed(
            f'{version} does not move past {newest}, the newest released '
            f'version. A release has to go forwards: pick a bump that advances '
            f'past it')


def reachable_release(below: str | None = None) -> str:
    """
    Return the newest released tag reachable from HEAD.

    The range a changelog covers is "what is new on this branch", and reachability is that question,
    so the ancestry of HEAD is right here. It is wrong for "what is the newest released version",
    which `previous_release` answers by PEP 440 order, because 1.4.1 through 1.4.4 were cut from
    `1.4.x` and are not ancestors of `main`. Confusing the two produces either a changelog that
    repeats three released versions or a release that goes backwards.

    Not `git describe --tags --abbrev=0`; docs/internal/release.md records why. Instead: take every
    tag that is an ancestor of HEAD, keep the ones this scheme publishes, and pick the newest by
    version order. Tags are fetched first, for the reason `previous_release` gives.

    :param below: Consider only versions below this one, so HEAD's own tag is not its own start.
    :returns: The newest releasable tag reachable from HEAD.
    :raises CheckFailed: if there is none.
    """
    tag_release.git('fetch', '--quiet', '--tags', 'origin', check=False)
    reachable = tag_release.git('tag', '--list', '--merged', 'HEAD')
    released = []
    for line in reachable.splitlines():
        name = line.strip()
        if not name:
            continue
        try:
            implied = release_version.classify(name)
        except ValueError:
            # Tags from before this scheme: `v0.9a`, `wip-1617-core-2p0`.
            continue
        # Final releases only: a pre-release is part of the release being
        # prepared, not a boundary before it. See docs/internal/release.md.
        if implied['mode'] != 'release':
            continue
        if below is not None and (release_version.Version(name)
                                  >= release_version.Version(below)):
            continue
        released.append(name)
    if not released:
        raise CheckFailed('no released tag is an ancestor of HEAD to generate '
                          'a changelog since; pass --since-tag')
    return max(released, key=release_version.Version)


def previous_release() -> str:
    """
    Return the newest released version, by version order rather than reachability.

    `git describe --tags --abbrev=0` is the obvious answer and the wrong one. It
    reports the newest tag *reachable from HEAD*, and pika's patch releases are
    cut from maintenance branches: 1.4.1 through 1.4.4 came off `1.4.x`, so none
    of them is an ancestor of `main` and `describe` answers 1.4.0 there.
    Generating a changelog since 1.4.0 would re-list everything already written
    up for 1.4.1, 1.4.2 and 1.4.3.

    The same confusion, in the other direction, made `git tag --contains` claim
    a change was unreleased when 1.4.4 had shipped it.

    :returns: The newest tag this scheme would publish, by PEP 440 order.
    :raises CheckFailed: if the repository has no such tag.
    """
    # Tags are fetched explicitly: both fetch sites name a `main` refspec, which
    # does not bring tags, so a fresh or `--no-tags` clone would compare against
    # whatever happened to be local.
    tag_release.git('fetch', '--quiet', '--tags', 'origin', check=False)
    released = []
    for line in tag_release.git('tag', '--list').splitlines():
        name = line.strip()
        if not name:
            continue
        try:
            release_version.classify(name)
        except ValueError:
            # Tags from before this scheme, such as `v0.9.5`.
            continue
        released.append(name)
    if not released:
        raise CheckFailed('no released tag to generate a changelog since; '
                          'pass --since-tag')
    return max(released, key=release_version.Version)


def cmd_compute(args: argparse.Namespace) -> int:
    """
    Print the version a bump would produce.

    Serves two callers, which is why it takes more than `bump` needs. A human runs it to pick the
    next version and lets `--current` and `--mode` default. `release.yaml` runs it on the dispatch
    path and passes all three, because `test` keys a throwaway `.devN` on the workflow run number.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    if args.version:
        raise CheckFailed(
            'compute derives a version; pass --current to say what to derive '
            'it from, not --version')
    current = args.current or tag_release.version_in(
        pathlib.Path('pyproject.toml'), tag_release.PYPROJECT_VERSION, _ROOT)
    mode = args.mode or ('prerelease' if args.prerelease_tag else 'release')
    if not args.bump:
        raise CheckFailed('compute needs --bump')
    try:
        print(
            release_version.compute(current,
                                    args.bump,
                                    mode,
                                    prerelease_tag=args.prerelease_tag,
                                    run_number=args.run_number))
    except ValueError as exc:
        raise CheckFailed(str(exc)) from exc
    return 0


def cmd_classify(args: argparse.Namespace) -> int:
    """
    Print what a pushed tag implies, as `$GITHUB_OUTPUT` lines.

    `release.yaml` appends its output directly, as it does `notes-start`'s, so every line is a bare
    `key=value` and a failure prints nothing to stdout.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    try:
        implied = release_version.classify(args.tag)
    except ValueError as exc:
        raise CheckFailed(str(exc)) from exc
    for key, value in implied.items():
        print(f'{key}={value}')
    return 0


def cmd_notes_start(args: argparse.Namespace) -> int:
    """
    Print where a pushed tag's GitHub release notes start, as a `$GITHUB_OUTPUT` line.

    A final release starts from the newest final release reachable from the tag, the same start its
    `HISTORY.md` entry has. A pre-release prints an empty value, which leaves the start to GitHub:
    the previous tag.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    try:
        implied = release_version.classify(args.tag)
    except ValueError as exc:
        raise CheckFailed(str(exc)) from exc
    start = (reachable_release(
        below=implied['version']) if implied['mode'] == 'release' else '')
    print(f'notes_start={start}')
    return 0


def cmd_bump(args: argparse.Namespace) -> int:
    """
    Branch, write the version into both files, and commit.

    Local and reversible, which is why it is a separate operation from `pr`: nothing leaves the
    machine until you ask it to.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    version = resolve_version(args)
    tag_release.check_releasable(version)
    refuse_backwards(version)
    require_clean_main()

    # Before the branch exists, so a file that does not declare a version fails
    # with nothing created. `write_version` would otherwise raise after
    # `checkout -b`, leaving a branch behind for the next run to refuse.
    for path, attribute in VERSION_FILES:
        tag_release.version_in(path, getattr(tag_release, attribute), _ROOT)

    branch = args.branch or BRANCH.format(version=version)
    if tag_release.git('branch', '--list', branch):
        raise CheckFailed(f'branch {branch} already exists; delete it with '
                          f'`git branch -D {branch}` if it is stale')
    if tag_release.git('tag', '--list', version):
        raise CheckFailed(f'tag {version} already exists, so {version} has '
                          f'been cut before')

    print(f'bumping to {version} on {branch}')
    run(('git', 'checkout', '-b', branch), args.dry_run)
    # Unwound on failure: the commit can still fail after the branch exists,
    # and this operation is documented as reversible.
    try:
        write_version(version, args.dry_run)
        run(('git', 'add', 'pyproject.toml', 'pika/__init__.py'), args.dry_run)
        run(('git', 'commit', '--message',
             COMMIT_SUBJECT.format(version=version)), args.dry_run)
    except (CheckFailed, OSError):
        if not args.dry_run:
            run(('git', 'checkout', '--force', tag_release.RELEASE_BRANCH))
            run(('git', 'branch', '--delete', '--force', branch))
        raise
    if not args.dry_run:
        print('committed. `release.py pr` opens the pull request')
    return 0


def cmd_pr(args: argparse.Namespace) -> int:
    """
    Push the release branch and open its pull request.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    branch = current_branch()
    if branch == tag_release.RELEASE_BRANCH:
        raise CheckFailed(f'on {tag_release.RELEASE_BRANCH}; run '
                          f'`release.py bump` first')
    # `--abbrev-ref HEAD` answers the literal `HEAD` when detached, which is
    # not `main` and so passes the test above.
    if branch == 'HEAD':
        raise CheckFailed('HEAD is detached; check out the release branch')
    dirty = tag_release.git('status', '--porcelain')
    if dirty:
        raise CheckFailed('working tree is not clean:\n' + dirty)

    version = tag_release.version_in(pathlib.Path('pyproject.toml'),
                                     tag_release.PYPROJECT_VERSION, _ROOT)
    # A pre-release belongs to the milestone of the version it leads to, so
    # 1.5.0a1 is milestone 1.5.0. `--milestone ''` opts out, for a release whose
    # milestone does not exist yet.
    major, minor, patch = release_version.base_of(version)
    milestone = (f'{major}.{minor}.{patch}'
                 if args.milestone is None else args.milestone)

    existing = ('' if args.dry_run else run(
        ('gh', 'pr', 'list', '--head', branch, '--state', 'open', '--json',
         'number', '--jq', '.[].number')))
    if existing:
        raise CheckFailed(f'pull request #{existing} is already open for '
                          f'{branch}')

    body = (f'Bumps the version to `{version}` so the release can be tagged.\n'
            f'\n'
            f'Merging this does not publish anything. Pushing the `{version}` '
            f'tag afterwards is what triggers `release.yaml`, which builds, '
            f'publishes to PyPI, creates the GitHub Release and deploys the '
            f'documentation. See RELEASE.md.\n'
            f'\n' + (f'Milestone: {milestone}\n' if milestone else ''))
    # A temporary file, not `_ROOT / '.git'`: `.git` is a regular file in a
    # linked worktree or a submodule, so writing under it raises
    # `NotADirectoryError`. Nothing cleaned the old path up either.
    print(f'opening the pull request for {version}')
    descriptor, name = tempfile.mkstemp(suffix='.md', prefix='pika-release-pr-')
    with os.fdopen(descriptor, 'w', encoding='utf-8') as handle:
        handle.write(body)
    body_file = pathlib.Path(name)

    run(('git', 'push', '--set-upstream', 'origin', branch), args.dry_run)
    create = [
        'gh',
        'pr',
        'create',
        '--base',
        tag_release.RELEASE_BRANCH,
        '--head',
        branch,
        '--title',
        COMMIT_SUBJECT.format(version=version),
        '--body-file',
        str(body_file),
    ]
    for label in (args.label if args.label is not None else DEFAULT_LABELS):
        create += ['--label', label]
    if milestone:
        create += ['--milestone', milestone]
    for assignee in (args.assignee
                     if args.assignee is not None else DEFAULT_ASSIGNEES):
        create += ['--assignee', assignee]
    # Passthrough first: both `gh` and the changelog generator take the last
    # occurrence of a repeated flag, so appending it would let a caller silently
    # retarget `--base` or rewrite `--title`.
    try:
        url = run(
            tuple(create[:3]) + tuple(args.passthrough) + tuple(create[3:]),
            args.dry_run)
    finally:
        # Not `unlink(missing_ok=True)`: that keyword is 3.8+, and
        # `requires-python` is 3.7, which the test matrix still covers.
        try:
            body_file.unlink()
        except OSError:
            pass
    if url:
        print(f'  {url}')
        print('  review and merge it, then `release.py tag --push`')
    return 0


def cmd_tag(args: argparse.Namespace) -> int:
    """
    Create the signed release tag, and optionally push it.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    version = tag_release.version_in(pathlib.Path('pyproject.toml'),
                                     tag_release.PYPROJECT_VERSION, _ROOT)
    if args.version and args.version != version:
        raise CheckFailed(f'--version is {args.version} but pyproject.toml '
                          f'says {version}')

    implied = tag_release.check(version,
                                verify_pypi=not args.no_verify_pypi,
                                root=_ROOT)
    # `tag_release.check` covers the repository and PyPI; these cover the
    # documents. `verify_pypi=False` because `check` has already asked.
    problems = readiness(version, verify_pypi=False)
    if problems and not args.skip_readiness:
        raise CheckFailed('not ready to release:\n' +
                          '\n'.join(f'  {problem}' for problem in problems) +
                          '\n  pass --skip-readiness to tag anyway')
    key = tag_release.signing_key(args.sign_key)
    command = tag_release.tag_command(version, key)

    print(f'pika {version} is a {implied["mode"]}')
    print(f'  docs version {implied["docs_version"]!r}, '
          f'aliases {implied["docs_aliases"]!r}, '
          f'site default {implied["docs_set_default"]}')
    print(f'  commit {tag_release.git("rev-parse", "--short", "HEAD")} on '
          f'{tag_release.RELEASE_BRANCH}')

    run(command, args.dry_run)
    if args.dry_run:
        if not args.push:
            print('  would stop here; pass --push to publish')
        else:
            print(f'  would run: git push origin {version}')
        return 0

    # Verified rather than suggested: an unsigned tag is only discoverable
    # after the fact.
    # Removed again if it cannot be verified; see docs/internal/release.md.
    try:
        if tag_release.git('cat-file', '-t', version) != 'tag':
            raise CheckFailed(f'{version} is not an annotated tag')
        run(('git', 'tag', '--verify', version))
    except CheckFailed:
        run(('git', 'tag', '--delete', version))
        raise
    print(f'created {version}, annotated and signature verified')
    if not args.push:
        print(f'not pushed. `git push origin {version}` publishes it')
        return 0
    # `--no-follow-tags` and an explicit refspec, because either alone pushes
    # sibling tags and GitHub then fires no event at all. See
    # docs/internal/release.md.
    run(('git', 'push', '--no-follow-tags', 'origin',
         f'refs/tags/{version}:refs/tags/{version}'))
    print(f'pushed {version}; release.yaml is now running')
    return 0


def cmd_changelog(args: argparse.Namespace) -> int:
    """
    Generate the `HISTORY.md` entry for a version and prepend it.

    Only the new entry is generated, with `--since-tag`, and it is inserted above the newest
    existing one. Regenerating the whole file would reach the hand-written history below `## Version
    History`, which the generator does not reproduce.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    # Read, not computed. `bump` has already written the release version into
    # the files, so a `--bump` here would compound off it and generate an entry
    # for a version this branch is not releasing.
    version = tag_release.version_in(pathlib.Path('pyproject.toml'),
                                     tag_release.PYPROJECT_VERSION, _ROOT)
    if args.version and args.version != version:
        raise CheckFailed(f'--version is {args.version} but pyproject.toml '
                          f'says {version}; run `release.py bump` first')
    tag_release.check_releasable(version)

    branch = current_branch()
    if branch == tag_release.RELEASE_BRANCH:
        raise CheckFailed(
            f'on {tag_release.RELEASE_BRANCH}, which this would have to commit '
            f'to. Run `release.py bump` first and generate the entry on the '
            f'release branch, so it lands in the same pull request')
    # The same two guards `cmd_pr` carries, for the same reasons: a commit on a
    # detached HEAD is orphaned by the next checkout, and anything already
    # modified would be swept into the changelog commit.
    if branch == 'HEAD':
        raise CheckFailed('HEAD is detached; check out the release branch')
    dirty = tag_release.git('status', '--porcelain')
    if dirty:
        raise CheckFailed('working tree is not clean:\n' + dirty)

    history = _ROOT / 'HISTORY.md'
    with history.open(encoding='utf-8', newline='') as handle:
        body = handle.read()

    anchor = body.find(HISTORY_ENTRY)
    if anchor < 0:
        raise CheckFailed(f'HISTORY.md has no {HISTORY_ENTRY!r} entry to '
                          f'insert above')
    if anchor > body.find(HISTORY_FLOOR) >= 0:
        raise CheckFailed(f'the newest entry is below {HISTORY_FLOOR!r}, '
                          f'which this will not edit')
    if f'{HISTORY_ENTRY}{version}]' in body:
        raise CheckFailed(f'HISTORY.md already has an entry for {version}')

    # A pre-release gets no entry. The milestone belongs to the version it leads
    # to, so 1.5.0a1 and 1.5.0 would draw the same content and the file would
    # carry it twice.
    implied = tag_release.check_releasable(version)
    major, minor, patch = release_version.base_of(version)
    milestone = f'{major}.{minor}.{patch}'
    if implied['mode'] == 'prerelease' and not args.force:
        raise CheckFailed(
            f'{version} is a pre-release, and milestone {milestone} belongs to '
            f'{milestone} itself. Generate the entry when you cut {milestone}, '
            f'or pass --force to write one anyway')

    since = args.since_tag or reachable_release()
    print(f'collecting milestone {milestone}, cross-checked against '
          f'{since}..HEAD')

    # Both runners injected: the defaults use the process's working directory,
    # and routing `gh` through `run` keeps one place talking to the network.
    issues, pulls, report = changelog.collect(milestone,
                                              since,
                                              until='HEAD',
                                              git=tag_release.git,
                                              gh=lambda *command: run(
                                                  ('gh', *command)))

    if not issues and not pulls:
        raise CheckFailed(
            f'milestone {milestone} carries nothing closed, so the entry would '
            f'be a heading and a link. Check the milestone exists and has '
            f'closed items')

    # Four concerns, reported apart, because conflating them gave dangerous
    # advice: telling the operator to milestone #1596 onto 1.5.0 would move work
    # that shipped in 1.4.1.
    if report['none']:
        print(f'  {len(report["none"])} merged pull requests carry no '
              f'milestone. They are NOT in this entry; milestone them to '
              f'{milestone} and re-run:')
        for number in report['none']:
            print(f'    #{number}')
    if report['elsewhere']:
        print(
            f'  {len(report["elsewhere"])} merged in this range carry another '
            f'milestone. Check them, but do not move a milestone that has '
            f'already shipped:')
        for number, named in report['elsewhere']:
            print(f'    #{number} -> {named}')
    if report['stale']:
        print(f'  {len(report["stale"])} in milestone {milestone} finished '
              f'before {since}, so they shipped earlier and the milestone is '
              f'probably wrong:')
        for number, when in report['stale']:
            print(f'    #{number} finished {when}')
    if report['unplanned']:
        print(f'  {len(report["unplanned"])} in milestone {milestone} were '
              f'closed as not planned or duplicate, so they did not ship and '
              f'are NOT in this entry. Drop the milestone or re-open them:')
        for number in report['unplanned']:
            print(f'    #{number}')

    entry = changelog.render(version, since, issues, pulls)

    if args.dry_run:
        print(entry)
        print(f'  dry run: {len(entry.splitlines())} lines, not written')
        return 0

    # `newline=''` on both halves, via `open`: the `read_text`/`write_text`
    # parameters are 3.10 and 3.13 and the floor is 3.7. Without it, editing one
    # line rewrites the file as CRLF on Windows.
    with history.open('w', encoding='utf-8', newline='') as handle:
        # One blank line, because `render` already ends in a newline and every
        # committed `## [` heading has a single blank line before it. The old
        # `\n\n` was correct only for the generator's `.strip()`ed output.
        handle.write(body[:anchor] + entry + '\n' + body[anchor:])
    print(f'  prepended {len(entry.splitlines())} lines to HISTORY.md')
    run(('git', 'add', 'HISTORY.md'))
    run(('git', 'commit', '--message', f'Add the {version} changelog entry'))
    print('  committed. Read it before opening the pull request; grouping '
          'follows labels, so an unlabelled item lands in the catch-all')
    return 0


def readiness(version: str, verify_pypi: bool = True) -> list[str]:
    """
    Return every reason *version* is not ready to release.

    Shared with `tag`, which used to check none of this: a release could be tagged and published
    with no changelog entry and a stale preamble, because those two checks lived only in `check`.

    :param version: The version about to be released.
    :returns: Problems, empty when there are none.
    """
    problems = []

    implied = None
    try:
        implied = release_version.classify(version)
    except ValueError as exc:
        problems.append(str(exc))

    try:
        refuse_backwards(version)
    except (CheckFailed, ValueError) as exc:
        # `ValueError` too: `packaging` raises `InvalidVersion` for an
        # unparseable version, which escaped and threw away the `classify`
        # problem collected just above it.
        problems.append(str(exc))

    # Both files, not just one: `tag_release.check` loops over the pair and the
    # friendlier copy here dropped half of it, so a wrong `pyproject.toml` was
    # reported only as a disagreement in `pika/__init__.py`.
    for path, attribute in VERSION_FILES:
        written = tag_release.version_in(path, getattr(tag_release, attribute),
                                         _ROOT)
        if written != version:
            problems.append(f'{path} says {written}, not {version}')

    # Only a final release needs an entry, since `changelog` refuses to write
    # one for a pre-release; see docs/internal/release.md.
    history = (_ROOT / 'HISTORY.md').read_text(encoding='utf-8')
    final = implied is not None and implied['mode'] == 'release'
    if final and f'{HISTORY_ENTRY}{version}]' not in history:
        problems.append(f'HISTORY.md has no entry for {version}; run '
                        f'`release.py changelog`')

    divergence = notes_agree()
    if divergence:
        problems.append(f'HISTORY.md and {PREAMBLE} are a pair, but '
                        f'{divergence}')
    stale = notes_version_problem(version)
    if stale:
        problems.append(stale)

    if verify_pypi and tag_release.on_pypi(version):
        problems.append(f'PyPI already has {version}')

    return problems


def cmd_check(args: argparse.Namespace) -> int:
    """
    Report on everything a release needs, changing nothing.

    :param args: Parsed arguments.
    :returns: Process exit status, nonzero if anything is wrong.
    """
    version = (args.version or tag_release.version_in(
        pathlib.Path('pyproject.toml'), tag_release.PYPROJECT_VERSION, _ROOT))
    problems = readiness(version, verify_pypi=not args.no_verify_pypi)
    if not problems:
        print(f'ready to release {version}')
        return 0
    for problem in problems:
        print(f'problem: {problem}')
    return 1


def cmd_verify(args: argparse.Namespace) -> int:
    """
    Refuse a pushed tag that must not publish, as `$GITHUB_OUTPUT` lines.

    The one operation `release.yaml` runs on the irreversible path, and machine-facing like
    `classify` and `notes-start`, so its output is bare `key=value` lines. It exists because the
    workflow previously carried its own shell copies of these checks, and the copies had drifted:
    they never asked whether the tag moved the version forwards.

    :param args: Parsed arguments.
    :returns: Process exit status.
    """
    implied = tag_release.verify_tag(args.tag,
                                     args.sha,
                                     verify_pypi=not args.no_verify_pypi,
                                     root=_ROOT)
    for key, value in implied.items():
        print(f'{key}={value}')
    return 0


def build_parser() -> argparse.ArgumentParser:
    """
    Return the argument parser for every operation.

    :returns: The parser.
    """
    parser = argparse.ArgumentParser(
        prog='release.py',
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='operation', required=True)

    def add(name, handler, help_text, version=True, dry_run=True):
        each = sub.add_parser(name, help=help_text)
        each.set_defaults(func=handler, dry_run=False, passthrough=())
        if version:
            each.add_argument('--version', default='')
            each.add_argument('--bump',
                              default='',
                              choices=('', *release_version.BUMPS))
            each.add_argument('--prerelease-tag',
                              default='',
                              dest='prerelease_tag')
        if dry_run:
            each.add_argument('--dry-run', action='store_true')
        return each

    compute = add('compute',
                  cmd_compute,
                  'print the version a bump would produce',
                  dry_run=False)
    compute.add_argument('--current', default='')
    compute.add_argument('--mode', default='')
    compute.add_argument('--run-number', default='', dest='run_number')

    classify = sub.add_parser('classify',
                              help='print what a pushed tag implies')
    classify.add_argument('--tag', required=True)
    classify.set_defaults(func=cmd_classify, dry_run=False, passthrough=())

    notes_start = sub.add_parser(
        'notes-start', help="print where a pushed tag's release notes start")
    notes_start.add_argument('--tag', required=True)
    notes_start.set_defaults(func=cmd_notes_start,
                             dry_run=False,
                             passthrough=())

    verify = sub.add_parser('verify',
                            help='refuse a pushed tag that must not publish')
    verify.add_argument('--tag', required=True)
    verify.add_argument('--sha', required=True)
    verify.add_argument('--no-verify-pypi',
                        action='store_true',
                        dest='no_verify_pypi')
    verify.set_defaults(func=cmd_verify, dry_run=False, passthrough=())

    bump = add('bump', cmd_bump, 'branch, write the version, and commit')
    bump.add_argument('--branch', default='')

    pr = add('pr',
             cmd_pr,
             'push the branch and open the pull request',
             version=False)
    # `default=None`, because `action='append'` appends to a default rather
    # than replacing it. `cmd_pr` applies the defaults instead.
    pr.add_argument('--label', action='append', default=None)
    pr.add_argument('--assignee', action='append', default=None)
    pr.add_argument('--milestone', default=None)

    # `version=False`: `tag` and `check` read the version from the files, so
    # accepting `--bump` and `--prerelease-tag` only let a maintainer paste the
    # flags from the `bump` step and have them silently ignored.
    tag = add('tag',
              cmd_tag,
              'create the signed tag, and maybe push it',
              version=False)
    tag.add_argument('--version', default='')
    tag.add_argument('--skip-readiness',
                     action='store_true',
                     dest='skip_readiness')
    tag.add_argument('--push', action='store_true')
    tag.add_argument('--sign-key', default='', dest='sign_key')
    tag.add_argument('--no-verify-pypi',
                     action='store_true',
                     dest='no_verify_pypi')

    # Not named `changelog`: that shadowed the module imported at the top.
    changelog_parser = add('changelog',
                           cmd_changelog,
                           'generate the HISTORY.md entry and prepend it',
                           version=False)
    changelog_parser.add_argument('--version', default='')
    changelog_parser.add_argument('--since-tag', default='', dest='since_tag')
    changelog_parser.add_argument('--force', action='store_true')

    check = add('check',
                cmd_check,
                'report on release readiness, change nothing',
                version=False,
                dry_run=False)
    check.add_argument('--version', default='')
    check.add_argument('--no-verify-pypi',
                       action='store_true',
                       dest='no_verify_pypi')

    return parser


def main(argv: list[str] | None = None) -> int:
    """
    Run one operation.

    :param argv: Argument list, defaulting to `sys.argv[1:]`.
    :returns: Process exit status.
    """
    argv = list(sys.argv[1:] if argv is None else argv)
    passthrough: list[str] = []
    if '--' in argv:
        split = argv.index('--')
        argv, passthrough = argv[:split], argv[split + 1:]

    args = build_parser().parse_args(argv)
    args.passthrough = tuple(passthrough)
    try:
        return int(args.func(args))
    except (CheckFailed, OSError, TypeError, ValueError) as exc:
        # Broad on purpose: a malformed version, a missing `HISTORY.md` and a
        # failing `gh` all want one clean line, which is why
        # `changelog.ChangelogError` derives from `OSError`.

        # `::error::` annotates the workflow run; locally it would be noise.
        prefix = '::error::' if os.environ.get('GITHUB_ACTIONS') else 'error: '
        print(f'{prefix}{exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
