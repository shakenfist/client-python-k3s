# Agents Guide

## Project Overview

This is a plugin for
[sf-client](https://github.com/shakenfist/client-python), the command
line client for [Shaken Fist](https://github.com/shakenfist/shakenfist).
It adds a `k3s` command group which orchestrates
[k3s](https://k3s.io/) Kubernetes clusters on top of Shaken Fist
instances, including [MetalLB](https://metallb.io/) for load balancer
addresses and [Longhorn](https://longhorn.io/) for persistent storage.

## Quick Start

```bash
# Install in a venv alongside sf-client
pip install -e .

# The plugin registers via the shakenfist_client.plugin entry point
# group, so once installed the commands appear automatically:
sf-client k3s --help
```

Unit tests live in `shakenfist_client_k3s/tests/` and follow the
client-python pattern (testtools + stestr, external APIs mocked). Run
them with `tox -epy3`. Orchestration against a live Shaken Fist
cluster is exercised by the merge tier of CI, which deploys a real
cluster from an ephemeral runner via `tools/ci_deploy_test.sh`; pull
requests run the smoke tier (lint, unit tests, pre-commit) only.
Both tiers skip a change touching only `docs/`. See
`docs/testing.md`.

## Key Files

| File | Purpose |
|------|---------|
| `shakenfist_client_k3s/__init__.py` | Click command group (`k3s ...`), plugin entry point |
| `shakenfist_client_k3s/client.py` | `make_client()`: builds an API client for a caller with no Click context |
| `shakenfist_client_k3s/cluster.py` | `Cluster`: one cluster's state and orchestration, callable with no Click |
| `shakenfist_client_k3s/exceptions.py` | The `K3sClusterException` hierarchy this library raises |
| `shakenfist_client_k3s/primitives.py` | Namespace scoped lookups (release version caches) and stateless helpers |
| `shakenfist_client_k3s/progress.py` | Reporters, plus phase and wait-loop progress reporting |
| `shakenfist_client_k3s/tests/` | Unit tests (stestr, see `.stestr.conf`) |
| `docs/plans/` | Implementation plans, committed with the work they describe |
| `pyproject.toml` | Package metadata and dependencies |

## Code Conventions

- Python >= 3.7 compatibility (conservative for broad client support)
- Single quotes for strings, double quotes for docstrings
- Max line length: 120 characters
- Trim trailing whitespace
- The plugin must never break `sf-client` startup: it is imported
  unconditionally by the plugin loader, so top-level imports must be
  cheap and reliable
- Commands sent to a cluster node run as root through the in-guest
  agent. Interpolated values go through `shlex.quote()`, heredocs
  carrying them use a quoted delimiter, and a real argument list is
  used wherever one is available. The rule and its reasoning are at
  the top of `cluster.py`; `ShellQuotingTestCase` and
  `HeredocDelimiterTestCase` enforce it
- Every `open()` states `encoding='utf-8'`, and a read of a
  caller-supplied path catches `UnicodeDecodeError` as well as
  `OSError`, so a decode failure stays inside `K3sClusterException`.
  `FileEncodingIsStatedTestCase` enforces the first half
- Elapsed time is measured with `time.monotonic()`, never
  `time.time()`. The exception is the release caches in
  `primitives.py`, which record when something happened and have to
  survive a restart
- A new Shaken Fist agent operation ending goes into the state tuples
  at the top of `cluster.py`, and is released, *before* the server
  emits it. `await_idle()` reads every operation on an instance,
  other clients' included, and waits on an ending it does not
  recognise as though the command were still running -- which for a
  terminal state ends only when the server's hard delete sweep removes
  the operation, an hour later by default. The reasoning is on the
  constants

## Planning and Pre-push Review

- Substantial work starts from a plan file in `docs/plans/`, based on
  `PLAN-TEMPLATE.md`, committed on the branch that becomes the pull
  request.
- Before pushing, work through the checks in `PUSH-AUDIT.md`.
- A pull request from an external contributor is reviewed
  through `MERGE-TEMPLATE.md`, which runs deterministic scanners
  (`tools/wave0-scan.sh`) before anything of the contributor's is
  run or CI is approved. Approving a fork's workflows is
  privileged here: only CodeQL `analyze` and `mermaid-lint` carry a fork guard, so the fork's
  `tox` and `pre-commit` run on a runner holding the CI mesh key.
  See "Pull requests from forks" in `docs/testing.md`.

## When Making Changes

- Changes merge to `develop` through the merge queue, never around
  it: a release tag is only accepted on a commit whose queue run of
  `functional-tests.yml` passed. See "Merging and releasing" in
  `docs/testing.md`
- Run the unit tests with `tox -epy3` and add coverage for new
  parsing or error-handling behavior, especially around external API
  responses which can change shape over time
- When a change defends a property rather than adding behaviour --
  a secret that must not be printed, a file that must be created
  private -- add it to `tools/mutation-check.py` and run that, because
  a passing test is not evidence the test would have failed. Note that
  the Ansible module tests import the *installed* package, so a bare
  `stestr run` does not see your edits (#106)
- Ensure changes work with Python >= 3.7
- Verify the plugin still imports cleanly (`python -c 'import
  shakenfist_client_k3s'`) -- a broken import takes the whole
  `sf-client` CLI down with it
- Update ARCHITECTURE.md if the orchestration flow changes
  significantly
- Larger changes start with a plan in `docs/plans/`, committed on the
  same branch as the work it describes. Plans are retained afterwards
  as a historical record of intent -- durable design detail belongs in
  ARCHITECTURE.md, with the plan recording how we got there
