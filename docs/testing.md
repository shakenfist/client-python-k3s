# Testing and CI

## Running the tests locally

```bash
tox -epy3      # unit tests (testtools + stestr)
tox -eflake8   # lint; it diffs against HEAD~, so stage or commit first
pre-commit run --all-files
```

Unit tests live in `shakenfist_client_k3s/tests/` and mock the Shaken
Fist API, the k3s update API and the Longhorn chart index. The test
package refuses every internet socket connection and every lookup of a
name (see `shakenfist_client_k3s/tests/network_guard.py`), and so does
the separate interpreter the Ansible module tests run in. A test that
forgets a stub therefore fails straight away with
`NetworkAccessRefused`, naming the host it tried to reach, and it fails
the same way whether or not the machine has working DNS. Without the
guard it would pass until that site went down (#133). Loopback is
refused too, on purpose: a test which needs a server of its own should
listen on a Unix domain socket. A test which
calls `create()` must stub both release lookups, which
`fakes.stub_release_lookups(self)` does.

The unit tests cannot reach the orchestration path -- whether a
cluster actually assembles is only answerable against a live Shaken
Fist cloud, which is what the merge tier of CI is for.

## Checking that the tests would fail

A green suite says the tests pass. It does not say that any of them
would have failed, and for the properties nobody exercises by hand --
a secret that must not reach stderr, a heredoc body that must not be
able to end itself, a file that must be created `0600` -- that is the
only question worth asking. Reading a test cannot distinguish "this
holds" from "this cannot fail".

```bash
python3 tools/mutation-check.py          # all of them
python3 tools/mutation-check.py --only kubeconfig
python3 tools/mutation-check.py -v       # show each test run
```

Each entry in that script makes one stated property false with a
minimal edit, runs the test that is supposed to notice, and requires a
failure. The file is restored from a copy taken immediately before the
edit, so uncommitted work survives -- but do not interrupt a run. It is
not in CI: it rewrites the working tree and costs a test run per
mutation. Run it when the defended properties change, and when
answering a review, so the set visibly grows instead of being
reinvented each round.

**A mutation that survives is the interesting outcome.** It means
either that the property has no test or that the test cannot see the
code you changed. The second really happens: the Ansible module harness
runs the module as a script, so `sys.path[0]` is the tests directory,
the repository root is never on the path, and those tests import the
*installed* package. A bare `stestr run` therefore checks whatever was
last installed, which is why those entries go through `tox -epy3`
instead. That is
[#106](https://github.com/shakenfist/client-python-k3s/issues/106), and
it was found by exactly this script reporting a survivor.

## The two CI tiers

`.github/workflows/functional-tests.yml` runs two tiers.

The **smoke tier** runs on every pull request: `sanity_checks` does
flake8, the unit tests, `pre-commit run --all-files`, a requirements
install and an import check, and `automated_reviewer` calls the shared
reviewer workflow.

The **merge tier** runs on `merge_group` events from the develop
branch's merge queue, and on a manual `workflow_dispatch`.
`cluster_deploy` runs `tools/ci_deploy_test.sh`, which first checks
that a create on the `v1.20` release channel is refused as older than
the release floor without registering the name, then creates a real
k3s cluster, verifies it serves a LoadBalancer service, expands its
workers and addresses, and deletes it. `health --strict` runs after
each create and straight after `expand-workers`, and because `healthy`
requires every node `Ready`, the minimal cluster's run (which nothing
has waited before) and the `expand-workers` one (before the script's
own node wait) also check that those verbs waited for their nodes.
That cluster is built with
non-default node sizes and with `--server-config` and `--agent-config`,
and the script asserts that the sizes reached both the cluster metadata
and Shaken Fist, that Traefik and servicelb are absent, that each role's
nodes carry its label (a worker added by `expand-workers` included), and
that the control plane carries the default `NoSchedule` taint. A second,
minimal cluster with one worker asserts the `node-taint: []` opt-out,
and is the positive control for the absence checks: Traefik and its
`svclb-traefik-*` pods have to appear there. It is built with
`--network` on a network the script makes, which its delete has to
leave in place. Some of the node
customisation behaviour is covered by unit tests only: the refusal of
keys the plugin owns, the configuration files on a node and the order
k3s reads them in, and the zero-worker cluster that is never tainted.
Last, immediately before its delete, the minimal cluster is damaged on
purpose by `tools/ci_health_signals.py`: a pod OOM-killed at its memory
limit, a SIGKILLed k3s-agent, a stopped kubelet, an etcd snapshot, and a
disk filled to 3% free, which it leaves full for the delete to remove.
It asserts that `health()` reports each, that `health --strict` exits 1
while the kubelet is stopped and 0 otherwise, and that a fresh cluster's
readings all have the shape they should.
The script runs on an ephemeral VM runner, in that runner's own
per-job Shaken Fist namespace on the under-cloud, so everything the
test creates dies with the runner. A full run is 20-30 minutes.

The **mermaid lane** (`.github/workflows/mermaid-lint.yml`) runs when
markdown changes and lints the Mermaid diagrams in it. It is
deliberately not a required check, so a red Mermaid lint blocks
nothing. Run it locally with `tools/mermaid-lint.sh`; it needs docker,
which is why it is not a pre-commit hook.

`can_enqueue` and `can_merge` are the required status checks.
`can_enqueue` reports on pull requests and `can_merge` on merge queue
entries; each is skipped for the other event, which GitHub treats as
success. Both pass when every job they depend on either succeeded or
was skipped.

## When the under-cloud runs out of room

The merge tier builds real VMs, and the under-cloud it builds them on is
shared with the whole fleet. Its peak claim is four nodes -- one control
plane at 4096 MB and three workers at 3072 MB, counting the one
`expand-workers` adds -- so a merge group can arrive to find no
hypervisor with enough idle memory or disk left to place a node. Shaken
Fist's scheduler refuses the create, and the job log says so:

    ERROR: Insufficient Resources: No nodes remaining at scheduling stage sufficient_idle_memory

This is not a fault in the plugin and does not implicate the change in
the merge group.

`ci_deploy_test.sh` retries a refused `create` three times, five minutes
apart, deleting the partial cluster between attempts so each retry starts
from nothing. A shortage which clears in minutes is ridden out without
anyone having to look. `expand-workers` is reported but deliberately not
retried: a refused expansion leaves the worker it was placing recorded in
the cluster's metadata, where `remove-worker` cannot drain it out again
because it never registered with k3s.

The waits are short on purpose. This job holds an `s-cluster` runner the
fleet also shares while it sleeps, so waiting out a long shortage makes
the contention it is waiting on worse. At worst the retries add ten
minutes to each of the two creates, which the step's 80 minute timeout
absorbs.

When the retries run out the script stops with exit code 75
(`EX_TEMPFAIL`, so the cause can be told from a plugin failure without
parsing the log) and prints

    === UNDER-CLOUD CAPACITY FAILURE ===

both above the failure diagnostics and as the last line of the job.
Re-queue the pull request once the under-cloud has room; nothing in the
pull request itself needs to change. A shortage which keeps doing this is
a capacity problem to raise against the under-cloud rather than something
to re-queue around, and is tracked in
[#191](https://github.com/shakenfist/client-python-k3s/issues/191).

## Merging and releasing

Pull requests merge to `develop` through the merge queue, not with the
merge button directly. A pull request can be queued once `can_enqueue`
passes; the queue then runs `functional-tests.yml` again, merge tier
included, on the commit it is about to merge, and merges only when
`can_merge` passes. That queue run is the one a release counts, so a
change merged around the queue, by an administrator bypassing it,
cannot be released until a later queue entry that changes something
outside `docs/` has gone through the queue. The gate reads only the
tagged commit's own runs, and a docs-only entry skips the lanes, so its
successful run would vouch for the bypassed change without testing it.

The queue builds one entry at a time (`max_entries_to_build: 1` in the
`develop` ruleset). The concurrency groups of `sanity_checks` and
`cluster_deploy` depend on that: a queue run shares a group with
whatever the queue builds next, so that a superseded run is cancelled,
while a re-run of an old queue run keeps a group of its own. Raising
the setting would make each entry cancel the one ahead of it, so
revisit those groups first.

Pushing a `v*` tag runs `release.yml`. Its first job, `ci-gate`,
checks that `functional-tests.yml` succeeded on the tagged commit, in
its merge queue run. How the gate decides is documented with the
action, as
[`require-ci-success`](https://github.com/shakenfist/actions/blob/main/docs/actions.md#require-ci-success),
and it has no override. A run dispatched by the retest comment (see
"Re-running CI on a pull request" below) does not count.

The queue merges an entry only once `can_merge` passes, so a commit
that merged through the queue already has a successful run. A queue
run that fails, flaky or not, gets its entry ejected, and the commit
it built never reaches `develop`: re-running that run cannot make any
tag pass. Re-queue the pull request instead, and tag the commit that
merges. Re-running a queue run matters only when the tagged commit's
own run was re-run after it merged and that later attempt failed,
because the gate judges each run at its latest attempt. Then use
"Re-run failed jobs" on it. "Re-run all jobs" also works, because
`check_paths` compares against the `develop` commit recorded in the
run's event payload rather than the branch, which by then already
contains the queued commit. A re-run uses the workflow file of the
run's own commit, so both hold only for commits that already include
that comparison and the per-attempt concurrency groups above; for an
older commit, tag a newer one instead of re-running. A queue entry that
touched only `docs/` still counts: its lanes are skipped by
`check_paths`, but the run concludes successfully. That is also why a
docs-only entry does not make a bypassed change before it releasable.

`build` and `build-collection` run only if the gate passed. `build`
checks the wheel twice before uploading it: with the fleet's shared
[`check-dist`](https://github.com/shakenfist/actions/blob/main/docs/actions.md#check-dist)
action, and with `tools/check-dist.sh`, which also holds the wheel to
its member ceiling. The publishing jobs then wait for approval in the
`release` environment.

So tag a commit on `develop` that went through the merge queue, and
wait for its run to finish first. A gate failure means nothing was
signed or published, so every failure is recoverable: the template's
[recovery table](https://github.com/shakenfist/development/blob/main/templates/release-automation/README.md#recovering-from-a-gate-failure)
says what to do for each cause, which is usually moving the tag, or
re-running CI and then the `ci-gate` job. Running `release.yml` by
hand with `workflow_dispatch` skips the gate and the publishing jobs,
and only builds and checks the packages. The one-time setup is in
`RELEASE-SETUP.md`.

## Path filtering

Both tiers are gated on a `check_paths` job which uses
`dorny/paths-filter` to decide whether anything outside `docs/`
changed. A documentation-only pull request or queue entry skips
`sanity_checks` and `cluster_deploy` -- and, through `sanity_checks`,
the automated reviewer -- so it does not spend ephemeral VM capacity
the whole fleet shares on lanes that exercise none of what it touched.

Three details are load bearing:

* It is a filter job, not trigger-level `paths-ignore`. A required
  status check inside a `paths-ignore`'d workflow never reports on a
  filtered pull request, and a required check that never reports
  blocks the merge forever. A skipped one satisfies it.
* `predicate-quantifier: 'every'` is set. `dorny/paths-filter`
  defaults to ANY-match semantics, under which the `'**'` pattern
  matches everything and silently defeats the `'!docs/**'` exclusion.
* On `merge_group`, `base` is the event payload's `base_sha`, not the
  `develop` branch. Once the queue merges an entry, `develop` contains
  it, so a re-run diffing against the branch would find no changes,
  skip both lanes, and pass having tested nothing -- a run the release
  gate would then accept, as described above.

`check_paths` is in the `needs:` of both collection jobs. Without
that, a failure of the filter itself would skip the lanes and leave
the required check green having tested nothing.

## Content scanning is deliberately unfiltered

`.github/workflows/supply-chain.yml` runs gitleaks over the history
and lints the agent context with skillsaw, and is not path filtered.
A credential pasted into a documentation code sample is still a
credential, and prose is exactly where an instruction aimed at an
agent would be hidden -- so these two checks have to run on the
changes every other lane skips.

## Dependency updates

Renovate does not run from a workflow in this repository. It runs
centrally, from `shakenfist/development`'s fleet runner, over every
repository in the organisation, and `renovate.json` extends that
repository's `renovate-fleet` preset, which holds the shared policy: the
schedule, the 3-day `minimumReleaseAge`, automerge off, the pre-commit
manager and SHA pins for third-party actions. [The Renovate
audit](https://github.com/shakenfist/development/blob/main/docs/audits/renovate.md)
describes the runner, its cadence and the preset. What stays in this
repository's `renovate.json` is specific to it: a group which moves the
gRPC packages together, and a custom manager for the kubectl pin in
`tools/ci_deploy_test.sh`. Do not add a per-repository Renovate workflow
back: two Renovate instances over one repository race on branch
creation.

## Re-running CI on a pull request

Comment `@shakenfist-bot please retest` to dispatch the functional
tests against the pull request's branch, or `@shakenfist-bot please
re-review` to request another automated review. Both are restricted
to collaborators with write access, and neither works on a pull
request from a fork.

## Pull requests from forks

A pull request from a fork runs none of CI until somebody presses
"Approve and run workflows". That approval is this repository's
whole fork posture, and it is deliberate: GitHub's
`fork-pr-contributor-approval` here is `all_external_contributors`,
the strictest setting it offers, not the default that waits only
on a first-time contributor. The approval is per run, so a
contributor whose earlier pull request was approved does not
inherit that approval for the next push.

What stands behind the approval, though, is nothing: **no job
here but CodeQL `analyze` and `mermaid-lint` carry a fork guard.** shakenfist/shakenfist takes the
same approval-based posture and writes it down with its
reasoning; this repository took it without writing it down,
which is the gap this section closes. Once approved, the fork's
pull request runs

* `sanity_checks` on `[self-hosted, vm, debian-13, xs]`, which
  runs the branch's own `tox -eflake8`, `tox -epy3` and
  `pre-commit run --all-files` -- so the branch's test code, its
  `tox.ini` and any hook its `.pre-commit-config.yaml` names,
  including a `language: system` hook that is simply a shell
  command;
* `supply-chain.yml`'s `gitleaks` and `agent-context` jobs on
  `[self-hosted, vm, debian-13, s]`. `agent-context` runs
  `pre-commit run skillsaw --all-files`, which resolves the hook
  through the branch's own `.pre-commit-config.yaml`, so a
  `repo: local`, `language: system` entry named `skillsaw` runs
  an arbitrary command there;
* `automated_reviewer` in `functional-tests.yml`, which feeds the
  fork's diff to an LLM holding `pull-requests: write` and
  `issues: write`, before any human or assistant read of it;
* the cluster deployment tier, if the change reaches the merge
  queue, which runs `tools/ci_deploy_test.sh` from the branch on
  an `s-cluster` runner.

The CodeQL `analyze` job and `mermaid-lint` are the exceptions: each
carries a fork guard. A fork's pull request therefore never reaches
`analyze`'s `[self-hosted, static]` runner, where the `Autobuild`
extractor would otherwise resolve the branch's imports and
dependencies, nor `mermaid-lint`'s `vm` runner, whose bash a fork could
otherwise steer by editing the workflow.

`.github/fork-exposure.json` records a verdict per job for the jobs a
pull request can reach, keyed `workflow.yml:job`. Its `exposure`
values are `NO_CHECKOUT` (nothing of the branch is fetched),
`READS_PR_CODE` (the branch is checked out but nothing from it runs),
`RUNS_PR_CODE` (the branch's own code or hooks execute) and
`UNREACHABLE` (a fork guard skips the job). `automated_reviewer` is
entered although it is not self-hosted, because it feeds the fork's
diff to an LLM. `cluster_deploy` and `can_merge` are omitted on
purpose: they run only on `merge_group` events, after a maintainer has
enqueued the change. Nothing validates the job names against the
workflows, so rename or delete the entry with the job.

The `vm` runners hold `/srv/github/id_ci`, the key to every node
in the CI mesh, and the `~/.shakenfist` credentials the
conductor writes onto each fresh runner. A step that runs a
fork's code there can read and send both.

So the risk is accepted rather than absent, and it is worth
stating as accepted: one mis-click approves a fork's code on a
pool holding `/srv/github/id_ci` and the conductor's
`~/.shakenfist` credentials, and the `static` pool is long-lived,
so the consequence outlives the job. The policy also covers fork
`pull_request` runs only -- not `pull_request_target`, not
`workflow_run`, and not the `issue_comment` lanes, which are
gated separately by `pr-bot-trigger`.

shakenfist/ryll adds a second layer:
`github.event.pull_request.head.repo.full_name == github.repository`
in the `if:` of every such job, plus a `tools/check-fork-guards.py`
that fails when a guard goes missing -- its failure mode is
otherwise silence, since a job that simply runs turns nothing
red. Whether the expensive lanes here should gain the same layer
is fleet work tracked in shakenfist/development, which is
surveying what each repository's posture is and whether its job
inventory matches it. The answer is not obviously "guard
everything": guarding the content scanners would leave a fork's
pull request with no CI signal at all.

Until then, the control is procedural: `MERGE-TEMPLATE.md` at
the repository root is the process for an external pull request,
and its Wave 0 scanners (`tools/wave0-scan.sh`) are what runs
before approval rather than after it. The rule is that a pull
request touching only source and tests may be approved once Wave
0 is clean, and one touching `.github/`, `tools/`, `tox.ini` or
`.pre-commit-config.yaml` may not be approved until every one of
those files has been read by eye.

Note also that `@shakenfist-bot please retest` and `please
re-review` do not work on a fork's pull request at all; those
lanes are gated by `pr-bot-trigger`'s `same-repo` output, which
is a separate control from the missing guard above.
