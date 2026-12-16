# Using the k3s orchestration as a library

The command bodies behind `sf-client k3s ...` are Python, not shell: a
caller which is not a terminal -- an Ansible module, a conductor
reconcile loop -- can drive a cluster directly, with no Click
involved and no dependency on `click.Context`. This page indexes that
API. The docstrings in `shakenfist_client_k3s/cluster.py` and
`shakenfist_client_k3s/exceptions.py` are the reference; this page is
the map.

## Constructing a `Cluster`

```python
from shakenfist_client_k3s.client import make_client
from shakenfist_client_k3s.cluster import Cluster

client = make_client()
cluster = Cluster(client, 'mycluster', client.namespace)
```

`Cluster(client, name, namespace, reporter=None)` takes an already
constructed `apiclient.Client`, the cluster's name, and the namespace
it lives in -- the same values `NAME` and `--namespace` supply on the
command line (see `docs/usage.md`). `reporter` defaults to one that
writes to real stdout; pass a `CollectingReporter` to capture output
instead (below).

A `Cluster` caches its own namespace metadata document for its
lifetime (`get_metadata()`, `set_metadata(md)`, `delete_metadata()`),
fetching it once on first read and writing straight through to the
API on every change. That cache is what keeps the number of namespace
metadata reads the same as when this state lived in a Click context;
namespace metadata is a single document conductor also writes, so
every extra read widens the window for losing someone else's update.
Build a fresh `Cluster` per operation rather than reusing one across
unrelated clusters or a long-lived process.

### Constructing the client

`make_client()` exists because `apiclient.Client` on its own is the
wrong thing to reach for here. Its default strategy is `ASYNC_BLOCK`,
under which the client waits for each operation internally and returns
only once it has finished -- so the orchestration's own wait loops
never run and the reporter has nothing to report. `make_client()` sets
`ASYNC_CONTINUE` instead, which is what makes progress visible at all.

```python
from shakenfist_client_k3s.client import make_client

# Discover configuration the way the CLI does.
client = make_client()

# Or supply it, and skip discovery entirely.
client = make_client(api_url='https://api.example.com',
                     namespace='mynamespace', key='mykey')
```

With no arguments it finds configuration exactly as `sf-client` does,
from the environment, `~/.shakenfist` and `/etc/sf/shakenfist.json`.
Supplying all three of `api_url`, `namespace` and `key` uses them
verbatim and suppresses that discovery.

Supplying only some of them is a `ValueError`. Falling back to
discovery in that case would hand back a client pointed at whatever
cloud the environment names rather than the one the caller asked for,
with nothing said about it -- which is the failure this package just
removed from the CLI. A caller building its arguments from partially
populated configuration is the likeliest one to hit it, so it fails
loudly instead. `apiclient.UnconfiguredException` propagates when
discovery finds nothing, rather than being translated into a message
or an exit code -- that choice belongs to the caller.

A caller which brings its own client instead must set
`async_strategy=apiclient.ASYNC_CONTINUE` on it, for the same reason.

The `sf-client k3s` commands do not use this factory. `sf-client`
builds a client from its own `--apiurl`, `--key` and `--namespace`
options and the plugin uses that one, which is what keeps those
options meaningful (see `docs/usage.md`).

### The `Cluster` methods

Each command's body is a method taking that command's options, minus
`name` and `namespace`, and returning a value instead of printing one:

| Method | Command it replaces |
|--------|---------------------|
| `create(control_plane_count, worker_count, metal_address_count, network=None, ...)` | `k3s create` |
| `get_kubeconfig()` | `k3s getconfig` |
| `show()` | `k3s show` |
| `health()` | `k3s health` |
| `delete()` | `k3s delete` |
| `expand_workers(worker_count)` | `k3s expand-workers` |
| `remove_worker(instance_uuids, only_if_empty=False)` | `k3s remove-worker` |
| `expand_addresses(address_count)` | `k3s expand-addresses` |
| `update_os()` | `k3s update-os` |

Only these nine methods, plus `get_metadata()`,
`set_metadata(md)` and `delete_metadata()`, are this library's
stable public surface: this package is published to PyPI, so what
is public here is a compatibility surface for external callers. Everything else `Cluster` exposes --
`create_instance()`, `await_boot()`, `await_idle()`,
`await_fetch()`, `await_execute()`, `reap_execute()`,
`execute_and_await()`, `instance_os_update()`,
`install_control_plane()`, `install_k3s_component()`,
`install_extra_control_plane()`, `install_workers()`,
`await_nodes_ready()`, `allocate_metallb_addresses()`,
`configure_metallb_addresses()`, `setup_metallb()`, `setup_longhorn()`,
`create_and_await_instances()`, `start_progress()`,
`get_progress()`,
`_interrupted_state()` and `_require_usable()` -- is internal
orchestration the methods above are built from, not a supported
entry point, so treat it as unstable even though nothing today
stops a caller reaching it directly.

One module level name in `cluster.py` is on the stable side of that
line: `read_manifests(paths)`, which takes a list of local paths and
returns a list of `(basename, content)` pairs, raising `ManifestError`
for the first path it cannot stage. `create()` calls it before it
allocates anything, and it is public deliberately so that a caller
which wants to validate paths without building a cluster -- an Ansible
module in check mode, a form which wants to reject a file before the
operator waits twenty minutes -- can do the same check the real call
will do. It touches no cluster and no API client.

The argument checks `create()` and the expand verbs run first are
public pure functions too, for the same reason: `validate_cluster_name(name)`,
`validate_counts(floor, **counts)`, `validate_create_counts(...)`,
`validate_create_arguments(...)` (every check `create()` can make without
the API, in one call) and `CLUSTER_NAME_MAX_LENGTH`. They raise
`ClusterNameError`, `ShapeError` and the other errors above, touch no
cluster and no API client, and let an Ansible module in check mode or a
form refuse a bad request before the operator waits for it.

`read_k3s_config(path, role)` is public on the same terms. It takes the
path of a k3s configuration file and `'server'` or `'agent'`, and
returns the mapping the file holds, ready to pass as `server_config` or
`agent_config`. It raises `K3sConfigError` for a file it cannot read or
parse, which uses a YAML alias, or whose keys `create()` would refuse.
It touches no cluster and no API client. Those refusals protect the
plugin's own operations rather than the cluster, so a form taking
configuration from someone less trusted than the cluster's owner needs
an allowlist of its own; `docs/usage.md` explains why.

Two of these have shapes worth stating, because they are not what a
reader would guess. `install_workers()` takes the instance uuids to
install, with no default -- a caller which means "every worker" has to
say so -- rather than offering an incremental mode:
`create_and_await_instances()` already knows exactly which instances
it just made, so passing that list along is the whole of what a caller
needs. `install_control_plane()` takes an optional `manifests`
argument, the same list of local paths `create()` reads and forwards to
it. Skipping MetalLB or Longhorn, by contrast, is not a change to
`setup_metallb()` or `setup_longhorn()`
themselves -- they are exactly as unconditional as before -- it is
`create()` deciding whether to call them at all.

`create()` and `expand_workers()` return only once every node they
added has registered with Kubernetes and reports `Ready`, so a
`health()` straight afterwards sees those nodes as Kubernetes does
rather than racing the last one's registration. `create()` waits for
every node, after the last k3s install and before MetalLB and
Longhorn; `expand_workers()` waits for the workers it added and no
others. The wait is one command for all of those nodes, run on the
first control plane node: it polls for up to about two minutes for
every node to register, then gives one `kubectl wait
--for=condition=Ready` five more. Its worst case, about nine minutes
if the API server hangs on every poll, is the same for any number of
nodes and fits inside the 600 seconds Shaken Fist allows an agent
operation that asks for no deadline of its own, as this library
never does; past that the server would expire it and the error would
name the operation rather than the node. A node that is not `Ready`
in time raises `CommandFailedError`, whose output names the nodes
that had not registered, or kubectl's names those that were not
`Ready`; the `instance` it names is the control plane node the wait
ran on. After a `create()` that leaves the
cluster in state `initial`, like any other failure part way through a
create, with its kubeconfig already recorded so `get_kubeconfig()` can
reach the cluster to ask why; `delete()` clears it. After an
`expand_workers()` the cluster stays `created`, with the new workers
in its metadata. A node is found by its instance's name, lowercased,
because that is the name kubelet registers; `remove_worker()` finds
the node it drains the same way.

`create()`'s remaining keyword arguments (`refresh_version_cache`,
`release_channel`, `sshkey`, `install_metallb`, `install_longhorn`,
`manifests`) mirror the command's options of the same name --
`manifests` takes a list of local paths, where `--manifest` is given
once per file. So do the six sizing arguments, `control_plane_cpus`,
`control_plane_memory`, `control_plane_disk`, `worker_cpus`,
`worker_memory` and `worker_disk`, which are vCPUs, MB and GB
respectively and default to 2, 2048 and 50. `server_config` and
`agent_config` take a mapping of k3s configuration keys, applied to
every control plane node and every worker respectively and recorded so
that `expand_workers()` reuses the agent one; they default to None,
which means none, and `docs/usage.md` says which keys are refused. See
its docstring in `cluster.py` for the full signature, and
`docs/usage.md` for what each command does; this page does not restate
it.

### Kubeconfig side effects default off in the library

`create(write_kubeconfig=...)` and `delete(update_kubeconfig=...)`
govern the only two things either call does to the machine it runs on
rather than to the cluster: writing and merging `~/.kube/config`, and
shelling out to `kubectl config delete-context`, `delete-user` and
`delete-cluster` against that same file. Both act on `~/.kube/config`
whatever `KUBECONFIG` says, and the cleanup does nothing when that
file does not exist. Both default to `False` here,
which is the one place a `Cluster` method's default differs from what
`sf-client k3s` does -- the command line passes `True` unless
`--no-kubeconfig` was given, so `sf-client k3s` behaves as it always
has, while a library caller's `~/.kube/config` is left alone unless it
asks.

The asymmetry is deliberate (decision 6 of
`docs/plans/PLAN-library-api-and-collection-phase-03-missing-verbs.md`).
Both side effects run on the calling machine, not on the cluster, and a
library whose default is to rewrite the caller's `~/.kube/config` is
surprising: an Ansible module or a conductor reconcile loop calling
`create()` from inside a process that manages its own kubectl
configuration should not find that file edited unless it said so.
The default was chosen before the first PyPI release, while
`sf-client k3s` was the only caller in the tree and reversing it cost
nothing. Taking the other default "for symmetry with the CLI" would
have made the surprise permanent at the one moment avoiding it was
free.

The cluster's kubeconfig is recorded in `md['kubeconfig']` regardless of
`write_kubeconfig`, and `get_kubeconfig()` serves it either way -- only
the local file write, the `kubectl config view --flatten` merge, and
the `kubectl config delete-*` cleanup are gated, never the credentials
themselves.

`k3s list`, `query-k3s-version` and `query-longhorn-version` name no
cluster, so they stay module level functions rather than `Cluster`
methods: `primitives.list_clusters(client, namespace)`,
`primitives.get_k3s_release(client, namespace, reporter, ...)` and
`primitives.get_longhorn_release(client, namespace, reporter, ...)`.
Pass `get_longhorn_release()` the k3s release as `k3s_version=` to get
the newest Longhorn chart that release can run, which is what `create()`
installs; without it the newest chart is returned whatever it supports.
When their cache has expired and the upstream cannot answer, both
return the expired copy rather than raise, and write a warning to the
reporter -- so a library caller, and the Ansible module's `log`, sees
it there and not as an exception. A `force_cache_update=True` call
never does. `docs/usage.md` says which failures count and why.

## The reporter

Every message this library produces -- progress phases, wait-loop
statuses, debug lines -- goes through a reporter rather than `print()`.
A reporter only needs to be file-like: `write()`, `flush()` and
`isatty()`, because `Progress` already writes to a stream and a
reporter is passed as that stream.

- `progress.Reporter` is the default. It writes to real `sys.stdout`
  and delegates `isatty()` to it, so a `Cluster` built with no
  reporter behaves exactly like the CLI: in-place status updates on a
  terminal, one line per change otherwise.
- `progress.CollectingReporter` accumulates everything written instead
  of printing it, and its `isatty()` always answers `False`, which is
  what keeps `Progress` in line mode when nothing is watching a
  terminal. `getvalue()` returns everything written as one string;
  `lines` splits it into a list with no line endings, for a caller
  (an Ansible module's `log` field, for instance) that wants
  individual entries.

Both take `verbose=True` to also emit `debug()` lines; without it
`debug()` is silent.

### What the output looks like, and when

`Progress` has two modes, and which one you get depends on the
reporter's `isatty()` and on `verbose`.

On a terminal, and not verbose, a wait block is rendered as one line per
item and rewritten in place with ANSI cursor movement, truncated to the
terminal width. Otherwise -- a pipe, a CI log, a `CollectingReporter`,
or `verbose=True`, whose debug lines would interleave badly with cursor
movement -- a status line is printed only when it changes, with a
heartbeat reprint every 60 seconds so a log still shows liveness during
a long wait.

Either way each status carries how long the item has been in *that*
status rather than how long the wait has run, so a stalled command shows
up as a growing elapsed time next to one item while its neighbours
advance. An idle wait names the agent command currently executing, not
a bare operation count. If a single agent command runs for more than
five minutes a one-off note says it may be stalled; the note does not
reset the per-item timers it is drawing attention to, and on a terminal
it is printed above the status block, which is then redrawn below it.

Every elapsed time is measured on the monotonic clock, so an NTP
correction part way through a twenty minute install cannot make a phase
appear to take a negative amount of time, move a timeout, or fire a
stall note.

## Exceptions

Every failure this library detects and reports is a
`K3sClusterException` subclass; `apiclient` exceptions, and
`OSError`/`yaml.YAMLError` from local file and subprocess work (a
`~/.kube/config` write, a malformed kubeconfig), propagate unchanged
rather than being wrapped. Every
`K3sClusterException` subclass's `__str__` renders exactly the text
`sf-client k3s ...` printed before this line existed as an exception
at all -- catching the base class and printing `str(e)` reproduces
the CLI's own error output for the failures this library detects.
`K3sClusterException` deliberately does not subclass anything in
`shakenfist_client.apiclient`: catching one hierarchy never catches
the other, so a caller can tell "the cluster API rejected this"
apart from "Shaken Fist itself is unreachable" -- though neither
hierarchy catches an `OSError` or `YAMLError` escaping from local
work, so a caller that wants to catch everything needs a third
`except` clause.

`make_client()` can also raise `ValueError`, when some but not all of
`api_url`, `namespace` and `key` are supplied (see "Constructing the
client" above). That is a programming error in the caller rather than
a cluster failure, which is why it is not a `K3sClusterException`, and
a correct caller never needs to catch it.

| Exception | Raised when |
|-----------|-------------|
| `ClusterExistsError` | `create()` is called for a name already holding a finished cluster |
| `ClusterInterruptedError` | `create()` is called for a name holding a cluster that never finished being built, or `expand_workers()`, `remove_worker()` or `expand_addresses()` is called against one; also `create()` for a name listed with no recorded state (`state` is `'unknown'`) |
| `NetworkNotFoundError` | `create(network=...)` names a network that does not exist, checked before anything is built or the name is registered (earlier versions let the API client's `ResourceNotFoundException` escape). `reason` is `does_not_exist`, or `ambiguous` when a network name matches several networks; pass the uuid instead |
| `ClusterNotFoundError` | the named cluster does not exist -- see method docstrings for which. Reason `listed_without_state` means the name is in the namespace's cluster list with no recorded state; every verb but `delete()` raises it, and its message names `delete` as the way to free the name |
| `ClusterIncompleteError` | `get_kubeconfig()` is called on a cluster that exists but has not finished `create()` |
| `WorkerNotFoundError` | `remove_worker()` is given a uuid that is not one of the cluster's workers |
| `WorkerUnnamedError` | `remove_worker()` finds a worker whose instance record has no name, so the k3s node it became cannot be identified |
| `WorkerNotEmptyError` | `remove_worker(only_if_empty=True)` finds a pod on the worker which is neither DaemonSet-managed, a mirror pod, nor already `Succeeded` or `Failed`. `pods` is what was found, each a dict with `namespace`, `pod`, `phase` (`None` when Kubernetes reported none), `daemonset` and `mirror`, the last two `False` for every pod that is in the way. A refusal rather than a failure: nothing was removed and the node is left schedulable. The message names the first ten pods and counts the rest; `pods` is the whole list |
| `WorkerPodsUnreadableError` | `remove_worker(only_if_empty=True)` could not read the worker's pods, so it would not judge the node empty: `not_read` (the output was not available to read, `detail` saying why), `no_output` (a zero exit code and a result recording no output at all, which is not the same as a command that printed nothing -- an empty listing is a node with no pods, and is believed), `ambiguous_output` (the result recorded both an inline stream and the blob long output is stored as, so which of the two the command printed is unknown) or `unreadable_lines` (`lines` is how many of the lines it printed are not lines the Kubernetes API would have printed; the lines themselves are not carried) |
| `NodeUnnamedError` | `create()` or `expand_workers()` finds a node it just added whose instance record has no name, so it cannot wait for that node to become `Ready` |
| `ManifestError` | `create(manifests=...)` is given a path that cannot be staged: wrong suffix, a basename that is not a plain filename, a duplicate basename, unreadable or not decodable as UTF-8, not valid YAML or JSON, or a line colliding with the staging marker |
| `GuestFileError` | a file this library writes onto a cluster node carries a line equal to the heredoc marker used to write it, so writing it would run the rest as commands on the node. The values that reach these bodies come from the namespace metadata document, which is third-party writable |
| `SshKeyError` | `create(sshkey=...)` is given a path that cannot be read or decoded as UTF-8 |
| `NodeSizeError` | `create()` is given a node size that is not a positive integer (a bool counts as not), before anything is built or the name is registered |
| `ClusterNameError` | `create()` is given a name that cannot become a node's instance name, before anything is built or the name is registered: `invalid_characters` (not a string, empty, or not ASCII letters, digits and hyphens starting and ending alphanumeric), `too_long` (over `CLUSTER_NAME_MAX_LENGTH`, 48). Any verb, `create()` included, raises `reserved` for `k3s_version_cache` and `longhorn_version_cache`, which collide with the release caches' metadata keys |
| `ShapeError` | `create()`, `expand_workers()` or `expand_addresses()` is given a count that is not an integer (`not_an_integer`; a bool counts as not) or is below its floor (`below_floor`): 1 for `control_plane_count` and for the two expand counts, 0 for `worker_count` and `metal_address_count` on `create()`. Raised before anything is built |
| `K3sConfigError` | `create(server_config=..., agent_config=...)` is given a mapping that cannot be used -- not a mapping, a non-string key, a key containing `=`, a value that does not survive a JSON round trip, a key the plugin owns (or k3s's alias for one), or text that collides with the heredoc marker -- or `read_k3s_config()` cannot read or parse its file, before anything is built or the name is registered |
| `UnsupportedReleaseError` | `create()` resolves a k3s release older than `v1.21.1+k3s1`, or one it cannot parse, right after the channel lookup and before anything is built or the name is registered |
| `ComponentNotInstalledError` | a verb needs an optional component the cluster was built without -- `expand_addresses()` against a cluster created with `install_metallb=False` |
| `ClusterMetadataError` | a value read back out of the namespace metadata cannot be used -- `expand_addresses()` finds something in `routed_addresses` that is not an IP address, or the API hands back one that is not. Raised before any address is routed, because the addresses are charged for and the configuration they go into is written afterwards. Reason `not_a_cluster_list`: the namespace's `orchestrated_k3s_clusters` value is not a list of names (`sf-client namespace set-metadata` stores a string), raised by `list_clusters()` and every verb that reads the list; repair it by writing the key back through the API as a JSON list of the namespace's cluster names, or remove it with `sf-client namespace delete-metadata`, which unlists every cluster without deleting any |
| `ReleaseLookupError` | the k3s or Longhorn release lookup fails or returns nothing usable, and no expired cached copy can stand in for it |
| `AgentOperationError` | a Shaken Fist agent operation finishes without doing its work -- `error`, `expired` when Shaken Fist took its wall clock budget away, or `abort` when something the operation depended on failed and the command was never run |
| `CommandFailedError` | an agent command completes with a non-zero return code, including the wait `create()` and `expand_workers()` make for a node that does not become `Ready`. `stdout` and `stderr` are the command's output, read from the blob Shaken Fist stored it as when it was longer than the 10 KiB returned inline, up to 1 MiB (`COMMAND_OUTPUT_LIMIT_BYTES`, the cap `health()` uses); a stream which could not be read is a note naming its blob and why, such as `(stdout not shown: the command printed more than the 1 MiB ...)`. Before 0.3.0, output stored as a blob raised `KeyError` instead |
| `KubeconfigError` | a local `~/.kube/config` merge fails (`merge_failed`), or `delete()`'s cleanup cannot read `~/.kube/config` (`view_failed`, `view_unparseable`) or remove an entry from it (`delete_failed`), or either needs a local `kubectl` and there is none (`missing_kubectl`, `missing_kubectl_on_delete`), or `delete()`'s finds one it cannot start (`kubectl_unrunnable`, carrying the `OSError`'s text as `detail`). The five cleanup reasons are raised after the cluster has gone, so a retry of `delete()` raises `ClusterNotFoundError`; each carries `main_config_path` and `entry_name`, and its message gives the `kubectl` commands that remove the entries by hand. A failed write of the file itself is an `OSError`. Before 0.3.0 the cleanup ran `kubectl config unset`, and a failure there was `unset_failed` carrying `config_elem`; from 0.3.0 both are gone, replaced by `delete_failed` and `entry_name` alongside the new `view_failed`, `view_unparseable`, `missing_kubectl_on_delete` and `kubectl_unrunnable` reasons |

Each exception's docstring in `shakenfist_client_k3s/exceptions.py`
names the exact call site and the attributes it carries; several are
built through classmethods (`ClusterNotFoundError.not_found(name)`,
`KubeconfigError.merge_failed(...)`, and so on) rather than their
constructors, because one class covers several call sites whose
message text differs.

Where a class has classmethods, **they are the interface and the
constructor is not**. The eight classes that carry a `reason` share a
base whose `__init__` takes `(reason, message, **fields)`, so every
attribute past `message` is keyword-only, and the set of attributes a
class carries is its `FIELDS` tuple rather than a parameter list.
Catching these and reading their attributes is supported; constructing
one positionally is not, and the shared base is free to move a field
between classes without that being a breaking change. `ClusterInterruptedError` carries the state the
cluster was left in (`state`) and, for its `not_usable()` form, which
verb refused to run (`verb`); both of its messages name `sf-client k3s
delete <name>` as the way out, because what is built is detection and
teardown rather than a way to resume a half built cluster -- see
decision 5 of
`docs/plans/PLAN-library-api-and-collection-phase-03-missing-verbs.md`. A
`create()` writes its metadata document, in state `initial`, before it
adds the name to the cluster list, so every way it can stop leaves a
document that `delete()` cleans up. Names that earlier versions left
listed with no document at all are the other case: `create()` raises
`ClusterInterruptedError` for one with `state` `'unknown'` (no state
was recorded, and the message says so rather than quoting the word),
and every other verb except `delete()` raises `ClusterNotFoundError`
with reason `listed_without_state`, whose message names `delete`.
`delete()` frees such a name, and deletes an orphaned `k3s-<name>-node`
network found by name in the namespace -- unless another cluster's
metadata records that network, in which case it is left and that cluster
is named -- or reports it, if the server cannot look networks up by name
in a namespace. On a cluster which does have state, `delete()` also
finds and removes a network a `create()` allocated but stopped before
recording (`node_network` empty, `node_network_created` set), which is
what makes every way a `create()` can stop recoverable.
`health()` deliberately does not raise `ClusterInterruptedError`:
reporting on an interrupted cluster, rather than refusing to look at
it, is what that verb is for.

`delete()` writes in the other order from `create()` -- it releases the
name from the cluster list before it removes the cluster's metadata
document -- so an interrupted `delete()` leaves a document whose name
is already free, and calling `delete()` again finishes the job.

`AgentOperationError` carries the operation `state` which brought it
about, and renders it only when it is not `error`. Shaken Fist gives
every agent operation a deadline (600 seconds unless the creator asked
for something else) and moves one that overruns it to `expired`, which
it documents as deliberately distinct from `error`: "run it again with
a longer deadline" and "the command is broken" are different next
steps. `abort` is a third distinction: Shaken Fist ends an operation
that way when something the operation depended on failed, so the
command never ran at all. Every wait in this library enumerates the
states an operation can be in, rather than naming the two endings it
used to expect, so `expired`, `abort` and `deleted` end a wait instead
of spinning in one.

A state this library has never heard of is handled differently by the
two kinds of wait, which is worth knowing if you are reading the
source. A wait for an instance to become idle keeps waiting and says
so, because an unrecognised state is more likely a new way of being in
flight than a new ending, and starting the next command over one that
is still running would corrupt the node. A wait for a command's output
raises, because that output exists only for `complete`. `health()`'s
probe names the state too, rather than reporting an ending it does not
recognise as a completion with no result.

What waiting costs is that an *ending* this release has never heard of
is waited for although it is over, and a wait for an instance to become
idle covers every operation on the instance, including ones another
client submitted. That wait is not permanent -- Shaken Fist's hard
delete sweep eventually removes the operation, and the listing then
stops reporting it -- but it lasts until the sweep runs, which is the
server's `CLEANER_DELAY`, an hour by default. A released version of this plugin therefore has to learn each
of Shaken Fist's endings before the server emits it, which is why
`abort` is recognised here.

`health()` is the exception to all of that, in the other direction: its
`kubectl` probe carries a timeout, and it is skipped altogether when
the node it would run on is not up. Both are reported as
`api['probed'] is False` with an explanatory `api['error']`, and
neither raises. Every probe -- two `kubectl` ones on the first control
plane node (`kubectl get nodes` for `api`, and the Kubernetes read behind
`kubernetes`; see "What `kubernetes` reports", below) and one signals
probe per healthy node (see "What `signals` reports", below) -- is submitted
before any is waited for, and all of them are waited for under one
shared budget, so the waiting is bounded by one budget on a cluster of
any size. That bounds the waiting, not the call: on top of it come one
API round trip per node to read its instance, one per probe to submit
it, the reads of each operation, and a read of the blob for each probe
whose output was too long to return inline (see "Output too long to
return inline", below), all made one after another, so on a slow Shaken
Fist API the wall time can exceed the budget. The budget
is a ceiling, not a cost: every command runs on its node while earlier
ones are waited for, and one which has finished by the time it is
collected costs a single read, so a healthy cluster waits for about the
time its slowest probe takes rather than a second per node. An abandoned
run does leave operations queued until the server's
deadline ends them: up to one per probed node, plus the two `kubectl`
ones on the control plane node. `api['error']`, `kubernetes['error']` or
a node's `signals['error']` names the abandoned operation, and a caller
polling `health()` in a loop should know that a later `expand_workers()`
or `update_os()` waits for those alongside its own commands.

That wait is a delay and not a failure, and the mechanism is worth
stating because the obvious implementation gets it wrong.
`await_idle()` waits for *every* agent operation on an instance,
because the next command must not race one still executing on the node,
but it judges only the operations it was handed --
`execute_and_await()` passes the ones it just submitted. An operation
nobody named is waited for while it can still progress and ignored once
it ends, whatever it ends as. Without that split, an abandoned probe
which the server later expires would abort an unrelated
`expand_workers()` with an `AgentOperationError` naming a `kubectl get
nodes` the caller never ran.

`remove_worker([])` is likewise an accepted no-op, so a caller computing
the removal list programmatically does not need to guard the call.

A caller which computes that list to shrink a pool of workers wants
`remove_worker(uuids, only_if_empty=True)`, and should treat
`WorkerNotEmptyError` as a normal outcome rather than a failure: it
means work landed on that worker, so the worker stays and the next
cycle decides again. The check is made after this library has cordoned
the node, which is why it lives here. A caller cannot make the same
guarantee from outside: a node that is empty when it looks can be given
a pod before it acts, and cordoning first is what closes that gap. The
other exceptions a removal raises, `WorkerPodsUnreadableError` among
them, are failures in the ordinary way. `docs/usage.md` has what counts
as empty and why an idle pod does not.

Two things that matter to such a caller more than to the command line.
The check is made per worker inside the removal loop, not for the whole
list up front like the uuid validation, so passing several uuids and
catching `WorkerNotEmptyError` means the workers ahead of the one named
in the exception were removed; read `node_name` and `instance_uuid` off
it rather than assuming the call was atomic. And the uncordon a refusal
performs is unconditional, so a worker an operator had cordoned
deliberately is returned to service by a refused removal.

The commands `execute_and_await()` submits to one instance are fate
shared. Each declares a dependency on the command submitted to that
instance before it, so the rest of that instance's sequence ends as
`abort` rather than running when the command before it comes to nothing.

That last phrase is exact, and it is narrower than it sounds. The
dependency is on the earlier *operation's* fate, not on its command's
exit status, so the sequence is abandoned when the operation before it
errored, expired, was aborted or was deleted: a side channel which
wedged, a deadline or progress timeout which fired, a cascade from
further up the chain. A command which ran and exited non-zero leaves a
`complete` operation, which satisfies the dependency, so the commands
behind it still run -- a failed `apt-get update` does not stop the
`dist-upgrade` behind it. That failure is still reported, with its exit
code and output, once the wait finishes; it is not prevented.

Commands on different instances are independent: a failure on one node
abandons nothing on another, because an edge between instances would
spend the server's dependency wait budget and serialise what is meant to
run concurrently. A Shaken Fist which does not advertise
`agentoperation-dependencies` gets the same commands unchained and one
note through the reporter. The exception raised is usually, but not
always, for the failing command itself: the wait may notice an `abort`
first, so an `AgentOperationError` with state `abort` means look for the
earlier failure on that instance.

Every elapsed time this library measures -- the probe's timeout, the
stall notes, the progress reporting -- is taken from `time.monotonic()`,
so a wall clock adjustment during a long create cannot shorten a
timeout or invent a stall.

`ComponentNotInstalledError` is the one exception here which depends on
how the cluster was built rather than on what state it is in.
`create()` records `metallb_installed` and `longhorn_installed` in the
cluster metadata, and a verb that drives one of those components reads
it before it does anything. Metadata written before those keys existed
is read as having both components, which every such cluster does.

### What `signals` reports

Every node entry in `health()`'s report carries a `signals` dict, with
the same twelve keys in every outcome. Each reading is a fact about one
machine, read through that machine's agent by one short read-only
command, so it lives on that machine's entry.

| Key | What it is, and where it comes from |
|---|---|
| `probed` | The command ran at all. |
| `error` | Why it did not, or why it failed: the instance is gone, the node is not up, the probe was abandoned at the deadline, the operation failed, the command exited non-zero, or its output could not be read (see "Output too long to return inline", below). A node that was not probed says why in the words `api['error']` uses for a skipped probe. `None` when the probe ran cleanly. |
| `boot_id` | `/proc/sys/kernel/random/boot_id`, which changes at every boot. Only a UUID (8-4-4-4-12 hexadecimal) is reported, in lowercase; anything else the node prints is `None`, so that garbage never reads as a reboot. |
| `booted_at` | `btime` from `/proc/stat`, in Unix seconds. The same fact as `boot_id`, in a form a person can read. |
| `k3s_unit` | The systemd unit k3s runs as: `k3s` on control plane nodes and `k3s-agent` on workers. Reported so that a reader does not have to know the installer's naming. |
| `k3s_state` | That unit's systemd `ActiveState`, such as `active`, `activating` or `failed`. Only lowercase letters and hyphens, at most 32 characters, are reported; anything else is `None`. |
| `k3s_restarts` | That unit's systemd `NRestarts`. |
| `oom_kills` | `oom_kill` from `/proc/vmstat`: the kills the kernel has made since boot, including those at a pod's own memory limit. The count per container is not one-to-one: one container's death can raise it by more than one. |
| `memory_total_bytes` | `MemTotal` from `/proc/meminfo`, converted from kB to bytes. |
| `memory_available_bytes` | `MemAvailable` from `/proc/meminfo`, in bytes. |
| `etcd_bytes` | Size of the embedded etcd data directory. Control plane nodes only. |
| `etcd_snapshot_bytes` | Size of the etcd snapshot directory: the `etcd-snapshot-dir` recorded in the cluster's `server_config` when it has one, otherwise k3s's default. A relative `etcd-snapshot-dir` reports `None`, because what k3s resolved it against cannot be known from the node's agent, and a size of the wrong directory would be worse than none. Control plane nodes only. |

A reading which could not be taken is `None` on its own and voids none
of the others; `error` is for the probe as a whole. `k3s_state` and
`k3s_restarts` are `None` when the unit is not loaded, because systemd
reports a restart count of zero for a unit that does not exist and zero
would be a claim. A directory that does not exist (k3s creates the
snapshot directory with the first snapshot) is `None`, not zero. The
etcd sizes are always `None` on a worker.

Every reading is raw, the counters among them are cumulative since
boot, and `health()` stores nothing. A health check that wrote would have new ways to fail, and
"since the last call" is meaningless when the command line, a daily
poll and an Ansible play all call it. The caller keeps the baseline,
usually yesterday's report, and diffs:

* A changed `boot_id` voids the baseline, because every reading here
  except the etcd sizes resets at boot. Treat the current value as the
  delta. An unexpected reboot is itself a finding the current report
  cannot show on its own.
* A counter lower than its baseline with an unchanged `boot_id` has
  been reset by some other route, and the same rule applies. A restart
  systemd makes itself (`Restart=always` after the process is killed)
  increments `NRestarts`; a stop followed by a start by hand resets it
  to 0.

Signals never affect `healthy`, on a node or on the cluster. They are
facts, not judgements: whether three restarts or 200 MiB available is a
problem depends on a baseline and a workload that `health()` does not
have and the caller does. A probe that fails on a node which is
otherwise up reports it in `signals['error']` and leaves the node
healthy, so a slow `du` cannot flip the Ansible module's gate or
`--strict`.

### What `kubernetes` reports

What the Kubernetes API says about each node is read once, on the first
control plane node, by a second read-only `kubectl` command beside the
`api` one (which is unchanged, and whose `stdout` is still the
`kubectl get nodes` table). It answers for every node, so the readings
are filed on each node's entry under `kubernetes`, and the probe's own
outcome is the top level `kubernetes`. The probe runs under the same
rule as `api`: only when the first control plane node's instance exists,
is created and has a ready agent. It is not part of `signals`, because
`signals` is what a node says about itself through its own agent and
never affects `healthy`; neither is true of `ready`.

Every node entry carries a `kubernetes` dict with the same seven keys in
every outcome:

| Key | What it is |
|---|---|
| `registered` | `True` when a Kubernetes node has this node's name, `False` when the probe answered and none has. `None` when it could not be read. |
| `ready` | The node's `Ready` condition status, as Kubernetes spells it: `'True'`, `'False'` or `'Unknown'`. These stay strings rather than becoming bools because `'Unknown'` is a third answer, meaning the node controller has stopped hearing from the kubelet, and a bool would have to lie about it in one direction. `None` when it could not be read, and when a registered node reports no `Ready` condition. |
| `ready_since` | That condition's `lastTransitionTime`, in Unix seconds: when the node last became Ready or stopped being so. |
| `memory_pressure`, `disk_pressure`, `pid_pressure` | The `MemoryPressure`, `DiskPressure` and `PIDPressure` condition statuses, as `ready` is. `None` when not read or not reported. |
| `oom_killed` | A list of the containers on this node whose latest termination was an OOM kill, described below. `[]` when the probe answered and there are none. `None` when it could not be read, never `[]`, because an empty list is a claim that nothing was killed. |

A node is matched to its Kubernetes node by its instance's name,
lowercased, which is what kubelet registers it under and what
`remove_worker()` matches on. Every key is `None` when:

* the probe did not answer: it was skipped (the first control plane node
  cannot answer), refused, abandoned at the shared deadline, failed,
  exited non-zero, or printed output which could not be read (see
  "Output too long to return inline", below). This includes `registered`
  and `oom_killed`;
* the node has no name, because its instance is gone; or
* another node's name is the same once lowercased. Kubernetes holds one
  node object for that name and nothing here can say which kubelet it
  describes, so neither entry is given its readings, and the two equal
  names beside each other in `nodes` are the explanation.

A node whose name matches no Kubernetes node, with the probe answering,
has `registered` `False`, no conditions, and `oom_killed` holding
whatever kills were filed under that name, normally `[]`.

Each element of `oom_killed` is:

| Key | What it is |
|---|---|
| `namespace`, `pod`, `container` | Which container, including init containers. |
| `restarts` | The container's `restartCount`, which is cumulative for the pod's lifetime. |
| `finished_at` | When the terminated container finished, in Unix seconds. |

This is the latest termination of containers that still exist, **not a
count**. Kubernetes keeps only a container's most recent termination: one
killed for running out of memory and since restarted cleanly is listed
until it terminates again for another reason, and a deleted pod takes its
record with it. So an entry going away means nothing on its own, and the
list cannot be summed into a number that only goes up. To tell a new kill
from one already seen, keep the previous report and compare entries by
`namespace`, `pod` and `container`: a later `finished_at` for the same
three is a new kill; the same `finished_at` is one you have seen. A pod
that was deleted and recreated has a new name and so reads as new. This
differs from `signals['oom_kills']`, which counts the kills the kernel
has made on the machine since boot, not one per container, and cannot
say which container it was.

The top level `kubernetes` is the probe's own outcome:

| Key | What it is |
|---|---|
| `probed` | The command ran at all. |
| `answered` | ...and it exited zero, and its output came back. |
| `error` | Why it did not answer, in the words `api['error']` uses, naming an abandoned operation by its uuid. `None` when it answered. |
| `unmatched_nodes` | The sorted names of Kubernetes nodes which no node entry accounts for, typically the node object of an instance deleted out of band. A list, `[]` for none, and `None` when the probe did not answer. A node name two entries share is not listed, because an instance accounts for it. |

Readings are raw and `health()` stores nothing, as for `signals`; the
caller holds the baseline.

#### Output too long to return inline

Shaken Fist returns a command's output inline only up to 10 KiB, and
stores anything longer as a blob. The Kubernetes probe prints about 70
characters per node and about 80 per OOM-killed container, more with
long names, so it crosses that at about 140 nodes, or a hundred or so
OOM-killed containers; the `api` probe's `kubectl get nodes` table
crosses it at a similar cluster size. `health()` reads such a probe's
output from its blob, for every probe -- `api`, the Kubernetes probe and
each node's signals -- and whatever the command's exit code, so a large
cluster reads the same as a small one.

Reading a blob is one more API round trip, which the shared probe budget
does not bound, so it is made only for a probe whose result names a
blob; a probe answering inline costs what it always did. The read is
capped at 1 MiB (`COMMAND_OUTPUT_LIMIT_BYTES`), because the output
comes from a node and a node may be compromised. That holds Kubernetes'
supported ceiling of 5000 nodes with room for over a thousand OOM-killed
containers at maximum name lengths, or several thousand typical ones.

A probe whose output could not be read has not answered: `answered` is
`False`, `stdout` is `None`, `probed` stays `True` because the command
did run, and `error` names the probe, the blob and the reason, which is
one of:

* it printed more than the 1 MiB `health()` reads. The output is not
  truncated and parsed, because a pod list cut short reads as fewer
  kills and a node list as nodes that never registered;
* the blob could not be read, with the API's answer, such as a
  `ResourceNotFoundException`, or with the transport error when the
  connection dropped part way through the read, such as a
  `ChunkedEncodingError`; or
* the blob is not valid UTF-8, which Shaken Fist does not write.

None of these is read as empty output, which would report every node
unregistered and nothing killed, and none raises. A probe which also
exited non-zero says both, as in `... exited 1 and printed more than
...`. A tenant who can create pods can still push the Kubernetes probe
past the cap and so make `healthy` false, but that takes thousands of
OOM-killed containers rather than two dozen, and the report says why.

A probe's `stderr` is read from its blob the same way and under the same
cap. When it cannot be read, `stderr` is a note in place of the output,
`(stderr not shown: the command ...)`, naming the blob and the reason,
rather than `None`, which would read as a command that said nothing.

#### What `healthy` requires

The top level `healthy` is true when all of these hold:

1. the cluster finished being built (it is not `interrupted`);
2. every node exists, is `created` and has a ready agent -- every node's
   own `healthy`;
3. the k3s API answered (`api['answered']`);
4. the Kubernetes probe answered (`kubernetes['answered']`); and
5. every node's `kubernetes['ready']` is `'True'`.

`'Unknown'` is not Ready, and neither is a node that is not registered, a
node that could not be matched, or a readiness the probe could not read.
Terms 4 and 5 were added by
[shakenfist/client-python-k3s#76](https://github.com/shakenfist/client-python-k3s/issues/76):
before them, a cluster whose kubelets were all `NotReady` reported
healthy, and callers branching on `healthy` or `--strict` had to add
their own `kubectl wait`. This is a change to what `healthy` means for
existing callers. `create()` and `expand_workers()` wait for their nodes
to be Ready (see above), so creating and then checking does not race.

A node's own `healthy` does **not** take `ready`. It is Shaken Fist's
view of the instance, and it is also what decides whether the node's
agent is asked for `signals`, and a `NotReady` kubelet beside a working
agent is exactly the node whose signals are worth reading. A cluster can
therefore be unhealthy while every node entry is healthy, and each
node's `kubernetes` says why.

Not folded in, and reported instead: pressure conditions (a node under
pressure is degraded rather than down, and whether that matters depends
on the workload), `oom_killed` (history cannot be judged without a
baseline) and `unmatched_nodes` (a stale node object is debris, not a
broken cluster). `signals` also never affects `healthy`.

## Worked example

This creates a one-node cluster, fetches its kubeconfig, and deletes
it again, with output collected rather than printed:

```python
from shakenfist_client_k3s.client import make_client
from shakenfist_client_k3s.cluster import Cluster
from shakenfist_client_k3s.progress import CollectingReporter

client = make_client()
reporter = CollectingReporter()
cluster = Cluster(client, 'mycluster', client.namespace, reporter=reporter)

cluster.create(control_plane_count=1, worker_count=1, metal_address_count=1)
kubeconfig = cluster.get_kubeconfig()
cluster.delete()

# Nothing above wrote to sys.stdout, or to the process's stdout
# behind its back. Everything either of them said is here.
print(reporter.getvalue())
```

No call here writes anything to `sys.stdout`; a caller that owns
stdout for its own output (an Ansible module's JSON result, in
particular) can run any of them and keep it that way. That includes
`delete()`, which used to be an exception: its kubectl calls ran
with no captured output, so the child process inherited file
descriptor 1 and kubectl's own lines reached the real stdout
directly, bypassing both `sys.stdout` and the reporter. They now
capture their output, and what kubectl says arrives through the
reporter (at debug level) or, on a failure, on the `KubeconfigError`
it raises.

`reporter.getvalue()` holds the same numbered-phase, per-node
progress text `sf-client k3s create` prints, for example:

```
[1/9] Creating node network
  created k3s-mycluster-node (uuid ...)
...
[7/9] Waiting for 3 nodes to become Ready
...
[9/9] Setting up longhorn version 1.6.0
Cluster mycluster is ready (... total)
```

The total follows what the call actually does, so the command line's
ten-phase create becomes nine here: the example above did not ask
for `write_kubeconfig`, so there is no `Updating local kubeconfig`
phase to count.

This exact call sequence -- `Cluster(...)`, `create()`,
`get_kubeconfig()`, `delete()`, with a `CollectingReporter` -- is
verified in `LibraryTestCase.setUp()` in
`shakenfist_client_k3s/tests/test_library_api.py`, against a
scripted fake client (`tests/fakes.py`) with `subprocess.run` and
`time.sleep` mocked and `primitives.get_k3s_release()`/
`get_longhorn_release()` patched directly. Mocking
`requests.request` alone is not enough to reproduce this: those two
release lookups are called as plain functions in the test, so
patching them is what keeps the lookup from reaching the real k3s
update API and the Longhorn chart index; `requests.request` itself is
never touched. Running the sequence against a real Shaken Fist
namespace needs nothing more than the real client `make_client()`
returns, as shown above; there is no other setup and no Click
context to fabricate.
