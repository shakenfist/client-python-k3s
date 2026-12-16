# Using the k3s command group

The plugin registers itself with `sf-client` through the
`shakenfist_client.plugin` entry point, so once it is installed the
`k3s` command group appears automatically. `sf-client k3s --help`
lists everything below.

Every command takes `--namespace`. Without it the client's own
namespace is used; an administrator can name a different one to work
on a cluster they do not own.

The root `sf-client` options are a separate thing, and two of them
matter here. The connection options -- `--apiurl`, `--key` and
`--namespace` -- configure the client these commands use, so the cloud
they talk to and the namespace referred to above both follow what you
pass there. The root `--async` has no effect on `k3s` commands: each
one runs its own wait loops and reports progress as it goes, so the
client is always asked not to block on the command's behalf.

Where a command runs several things on one node, they are fate shared.
Each is submitted with a dependency on the one before it, so the rest
of that node's sequence is abandoned rather than run when the operation
before it never finished -- a side channel which wedged, a deadline or
progress timeout which fired, or a cascade from further up the
sequence. Read that precisely: a command which ran and exited non-zero
*did* finish, so the commands behind it still run, and the failure is
reported when the wait ends, with its exit code and output, as it
always was. Nodes are independent of each other, so a failure on one
abandons nothing on another and a fan out across a cluster stays
concurrent.

Against a Shaken Fist which does not advertise
`agentoperation-dependencies` the commands are run exactly as earlier
releases ran them, unchained, and a line says so once per command list:

```
Not fate sharing these commands: this Shaken Fist does not advertise agentoperation-dependencies.
```

That is a note rather than a failure. The cluster is built the way it
always was; what is missing is the abandonment above.

## Cluster lifecycle

### `create NAME`

Builds a cluster and, unless `--no-kubeconfig` is given, leaves it in
`~/.kube/config` as the current context on success.

| Option | Default | Meaning |
|--------|---------|---------|
| `--control-plane-count` | 1 | Control plane nodes, at least 1. More than one gives a highly available control plane. |
| `--worker-count` | 2 | Worker nodes, at least 0. |
| `--metal-address-count` | 5 | Floating addresses, at least 0, routed into the cluster network for MetalLB to hand out. Accepted but ignored when `--no-metallb` is given. |
| `--network` | (a new one) | Join a pre-existing Shaken Fist network instead of creating one for this cluster. |
| `--release-channel` | `stable` | A k3s release channel. `stable`, `latest`, or a version-pinned channel such as `v1.26`. |
| `--refresh-version-cache` | off | Re-query the k3s and Longhorn release APIs instead of using the cached answers. |
| `--sshkey` | none | A public key to place on every node, for debugging. |
| `--metallb` / `--no-metallb` | on | Install MetalLB for load balancer addresses. |
| `--longhorn` / `--no-longhorn` | on | Install Longhorn for persistent storage. |
| `--kubeconfig` / `--no-kubeconfig` | on | Merge the new cluster into `~/.kube/config`; see below. The cluster's own kubeconfig is recorded either way and is always available from `getconfig`. |
| `--manifest PATH` | none | Stage a local manifest into the cluster on first start. Repeatable; see below. |
| `--control-plane-cpus` | 2 | vCPUs for each control plane node. A positive integer. |
| `--control-plane-memory` | 2048 | RAM, in MB, for each control plane node. A positive integer; see "Sizing", below. |
| `--control-plane-disk` | 50 | Disk, in GB, for each control plane node. A positive integer. |
| `--worker-cpus` | 2 | vCPUs for each worker node. A positive integer. |
| `--worker-memory` | 2048 | RAM, in MB, for each worker node. A positive integer. |
| `--worker-disk` | 50 | Disk, in GB, for each worker node. A positive integer. |
| `--server-config PATH` | none | A YAML mapping of k3s configuration keys, applied to every control plane node. A few keys the plugin depends on are refused; see "k3s configuration", below. |
| `--agent-config PATH` | none | A YAML mapping of k3s configuration keys, applied to every worker, including workers added later by `expand-workers`. A smaller set of keys is refused for the agent role; see "k3s configuration", below. |

Each node is a Shaken Fist instance on a Debian 12 base image, with a
floating address and the `sf-agent2` side channel enabled. Nodes
default to 2 vCPUs, 2048 MB of RAM and a 50 GB disk in both roles, and
the six sizing options above change that per role. The sizes are
recorded when the cluster is created, and `expand-workers` builds new
workers at the size the cluster recorded. A full create is 15-25
minutes, and reports numbered phases with per-phase elapsed times as
it goes.
Skipping MetalLB, Longhorn or the local kubeconfig update also skips
that phase's number, so a create that leaves all three out counts
fewer phases rather than reporting a phase it never runs.

`create` returns only once every node has registered with Kubernetes
and reports `Ready`, so `health` straight afterwards sees the nodes as
Kubernetes does rather than racing the last one's registration. The
wait comes after k3s is installed on every node and before MetalLB and
Longhorn, and is a phase of its own (`Waiting for N nodes to become
Ready`). The nodes are waited for together: they get about two
minutes to register and five more to become `Ready`, however many
there are, which keeps the wait inside the ten minutes Shaken Fist
allows an agent command. A node that does not make it fails the
`create`, naming the node, and leaves an interrupted cluster (see
below). Its kubeconfig has
already been recorded by then, so `getconfig` still gives you what you
need to ask Kubernetes why the node is not `Ready` before you delete
it.

#### Cluster names and counts

`NAME` may contain only ASCII letters, digits and hyphens, must start
and end with a letter or digit, and may be at most 48 characters
long. Mixed case is accepted. The name becomes part of every node's
Shaken Fist instance name, `k3s-NAME-node-SERIAL`, which must be a DNS
host name of at most 63 characters; 48 leaves room for the prefix and
for serials up to five digits, so a cluster which was legal to create
can still grow. A name which breaks the rule is refused before
anything is built, rather than at the first instance create, which
would leave an interrupted cluster behind. Only `create` applies this
rule: a cluster that already exists under some other name keeps
working with every other command.

The names `k3s_version_cache` and `longhorn_version_cache` are refused
by every command, because they collide with the keys the release caches
use in the namespace's metadata.

The counts are checked the same way, and a boolean or a value that is
not an integer is refused. `expand-workers` and `expand-addresses`
require a count of at least 1, because 0 or less asks for nothing.

The size options below are checked by the library rather than by
Click, so an out-of-range size exits 1 with the library's message, like
every other refusal, rather than Click's exit 2 usage error. A refused
`create` does not create the `--namespace` namespace.

#### Sizing

A realistic floor for a control plane node is 4096 MB of RAM. On a
cluster built at exactly 2 vCPUs and 2048 MB, the k3s server process
alone held about 709 MB resident. A burst of pod creations then drove
the node into a global out-of-memory condition which killed Longhorn
and Traefik and took the API server down for about 30 seconds. That
is not reliably reproducible, because it depends on how recently k3s
restarted, so 2048 MB runs a control plane rather than one that holds
up under load.

The plugin deliberately validates only that each size is a positive
integer. A hard minimum would be a guess about workloads, and some
clusters will carry very little. The default stays at 2048 MB so that
existing invocations build what they built before; pass
`--control-plane-memory 4096` (or more) for a control plane you intend
to rely on.

#### k3s configuration

`--server-config` and `--agent-config` each take the path of a YAML
file holding a single mapping of k3s configuration keys, spelled as
k3s's own `config.yaml` spells them. The server file is applied to
every control plane node and the agent file to every worker. Neither
is interpreted: keys are not checked against k3s's flags, and k3s logs
and ignores a key it does not recognise for the role. An empty file
means no configuration. A file which uses a YAML alias (`*name`, which
`<<:` merge keys need too) is refused, because a few hundred bytes of
nested aliases expand to gigabytes. Both mappings are recorded in the
cluster's metadata, which is how `expand-workers` gives a new worker
the agent configuration the cluster was created with.

Each node gets up to three files in `/etc/rancher/k3s/`, all written
before the k3s installer first runs, and k3s reads them in this order:

1. `config.yaml` holds what the plugin sets or defaults for the node.
   On a server that is the kubeconfig mode, the floating API address as
   a SAN, `cluster-init` on the first server only, and the control
   plane taint (below). On a worker it is a single comment line.
2. `config.yaml.d/50-sf-client-k3s.yaml` holds your file, re-dumped as
   YAML. It is written only when the mapping is not empty.
3. `config.yaml.d/90-sf-client-k3s-enforced.yaml` holds what must
   survive your file. Today that is `disable+: [servicelb]`, on servers
   only, and only when MetalLB is installed.

k3s's merge rule is that a key in a later file replaces the same key
in an earlier one, unless the later key ends in `+`, in which case it
appends. So your file can replace any default the plugin wrote in
`config.yaml`, and a list key written with `+` adds to it. This is why
the servicelb disable lives in the last file: `disable: [traefik]` in
your file yields traefik and servicelb both disabled. The servicelb
disable is the one plugin default a caller cannot override; a caller
who wants servicelb wants `--no-metallb`. Disabling Traefik also
removes the `AdditionalAssignFailed ... PreferDualStack` log noise
from `metallb-controller`, which comes from Traefik's Service.

Keys the plugin sets, or depends on k3s leaving at its default, are
refused before anything is built. A trailing `+` does not get round
this, because on a string key `+` appends to the plugin's value.

| Role | Refused keys | Why |
|------|--------------|-----|
| server | `cluster-init` | The plugin sets it on the first server, which makes that node the embedded etcd cluster the others join. |
| server | `data-dir` | The plugin reads the join tokens and stages manifests under `/var/lib/rancher/k3s`. |
| server | `https-listen-port` | Extra servers and workers join through port 6443. |
| server | `node-name`, `with-node-id` | `remove-worker` finds a k3s node by its lowercased instance name, and a fixed name would be shared by every node. |
| server | `server`, `token`, `token-file` | The plugin joins extra servers to the first one itself. |
| server | `tls-san` (bare) | It would replace the floating API address the plugin put there. Write `tls-san+` to add SANs. |
| server | `write-kubeconfig`, `write-kubeconfig-mode` | Every `kubectl` and `helm` command, and the credential fetch, read `/etc/rancher/k3s/k3s.yaml`, and the plugin sets its mode. |
| agent | `data-dir`, `node-name`, `with-node-id`, `server`, `token`, `token-file` | As for servers: every node keeps the same layout, and the plugin joins and names workers itself. |

k3s's one-letter aliases for these keys are refused in the same way:
`d` (`data-dir`), `s` (`server`) and `t` (`token`) in both roles, and
`o` (`write-kubeconfig`) on servers. So is any key containing `=`,
because k3s reads only the part before the `=` as the key's name.

Other things to know:

- Control plane nodes are tainted
  `node-role.kubernetes.io/control-plane:NoSchedule` by default, in
  `config.yaml`, when the cluster has at least one worker. Put
  `node-taint: []` in `--server-config` to remove the taint, or
  `node-taint+: [key=value:NoSchedule]` to add another taint to it.
- A cluster created with `--worker-count 0` is not tainted. MetalLB's
  controller and Longhorn do not tolerate the taint, so tainting the
  only node would make MetalLB's rollout wait fail. That cluster stays
  untainted after `expand-workers` adds workers.
- The files are written only when a node is installed. Changing a
  cluster's recorded configuration afterwards is not supported, and
  nothing rewrites a running node.
- Every `create` refuses a k3s release older than `v1.21.1+k3s1`,
  whether or not a configuration was given, because older releases
  silently ignore the drop-in directory or the `+` suffix. The channels
  that still resolve to such a release (`v1.16` to `v1.20`, `testing`)
  are ones Longhorn's chart already refuses. `expand-workers` does not
  check.
- A bad file, a refused key, a release that is too old, or a failed
  k3s or Longhorn release lookup is reported before anything is built
  or the cluster's name is registered.
- Both mappings are stored in the cluster's metadata, printed by
  `show`, and written to each node as a file whose mode follows the
  node's umask. k3s accepts credentials inline as keys
  (`etcd-s3-secret-key`, `agent-token`, a `datastore-endpoint` with a
  password in it), so keep them out of these files; `delete -v`
  redacts both mappings, but nothing else does.
- The refused keys protect the plugin's own operations. They are not a
  security boundary: whoever writes either file controls the security
  of every node in that role (`kube-apiserver-arg` alone can turn off
  the API server's authentication), which is no more than the
  cluster's owner can already do. A tool which accepts configuration
  from someone it trusts less than that must apply its own allowlist
  of keys.

An example for an OpenStack-Helm deployment. `servers.yaml` keeps
Traefik out of the way, labels the control plane nodes, and removes the
default taint:

```yaml
disable: [traefik]
node-label: [openstack-control-plane=enabled]
node-taint: []
```

and `agents.yaml` labels the workers as compute nodes:

```yaml
node-label: [openstack-compute-node=enabled, openvswitch=enabled]
```

```
sf-client k3s create mycluster \
    --server-config servers.yaml --agent-config agents.yaml
```

The servers end up with traefik and servicelb both disabled, and
untainted. Without `node-taint: []` they would keep the default taint,
and OpenStack-Helm's charts ship their control plane toleration
disabled, so every OpenStack service labelled for the control plane
would stay Pending. Enabling that toleration in each chart is the
alternative.

**Behaviour changes.** These apply to every new cluster, whether or not
the options above are used, and existing clusters are untouched:

- servicelb is disabled whenever MetalLB is installed.
- Control plane nodes are tainted when the cluster has workers, so
  ordinary workloads schedule only on workers.
- With the default one control plane node and two workers, Longhorn now
  has two storage nodes rather than three. Its default replica count
  is 3, so a new volume runs degraded with two replicas until a third
  node is added.
- k3s releases older than `v1.21.1+k3s1` are refused, as described
  above.

#### Local kubeconfig and manifests

With `--kubeconfig` (the default), the local kubeconfig is written
directly if `~/.kube/config` does not exist. If it does, the merge
shells out to `kubectl config view --flatten`, so a local `kubectl` is
required for that path; without one the create stops after the
cluster is built and tells you to fetch the credentials with
`getconfig`. With `--no-kubeconfig`, none of this runs and
`~/.kube/config` is left untouched.

`--manifest` stages a local file, unmodified, into the new cluster's
k3s auto-apply directory (`/var/lib/rancher/k3s/server/manifests/` on
the first control plane node) before k3s is installed there, so k3s
applies it itself the first time the server starts:

- Only files ending in `.yaml`, `.yml` or `.json` are accepted; k3s's
  own deploy controller only ever looks at those three suffixes, and
  anything else would be copied onto the node and then silently
  ignored.
- Nothing is templated, and the order manifests are applied in is
  k3s's business, not this command's. A payload that needs either
  belongs in a Helm chart installed afterwards instead.
- Two manifests sharing a filename are refused before anything is
  built (instances included), because the destination filename is the
  source basename and the second write would silently replace the
  first on the node.
- A file that cannot be read, cannot be decoded as UTF-8, does not
  parse, or contains a line that collides with the internal transfer
  marker is refused the same way. Manifests are read as UTF-8
  regardless of the locale the command runs under, which is what YAML
  and JSON both specify; a file in some other encoding is refused
  rather than mis-decoded into something the cluster would then apply.
- Whether a file is checked as JSON or as YAML is decided by its
  content, not its name, because that is how k3s decides: leading
  whitespace aside, a file starting with `{` goes to k3s's JSON
  decoder untouched and anything else through its YAML parser. So a
  tab indented `.json` manifest is accepted -- YAML forbids tabs for
  indentation and JSON does not -- and a `.yaml` file that is really
  JSON is accepted as JSON.
- The filename must be a plain one: letters, digits, dots, underscores
  and hyphens, starting with a letter or a digit. The filename is
  interpolated into the command that writes the file on the control
  plane node, so this is about the name rather than the content. The
  directory the file came from is not carried along -- the destination
  is the basename -- so `--manifest ~/work/net/policy.yaml` lands as
  `policy.yaml`.
- k3s ships its own manifests in the same directory --
  `traefik.yaml`, `coredns.yaml`, `local-storage.yaml` and `ccm.yaml`
  as of the k3s versions current when this was written -- and
  reapplies them on every start. Naming a manifest one of those
  filenames is not refused, because the list is version specific and
  would go stale into false refusals, but k3s will overwrite it rather
  than the other way around. Pick a filename that does not collide.

A `create` for a name already holding a cluster is refused. If that
name belongs to a working cluster the error just says the name is
taken; if it belongs to a cluster an earlier `create` never finished
building, the error instead names the state it was left in and points
at `sf-client k3s delete NAME` as the way to clear it, because there is
no way to resume a half built cluster -- only to remove it and start
again. `show` and `health` (below) report a cluster in that state
rather than refusing, and `expand-workers`, `remove-worker` and
`expand-addresses` refuse to run against one for the same reason
`create` refuses to build over it: the operation needs a first control
plane node and a join token that an interrupted build may never have
recorded.

`create` does every check that can fail -- its arguments, the ssh key
file, the k3s and Longhorn release lookups, and a `--network` it was
asked to borrow -- before it writes anything. It then writes the
cluster's own metadata document, in state `initial`, before it adds the
name to the namespace's cluster list, and records the node network's
uuid as soon as it has allocated one. So every way a `create` can stop
leaves a document describing what it had built, and `sf-client k3s
delete NAME` cleans all of them up. A `--network` that does not exist
is refused up front, before anything is built.

`delete` writes in the other direction, and deliberately so: it
releases the name from the cluster list first and removes the metadata
document second, so a `delete` killed between them leaves a metadata
document whose name is already free. Running `delete NAME` again
finishes the job -- the instances and the network it had already
removed stay removed.

Versions of this plugin before that change could leave a name in the
cluster list with no metadata document behind it, either because a
`create` was killed between listing the name and writing its state, or
because a `delete` removed the document before it released the name.
`delete NAME` now frees such a name. Nothing records what that cluster
had, so it deletes an orphaned `k3s-NAME-node` network if it finds one
in the namespace by name -- unless another cluster's metadata records
that network as its own, in which case the network is left alone and the
message names the cluster that records it. If the server cannot look
networks up by name in a namespace it says so and tells you to find the
network with `sf-client network list` and remove it yourself.
`delete NAME` on a cluster which does have recorded state also finds and
removes a network a `create` allocated but stopped before recording, so
a `create` stopped at any point is cleaned up by one `delete`. `create`
refuses such a name as an interrupted cluster of unknown state, and
`show`, `health`,
`get-kubeconfig`, `expand-workers`, `remove-worker`, `expand-addresses`
and `update-os` report that the name is listed without any recorded
state and tell you to run `delete NAME`.

### `delete NAME`

Deletes every instance in the cluster, unroutes its floating
addresses, deletes the node network if `create` made it, and removes
the cluster's namespace metadata. It then removes the cluster's
entries -- a user, context and cluster named `NAME.NAMESPACE` -- from
`~/.kube/config`, unless `--no-kubeconfig` is given, in which case
that step is skipped and a local `kubectl` is not needed.

The cleanup acts on `~/.kube/config` whatever `KUBECONFIG` says,
because that is the file `create` writes. If the file does not exist
there is nothing to remove, and `kubectl` is not run. Otherwise it
names the file with `kubectl --kubeconfig`, reads the entries present
with `kubectl config view` and then runs
`kubectl config delete-context`, `delete-user` and `delete-cluster`
for each one by name, so it requires `kubectl` v1.20 or later
(`delete-user` arrived in v1.20.0: "Added get-users and delete-user
to the kubectl config subcommand (#89840)", in the Kubernetes
[CHANGELOG-1.20.md](https://github.com/kubernetes/kubernetes/blob/master/CHANGELOG/CHANGELOG-1.20.md)).
Any failure here -- no local
`kubectl`, or a `kubectl` call that fails -- comes after the cluster
itself has gone, so running `delete` again only reports that the
cluster does not exist. The error says which entries may remain and
gives the `kubectl --kubeconfig ~/.kube/config config delete-*`
commands that remove them by hand.

This also works on a cluster that never finished being built --
indeed it is the supported way to clear one: whatever nodes, network
and metadata an interrupted `create` managed to leave behind are
removed the same way, and a note is printed first saying the cluster
was interrupted rather than complete.

A network named with `create --network` is borrowed rather than
owned, so `delete` leaves it in place and only unroutes the addresses
this cluster routed into it. A cluster created before that
distinction was recorded is classified by its network's name: a
network `create` made is always named `k3s-NAME-node`, and only one
with that name is deleted.

### `expand-workers NAME [--worker-count N]`

Adds `N` more workers (default 2, at least 1) to a running cluster. Existing
nodes are untouched. Refuses to run against a cluster that never
finished being built; see `create`, above. New workers are built at
the worker size the cluster recorded when it was created, and are
given the `--agent-config` the cluster recorded, as a drop-in written
before k3s is installed on them. A cluster created before this
existed recorded none, so its new workers get no drop-in. The release
floor is not checked here.

Like `create`, it returns only once the new workers have registered
with Kubernetes and report `Ready`, waiting for those workers and no
others. A new worker that does not become `Ready` in time fails the
command, naming the node. The cluster is still a working cluster
afterwards, and the new worker stays in its records, so `health`
reports it and `remove-worker` can take it out.

### `remove-worker NAME --worker UUID [--worker UUID ...]`

Removes one or more workers from a running cluster, by the Shaken
Fist instance UUID of each (`expand-workers` reports the UUID it
created for each new worker). `--worker` is required and repeatable:

```
sf-client k3s remove-worker mycluster \
    --worker 3fa85f64-5717-4562-b3fc-2c963f66afa6 \
    --worker 7c9e6679-7425-40de-944b-e07fc1f90ae7
```

Every UUID given is checked against the cluster's worker list before
anything happens, so a typo in the last of three fails the whole
command rather than removing the first two and then failing. The same
is true of the node names: every one is resolved from its instance up
front, so a worker whose instance record cannot supply one is refused
before any other worker has been touched.

Each worker being removed is then drained (`kubectl drain
--ignore-daemonsets --delete-emptydir-data --timeout=300s`) and
removed from k3s (`kubectl delete node`) before its instance is
deleted, so that pods running on it are rescheduled rather than left
orphaned on a node object nobody will ever clean up. The workers not
named are left alone entirely.

Removing the last worker of a cluster is allowed -- a k3s server node
is schedulable, so a cluster with no workers still works.

`--only-if-empty` refuses a worker that still has work on it instead of
draining it. It is off by default, because `remove-worker` is an
imperative verb: asked to remove a worker, it removes that worker. A
caller shrinking a pool of workers wants the other answer, and the
drain does not provide it -- an unforced `kubectl drain` declines only a
pod no controller owns, and a pod owned by a ReplicaSet, a Job or a
custom resource is evicted and the drain exits 0.

The check is made per worker, as each one comes to be removed, not for
all of them up front like the uuid and node name validation above. So a
refusal on the third of three `--worker` options leaves the first two
removed; the message names the worker it stopped on and says so.

What counts as work is any pod that is not managed by a DaemonSet, is
not a mirror pod and has not already reached `Succeeded` or `Failed`. A
DaemonSet's pod goes with the node, a mirror pod is skipped by the
drain whatever flags it is given, and a finished pod -- the
`helm-install-*` Job pods a k3s cluster leaves behind, most often -- is
a record of work rather than work. Everything else counts, including a pod that is running
nothing at the time, because nothing a node's pod list shows
distinguishes an idle pod from one that has just been given something
to do.

The node is cordoned before its pods are listed, and that order is the
point of the option. A cordon closes the window for everything the
scheduler has not yet decided, which is the window a caller that
checks for itself and then calls `remove-worker` cannot close at all;
that is why this is an option here rather than something to do
outside.

A cordon is not a lock, and three kinds of pod can still arrive: one
created with `spec.nodeName` already set, which never goes through the
scheduler; one that tolerates the `node.kubernetes.io/unschedulable`
taint; and one the scheduler had already picked this node for when the
cordon landed, since it filters against a cache snapshot and the API
server does not re-check `spec.unschedulable` when it accepts the
binding. None of the three happens to a workload that did not set out
to do it, and the drain that follows evicts what it finds, as it did
before this option existed.

A refusal uncordons the node again, exactly as a refused drain does,
and prints what it found. That uncordon is unconditional: a worker an
operator had cordoned on purpose before the call is put back into
service by a refusal, because `remove-worker` does not read the node's
state before cordoning it and cannot tell its own cordon from somebody
else's. A caller that refuses as a matter of course -- a loop shrinking
a pool -- meets that every cycle, so do not cordon a worker to hold it
out of service while such a loop is running.

The reporter line below is the one that proves it. Progress output is
elided from this transcript; what is shown is that line and the error:

```
$ sf-client k3s remove-worker mycluster --only-if-empty \
    --worker 3fa85f64-5717-4562-b3fc-2c963f66afa6
...
k3s-mycluster-node-002 still has work on it, so it was not removed. Putting it back in service.
Worker k3s-mycluster-node-002 (instance 3fa85f64-5717-4562-b3fc-2c963f66afa6) of cluster mycluster still has a pod on it, so
it was not removed: arc-runners/runner-lxj65 (Running). Nothing on that node was changed,
and any worker removed before it still was.
$ echo $?
1
```

An answer the check cannot read is also a refusal, and is not read as
an empty node: output `kubectl` printed too much of to be read back, a
result that recorded no output at all, a result that recorded both an
inline stream and the blob long output is stored as, or a line that is
not one the Kubernetes API would have printed. Each says so and
removes nothing. A `kubectl` that exits non-zero fails the command, as
the drain's would.

A listing that ran and printed nothing is believed, and means a node
with no pods on it -- which is what a worker that has just joined has
until its DaemonSets' pods are scheduled, and what a cluster running
no DaemonSets has for good. Refusing an empty answer would refuse
those workers forever.

A drain also skips a mirror pod -- the copy the API server holds of a
static pod the kubelet runs from a manifest on disk -- whatever flags it
was given, and `--only-if-empty` skips one too, recognised the same way
the drain's own filter recognises it: by the `kubernetes.io/config.mirror`
annotation.

That is where the agreement ends. Against the drain this option's
removal runs -- `kubectl drain --ignore-daemonsets
--delete-emptydir-data` -- the two sets differ in three known ways. A
drain evicts a pod which has already finished, and `--only-if-empty`
does not count one. A drain declines a pod no controller owns unless it
is given `--force`, and `--only-if-empty` counts one. And a drain errors
on a pod whose DaemonSet has been deleted rather than passing over it,
where `--only-if-empty` exempts it along with every other DaemonSet
pod. With those two flags the sets agree about everything else, mirror
pods and DaemonSet pods and `emptyDir` pods and every ordinary
controller-owned running pod included.

A bare `kubectl drain`, with neither flag, differs in two more ways:
`daemonSetFilter` aborts on any running DaemonSet pod when
`--ignore-daemonsets` is absent, and `localStorageFilter` aborts on any
pod with an `emptyDir` when `--delete-emptydir-data` is absent, where
`--only-if-empty` counts neither.

"Managed by a DaemonSet" means the pod says so: it carries an owner
reference marked as its controller whose kind is `DaemonSet` and whose
apiVersion is `apps/v1`, the pair the drain's own filter compares
(`isControllerRefDaemonSet()` in `pkg/drain/filters.go`). Kubernetes
does not check that such a reference names an object that exists, so a
pod can claim one and be passed over. That is the same thing
`drain --ignore-daemonsets` trusts, and anyone able to create a pod on
the cluster is already inside the cluster.

A drain that cannot finish is bounded and undone. If a pod on the
worker has nowhere else to go -- a PodDisruptionBudget refuses the
eviction, an unmanaged pod would need `--force`, or the cluster has no
other node with room -- `kubectl drain` gives up after its timeout and
says which pod it could not move. Draining cordons the node as its
first act, so the command then uncordons it before reporting the
failure: a refused removal leaves the cluster as it found it rather
than one node short of schedulable capacity. The same applies to the
`kubectl delete node` that follows a drain that did succeed -- by then
the node is not only cordoned but empty, so a failure there is the one
that most needs putting back. If the uncordon fails as well, the
output says so and names the `kubectl uncordon` to run by hand; the
original reason is still what the command reports, because that is the
part you can act on.

One failure is not undone, because by then there is nothing left to
undo: an instance delete that fails after the node object is already
gone from k3s. The worker stays in the cluster's records, so `delete`
still destroys the instance and `health` still reports it, and the
output names the instance to delete by hand before running
`remove-worker` for it again. Dropping the record instead would leave
an instance running that no command here could see.

A worker whose instance has already been deleted out of band is
removed from the cluster's records rather than refused. There is no
node to drain and no instance to destroy, so both are skipped. This is
the only command that can clear such an entry, which `health` reports
as a node that no longer exists.

Refuses to run against a cluster that never finished being built; see
`create`, above.

Workers are named by instance UUID rather than by node name, which is
also what makes a mixed case cluster name work here: Shaken Fist
accepts a capital letter in an instance name and Kubernetes does not
accept one in a node name, so on a cluster called `MyCluster` the
instance `k3s-MyCluster-node-002` is the k3s node
`k3s-mycluster-node-002`. The drain uses the name k3s registered.

### `expand-addresses NAME [--address-count N]`

Routes `N` more floating addresses (default 2, at least 1) into the cluster
network and reconfigures MetalLB's pool to include them. Refuses to
run against a cluster that never finished being built; see `create`,
above.

Also refuses a cluster created with `--no-metallb`, before it routes
anything. There is nothing to reconfigure on such a cluster, and the
refusal is checked up front because the alternative is the worst shape
of failure: the addresses get routed and charged for, and the command
then fails looking for MetalLB workloads in a namespace that does not
exist, leaving the caller paying for addresses nothing can hand out.
Clusters created before this was recorded are treated as having
MetalLB, which they do.

### `update-os NAME`

Runs an OS package update on every control plane node and worker.
This does not update k3s itself. Unlike the other expansion commands
above, this one also runs on a cluster that never finished being
built: it updates whichever nodes exist and does nothing if there are
none, which is a truthful answer rather than a refusal.

## Inspection

### `list`

Prints the names of the clusters recorded in the namespace.

If the namespace's `orchestrated_k3s_clusters` value is not a list of
names, `list` and every command that reads the list refuse with an
error rather than guess. `sf-client namespace set-metadata` can only
store a string, which is how this happens. Write the key back through
the API as a JSON list of the namespace's cluster names, or remove it
with `sf-client namespace delete-metadata NAMESPACE
orchestrated_k3s_clusters`, which unlists every cluster without deleting
any of them.

### `show NAME`

Prints the cluster's namespace metadata: node UUIDs, the network, the
API addresses, the join address, the plugin version that created it,
the release versions in use, `node_sizes` (the vCPUs, memory in MB
and disk in GB of each role), and `server_config` and `agent_config`
(the mappings given to `--server-config` and `--agent-config`, as
structure rather than text). A cluster created before sizing existed
reports the defaults it was built at, which is exact because it could
only have been built at the default, and one created before the k3s
configuration options reports both mappings as empty, for the same
reason; nothing is written back to the cluster's metadata. A cluster
that never finished being built is shown rather than refused, with a
note pointing out that its `state` is not `created` and that `delete`
is how to clear it.

Note that the metadata includes the node token and the kubeconfig, so
the output is cluster-admin credentials. Do not paste it into a bug
report.

### `health NAME`

Reports the state of the cluster and of every node in it: for each
control plane node and worker, whether the Shaken Fist instance still
exists and its instance and agent state; what Kubernetes says of the
node (registered, `Ready`, pressure, OOM-killed containers); and
whether the k3s API answers, by running `kubectl get nodes` through the
first control plane node. It repairs nothing -- this is a report, not a fix -- and
by default exits 0 whatever it found, because producing the report is
what was asked for and it succeeded:

```
$ sf-client k3s health mycluster
Cluster mycluster in namespace default is healthy
  state: created
  nodes:
    [ok] k3s-mycluster-node-001 (3fa85f64-5717-4562-b3fc-2c963f66afa6, control plane): instance created, agent ready
        booted 2026-10-06T06:47:11Z, k3s active, 0 restarts, 0 OOM kills, 2702 of 3914 MiB available, etcd 138 MiB, snapshots 0 MiB
        kubernetes: Ready since 2026-10-06T06:48:02Z, no pressure
    [ok] k3s-mycluster-node-002 (7c9e6679-7425-40de-944b-e07fc1f90ae7, worker): instance created, agent ready
        booted 2026-10-06T06:50:41Z, k3s-agent active, 0 restarts, 0 OOM kills, 2173 of 2971 MiB available
        kubernetes: Ready since 2026-10-06T06:51:20Z, no pressure
            OOM killed: default/memory-hog-7d9f8b6c5-x2x7k hog at 2026-10-06T21:40:11Z, 2 restarts
  k3s API: answered on 3fa85f64-5717-4562-b3fc-2c963f66afa6
    NAME                     STATUS   ROLES                  AGE   VERSION
    k3s-mycluster-node-001   Ready    control-plane,master   10m   v1.30.2+k3s1
    k3s-mycluster-node-002   Ready    <none>                 9m    v1.30.2+k3s1
```

The indented line under each node is what that node reports about
itself: when it booted, whether k3s is running and how many times
systemd has restarted it, how many kernel OOM kills there have been
since boot, available memory, and on control plane nodes the size of
etcd and its snapshots. Nothing on it is judged -- there are no
markers and no thresholds, and it never changes whether the node or
the cluster is reported healthy -- because whether a number is a
problem depends on what the cluster is for. A reading the node could
not give is `unknown`, and a probe which ran but failed adds its reason
in parentheses at the end of the line. A node that could not be read
at all says `signals: not read` and why. The counts are cumulative
since boot, so compare against an earlier report to see what changed;
see [What `signals` reports](library-api.md#what-signals-reports) for
what each reading is and how to diff it.

The `kubernetes:` line beneath it is what Kubernetes says of that node,
read once through the first control plane node: `Ready since <time>`
(or `NotReady (False)` / `NotReady (Unknown)`, or `readiness unknown`
when it could not be read), then each pressure condition that is true
-- `MemoryPressure`, `DiskPressure`, `PIDPressure` -- or `no pressure`.
A pressure condition which is neither true nor false is named with
`unknown` beside it, and then the line does not say `no pressure`.
Each container whose latest termination was an OOM kill is a further
indented `OOM killed:` line naming the pod, container, time and the
pod's restart count. A node Kubernetes has no record of says
`kubernetes: not registered`. One that could not be read says
`kubernetes: not read` and why: the probe did not answer, the instance
no longer exists so there is no name to match, or another node has the
same name. After the `k3s API:` lines,
`Kubernetes: unmatched nodes a, b` names any Kubernetes node no
instance accounts for, and `Kubernetes probe: did not answer (...)`
says why every node was unread. As with signals, nothing is judged on
these lines apart from readiness (below), and the `OOM killed:` lines
are the latest termination of containers that still exist, not a count;
[What `kubernetes` reports](library-api.md#what-kubernetes-reports)
says how to tell a new kill from one already seen.

A cluster that never finished being built is reported here too, rather
than refused -- reporting on a broken cluster is what this command is
for -- so its `state` line names the state it was interrupted in
instead of `created`, and an instance the metadata names but which no
longer exists is reported as gone rather than failing the command.

The command never hangs, which matters most on exactly the clusters
it is for. The `kubectl get nodes` probe, the Kubernetes probe beside
it, and the signals read on each node, are only attempted when the node they would run on looks
able to answer -- the report has already read that node's instance and
agent state -- and they share a thirty second budget even then,
because a command queued against an instance whose agent is not
connected is accepted and then never runs. Each of those outcomes is
reported with the reason, on the `k3s API:` line, the `Kubernetes probe:`
line or the node's signals line, rather than waited on. The budget is only spent when
something is wrong: the probes run on every node at once, so a
healthy cluster waits for about as long as its slowest probe takes,
whatever its size. The budget bounds the waiting only: on top of it
come one Shaken Fist API round trip per node to read its instance, one
per probe to submit it, the reads of each probe, and one more for each
probe whose output was too long for Shaken Fist to return inline, so on
a slow Shaken Fist API the command can take longer than thirty seconds.
Output that long is read up to 1 MiB, which holds the 5000 nodes
Kubernetes supports with room to spare; a probe that printed more, or
whose output could not be read, did not answer and says why
([Output too long to return inline](library-api.md#output-too-long-to-return-inline)
has the details).

An abandoned run leaves operations queued: up to one per probed node,
plus the two `kubectl` reads against the control plane node. The
reason on the `k3s API:` or `Kubernetes probe:` line, or the node's
signals line, names that agent operation so it can be recognised later: until Shaken Fist's own deadline ends it, a
subsequent `expand-workers` or `update-os` waits for it along with
everything else. That is a delay in a later command,
not a failure of it -- those commands wait for every agent operation on
a node, because the next command must not race one still running, but
they only fail on the ones they submitted themselves. It is still worth
knowing about if you poll `health` in a loop against a cluster whose
agent is intermittently slow.

Pass `--strict` to exit 1 when the cluster is not healthy, which is
what makes `health` usable from a shell:

```
sf-client k3s health mycluster --strict || exit 1
```

The report is printed identically either way -- only the exit code
changes -- so one run gives both the text and the branch, and nothing
has to parse the output.

Be precise about what "healthy" means here. It is true when the cluster
finished being built, every instance the metadata names exists and has a
ready agent, `kubectl get nodes` on the first control plane node exited
zero, and Kubernetes reports every node `Ready`. A `NotReady` node, an
`Unknown` one, a node that has not registered, and a Kubernetes read that
did not answer therefore all make the cluster not healthy, which
`--strict` turns into exit 1. The `[ok]` marker beside each node is
still only Shaken Fist's view of the machine, so a cluster can be NOT
healthy with every node marked `[ok]`: look at the `kubernetes:` lines
for the reason. Pressure, OOM-killed containers and unmatched Kubernetes
nodes are reported and do not affect it, because whether they matter
depends on the workload. `create` and `expand-workers` wait for the
nodes they add to be `Ready` before returning, so `create` followed by
`health --strict` does not race the last node's registration. Up to
v0.2.0, `healthy` ignored readiness
([shakenfist/client-python-k3s#76](https://github.com/shakenfist/client-python-k3s/issues/76));
[What `healthy` requires](library-api.md#what-healthy-requires) is the
full list.

The default stays at "always 0" because "the cluster is unwell" and
"the health check could not run" are different answers, and a command
whose exit code conflates them is worse than one that reports neither.
A library caller reads `Cluster.health()`'s dictionary and does not
need either.

### `getconfig NAME`

Prints the cluster's kubeconfig on stdout, with the API server address
rewritten to the control plane's floating address and the cluster,
context and user all named `<cluster>.<namespace>`.

### `query-k3s-version CHANNEL` and `query-longhorn-version`

Print the version a release channel currently resolves to. Both read
the version cache held in namespace metadata; pass
`--refresh-version-cache` to re-query upstream. This is the same cache
`create` uses, so these are the commands to check what a create would
install.

Each Longhorn chart states the Kubernetes versions it supports, and
`create` installs the newest chart which supports the k3s release it
resolved, not simply the newest chart: Longhorn 1.13.0 needs Kubernetes
1.34 or newer, so a cluster on the `v1.33` channel gets 1.12.1. That
makes the Longhorn answer depend on the channel, so
`query-longhorn-version` takes `--release-channel` (default `stable`,
as for `create`) and says which k3s release it answered for. If no
Longhorn chart supports the release, `create` fails before anything is
built and says so; pass `--no-longhorn` to build without Longhorn. The
version `create` chose is recorded in the cluster's metadata as
`longhorn_version`, which `show` displays.

The k3s version comes from the k3s update API
(`https://update.k3s.io/v1-release/channels`), and the Longhorn version
from the index of Longhorn's Helm repository
(`https://charts.longhorn.io/index.yaml`), the same repository the
control plane node later installs the chart from. The lookups run where
`sf-client` runs, so that machine needs to reach both. Each gives up
after 30 seconds without an answer.

The cluster's nodes do not ask the update API anything. Each node's
installer is given the exact release the lookup resolved to
(`INSTALL_K3S_VERSION`), and downloads it from GitHub's k3s release
assets, so a node needs to reach `https://get.k3s.io` and GitHub but
not `update.k3s.io`.

An answer is cached for 24 hours. From 0.3.0, when the cache has
expired and the upstream cannot answer, the expired copy is used
instead and a warning says so, naming the upstream, what went wrong and
when the copy was fetched:

```
The k3s release cache could not be refreshed from https://update.k3s.io/v1-release/channels, so the copy fetched at 2026-10-10 06:12 UTC (31h48m ago) is being used instead. The next lookup will try again. The refresh failed with:
Unable to determine latest k3s release version
    GET https://update.k3s.io/v1-release/channels
    failed: ...
```

"Cannot answer" means a connection failure, a timeout, a certificate
which does not verify, a 5xx, a 408 or 429, or a 200 whose body is not
a usable channel list or chart index -- a captive portal or a proxy's
error page. Any other 4xx is not: a URL which has gone, or a proxy
which refuses or wants credentials, is something to fix rather than
wait out, so it fails as before. The copy is used as it is, so the
next lookup asks upstream again, and the first one to get an answer
replaces it. There is no limit on its age: an old channel map still
names a release that installs, just not the newest, and `create`
still refuses one older than the plugin supports (v1.21.1). A k3s copy
which does not name the requested channel cannot stand in for it, and
nor can a Longhorn copy with no chart the cluster's k3s release can
run, so those lookups fail with the upstream's error.

`--refresh-version-cache` never falls back. It asks for upstream's
answer, so when upstream cannot give one the command fails with the
error; run it again without the flag to use the cached copy.

## Where cluster state lives

There is no local state file. A cluster is described entirely by
Shaken Fist namespace metadata: one `orchestrated_k3s_cluster_<name>`
key per cluster, plus an `orchestrated_k3s_clusters` list and the two
release version caches. Any authorized client can therefore manage a
cluster somebody else created, and `~/.kube/config` is a convenience
rather than the record.
