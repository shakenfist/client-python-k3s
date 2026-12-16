import click
from datetime import datetime, timezone
from shakenfist_client import apiclient
import sys

from shakenfist_client_k3s import exceptions
from shakenfist_client_k3s import primitives
from shakenfist_client_k3s import progress
from shakenfist_client_k3s.cluster import Cluster, DEFAULT_NODE_SIZE, read_k3s_config
from shakenfist_client_k3s.cluster import validate_create_arguments


def _bind_namespace_context(ctx, namespace):
    """Build what a namespace scoped command needs.

    Returns the client, the resolved namespace and a reporter. The client
    is the one sf-client's root callback already built from --apiurl,
    --key and --namespace and left in the Click context. This plugin must
    not build its own: doing so discarded those options silently, leaving
    the configuration lookup to find credentials which may be for another
    cloud entirely. A KeyError on 'CLIENT' therefore means the group was
    invoked by something which is not sf-client, and naming the missing
    key is a better failure than quietly constructing a second client.

    The --namespace option is None unless the caller passed it, and the
    namespace is passed directly to API calls, so it must be defaulted to
    the client's own namespace here. That default now follows the
    operator's --namespace, because the client does.

    list, query-k3s-version and query-longhorn-version are namespace
    scoped rather than cluster scoped: they name no cluster, and the
    release lookups they call cache in namespace metadata. They therefore
    build no Cluster at all.
    """
    client = ctx.obj['CLIENT']

    # The orchestration runs its own wait loops and reports progress as
    # it goes, so this client must not block on our behalf.
    # async_strategy is read per call rather than at construction --
    # create_instance, delete_instance, allocate_network, _await_agentop
    # and _request_url all consult it -- and under sf-client's "pause"
    # default each of those would sit for up to a minute emitting
    # nothing before our reporter ever ran. Setting it here, rather than
    # building a second client, is what keeps the root's --apiurl, --key
    # and --namespace. Replace this with the per call or copy returning
    # API from shakenfist/client-python#404 once that ships, and raise
    # the shakenfist_client floor in pyproject.toml.
    client.async_strategy = apiclient.ASYNC_CONTINUE

    if not namespace:
        namespace = client.namespace
    return client, namespace, progress.Reporter(verbose=ctx.obj.get('VERBOSE', False))


def _bind_cluster_context(ctx, name, namespace):
    """Build the Cluster this command operates on.

    ctx.obj is read only now that the command bodies have moved onto
    Cluster: nothing in this module reads the client, the name or the
    namespace back out of the context, so they are no longer written into
    it either. VERBOSE is all that is left, and only to build the reporter.
    """
    client, namespace, reporter = _bind_namespace_context(ctx, namespace)
    return Cluster(client, name, namespace, reporter=reporter)


def _bind_new_cluster_context(ctx, name, namespace):
    """Build the Cluster create will build, making its namespace if needed.

    create is the only command which will create a namespace that does not
    exist yet, and it does so only when --namespace named one: with the
    option absent the namespace comes from the client and is known to
    exist, so nothing is looked up at all. That distinction is Click
    information -- whether an option was passed, rather than what it
    resolved to -- which is why it stays here rather than moving onto
    Cluster.create() with the rest of the body. A library caller creates
    the namespace itself.
    """
    client, resolved_namespace, reporter = _bind_namespace_context(ctx, namespace)
    if namespace:
        ns = client.get_namespace(resolved_namespace)
        if not ns:
            client.create_namespace(resolved_namespace)
            reporter.write('Created namespace %s\n' % resolved_namespace)
    return Cluster(client, name, resolved_namespace, reporter=reporter)


class GroupCatchClusterExceptions(click.Group):
    """Turn this plugin's exceptions back into the CLI behaviour they replaced.

    The orchestration raises K3sClusterException subclasses rather than
    exiting the process, so that an in process caller -- the Ansible
    module this plan exists for -- can fail structurally and keep stdout
    for its own JSON result. The command line still has to behave exactly
    as it did, exit code and message included, so this is where the two
    meet: one handler which prints the message the failing command used to
    print and exits 1. Click's Group.invoke() is what resolves and invokes
    the subcommand, so catching here covers every command, including any
    added later.

    The message goes to stderr, not the stdout it used to reach before
    this class existed. That earlier behaviour was never examined on its
    own merits: phase 1 introduced this handler to reproduce it exactly,
    deliberately deferring the fix so that phase's diff stayed about
    exceptions rather than output streams. An error belongs on stderr on
    ordinary Unix principle, and this package now has an extra reason --
    it is a plugin loaded into a larger CLI whose own error handler
    (GroupCatchExceptions in shakenfist_client.main, which logs through
    LOG.error() and so also lands on stderr) already does the same, so
    this handler matching it makes `sf-client`'s failures consistent
    regardless of which layer caught them.

    Nothing from shakenfist_client.apiclient is caught here. The parent
    CLI's GroupCatchExceptions already maps every API exception to its own
    error line and exit code, and that behaviour must survive untouched.
    """

    def invoke(self, ctx):
        try:
            return super(GroupCatchClusterExceptions, self).invoke(ctx)
        except exceptions.K3sClusterException as e:
            # Terminal output, deliberately not routed through a reporter:
            # this is the Click layer converting a raised exception back
            # into the error line and exit code the command used to
            # produce directly, on the process's own stderr.
            print(str(e), file=sys.stderr)
            sys.exit(1)


@click.group(cls=GroupCatchClusterExceptions,
             help=('k3s kubernetes cluster commands (via the '
                   'shakenfist-client-k3s plugin)'))
def k3s():
    ...


@k3s.command(name='list', help='List managed k3s clusters')
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can list clusters in a '
                    'different namespace.'))
@click.pass_context
def k3s_list(ctx, namespace=None, ):
    client, namespace, _ = _bind_namespace_context(ctx, namespace)

    for cluster in primitives.list_clusters(client, namespace):
        # Terminal output: this command's job is formatting the cluster
        # list for a human. A library caller calls
        # primitives.list_clusters() and gets the list itself.
        print(cluster)


@k3s.command(name='create', help='Create a new k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--control-plane-count', type=click.INT,
              help='The number of control plane nodes', default=1)
@click.option('--worker-count', type=click.INT, help='The number of workers',
              default=2)
@click.option('--metal-address-count', type=click.INT,
              help=('The number of floating addresses to route into the virtual '
                    'network for metallb to manage. Ignored if --no-metallb is '
                    'passed.'),
              default=5)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can create this cluster in a '
                    'different namespace.'))
@click.option('--network', type=click.STRING,
              help=('Specify a network here to add these nodes to a pre-existing '
                    'network. Otherwise one will be created for this cluster.'))
@click.option('--refresh-version-cache/--no-refresh-version-cache', default=False,
              help=('Force a refresh of the k3s version cache.'))
@click.option('--release-channel', default='stable',
              help=('Select a k3s release channel. Common choices include stable, '
                    'latest, and specific versions pre-pended with a v such as '
                    '"v1.26".'))
@click.option('--sshkey', type=click.Path(exists=True),
              help='An optional ssh public key to place onto instances.')
@click.option('--metallb/--no-metallb', default=True,
              help=('Install metallb for load balancer addresses. --metal-address-count '
                    'is ignored when this is off.'))
@click.option('--longhorn/--no-longhorn', default=True,
              help='Install longhorn for persistent storage.')
@click.option('--kubeconfig/--no-kubeconfig', default=True,
              help=('Add the new cluster to your local ~/.kube/config, merging it '
                    'into any existing configuration. Cluster credentials remain '
                    "available from 'sf-client k3s getconfig' either way."))
@click.option('--manifest', 'manifests', type=click.Path(exists=True),
              multiple=True,
              help=('A local .yaml, .yml or .json manifest to place in the new '
                    "cluster's k3s auto-apply directory, so that k3s applies it "
                    'when the cluster first starts. May be repeated. The file is '
                    'copied verbatim under its own name: nothing is templated, '
                    "and the order manifests are applied in is k3s's business "
                    "rather than this command's."))
@click.option('--control-plane-cpus', type=click.INT,
              default=DEFAULT_NODE_SIZE['cpus'],
              help='The number of vCPUs for each control plane node.')
@click.option('--control-plane-memory', type=click.INT,
              default=DEFAULT_NODE_SIZE['memory'],
              help=('The memory for each control plane node, in MB. 2048 runs a '
                    'control plane but does not hold up under load; 4096 or more '
                    'is recommended.'))
@click.option('--control-plane-disk', type=click.INT,
              default=DEFAULT_NODE_SIZE['disk'],
              help='The disk for each control plane node, in GB.')
@click.option('--worker-cpus', type=click.INT,
              default=DEFAULT_NODE_SIZE['cpus'],
              help='The number of vCPUs for each worker node.')
@click.option('--worker-memory', type=click.INT,
              default=DEFAULT_NODE_SIZE['memory'],
              help='The memory for each worker node, in MB.')
@click.option('--worker-disk', type=click.INT,
              default=DEFAULT_NODE_SIZE['disk'],
              help='The disk for each worker node, in GB.')
@click.option('--server-config', type=click.Path(exists=True, dir_okay=False),
              help=('A YAML mapping of k3s configuration keys, applied to every '
                    'control plane node. A few keys the plugin depends on are '
                    'refused. See docs/usage.md.'))
@click.option('--agent-config', type=click.Path(exists=True, dir_okay=False),
              help=('A YAML mapping of k3s configuration keys, applied to every '
                    'worker, including workers added later by expand-workers. '
                    'A few keys the plugin depends on are refused. See '
                    'docs/usage.md.'))
@click.pass_context
def k3s_create(ctx, name=None, control_plane_count=None, worker_count=None,
               metal_address_count=None,  namespace=None, network=None,
               refresh_version_cache=False, release_channel=None,
               sshkey=None, metallb=True, longhorn=True, kubeconfig=True,
               manifests=None, control_plane_cpus=None, control_plane_memory=None,
               control_plane_disk=None, worker_cpus=None, worker_memory=None,
               worker_disk=None, server_config=None, agent_config=None):
    # Everything create() can refuse without the API is refused before the
    # cluster context is bound, because binding creates the namespace when
    # --namespace names one that does not exist yet, and a refused create
    # should not leave a namespace behind. The configuration files are read
    # first, because what is checked is the mapping they hold. create()
    # makes the same checks again, by the same function, which costs
    # nothing and is what covers a library caller.
    parsed_server_config = None
    if server_config:
        parsed_server_config = read_k3s_config(server_config, 'server')
    parsed_agent_config = None
    if agent_config:
        parsed_agent_config = read_k3s_config(agent_config, 'agent')

    # click hands multiple=True options over as a tuple, and the library
    # takes a list: the parameter is documented as a list of paths, and a
    # library caller has no reason to be handed one shape by the CLI and
    # asked for another.
    checked = {
        'manifests': list(manifests or []),
        'control_plane_cpus': control_plane_cpus,
        'control_plane_memory': control_plane_memory,
        'control_plane_disk': control_plane_disk,
        'worker_cpus': worker_cpus,
        'worker_memory': worker_memory,
        'worker_disk': worker_disk,
        'server_config': parsed_server_config,
        'agent_config': parsed_agent_config,
    }
    validate_create_arguments(name, control_plane_count, worker_count,
                              metal_address_count, **checked)

    c = _bind_new_cluster_context(ctx, name, namespace)
    # write_kubeconfig defaults to False in the library and True here: the
    # command line's behaviour is unchanged, and a library caller does not
    # have its ~/.kube/config edited unasked. Decision 6 of the phase 3 plan.
    c.create(control_plane_count, worker_count, metal_address_count,
             network=network, refresh_version_cache=refresh_version_cache,
             release_channel=release_channel, sshkey=sshkey,
             install_metallb=metallb, install_longhorn=longhorn,
             write_kubeconfig=kubeconfig, **checked)


@k3s.command(name='query-k3s-version',
             help='Lookup the current version for a k3s release channel')
@click.argument('release_channel', type=click.STRING)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can control which namespace the '
                    'version cache is retrieved from.'))
@click.option('--refresh-version-cache/--no-refresh-version-cache', default=False,
              help=('Force a refresh of the k3s version cache.'))
@click.pass_context
def k3s_query_k3s_version(ctx, release_channel=None, namespace=None,
                          refresh_version_cache=False):
    client, namespace, reporter = _bind_namespace_context(ctx, namespace)

    target_release = primitives.get_k3s_release(
        client, namespace, reporter,
        force_cache_update=refresh_version_cache,
        release_channel=release_channel)
    # Terminal output: presentation of the looked up value. A library
    # caller calls primitives.get_k3s_release() and gets target_release.
    print(f'Release channel {release_channel} has {target_release} as its '
          'latest version.')


@k3s.command(name='query-longhorn-version',
             help='Lookup the current longhorn version')
@click.option('--release-channel', default='stable',
              help=('The k3s release channel to find a Longhorn version for, '
                    'as create takes it. Each Longhorn chart supports a range '
                    'of Kubernetes versions, so the answer depends on it.'))
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can control which namespace the '
                    'version cache is retrieved from.'))
@click.option('--refresh-version-cache/--no-refresh-version-cache', default=False,
              help=('Force a refresh of the k3s and longhorn version caches.'))
@click.pass_context
def k3s_query_longhorn_version(ctx, release_channel='stable', namespace=None,
                               refresh_version_cache=False):
    client, namespace, reporter = _bind_namespace_context(ctx, namespace)

    # The same two lookups create() makes, in the same order, so that this
    # answers what a create on this channel would install.
    k3s_release = primitives.get_k3s_release(
        client, namespace, reporter,
        force_cache_update=refresh_version_cache,
        release_channel=release_channel)
    target_release = primitives.get_longhorn_release(
        client, namespace, reporter,
        force_cache_update=refresh_version_cache,
        k3s_version=k3s_release)
    # Terminal output: presentation of the looked up value. A library
    # caller calls primitives.get_longhorn_release() and gets
    # target_release.
    print(f'Longhorn has {target_release} as its latest version for k3s '
          f'{k3s_release} (release channel {release_channel}).')


@k3s.command(name='getconfig', help='Get kubeconfig for an existing k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can fetch the kubeconfig for a '
                    'cluster in a different namespace.'))
@click.pass_context
def k3s_getconfig(ctx, name=None, namespace=None):
    c = _bind_cluster_context(ctx, name, namespace)

    # Terminal output: this command's result. A library caller calls
    # Cluster.get_kubeconfig() and gets the string itself.
    print(c.get_kubeconfig())


@k3s.command(name='show', help='Show details of a k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can alter clusters in a '
                    'different namespace.'))
@click.pass_context
def k3s_show(ctx, name=None, namespace=None):
    c = _bind_cluster_context(ctx, name, namespace)
    md = c.show()

    # Terminal output: this command's result, formatted for a human. A
    # library caller calls Cluster.show() and gets the metadata dict.
    print('Cluster metadata:')
    for k in md:
        print('    %s = %s' % (k, md[k]))


@k3s.command(name='health', help='Report the health of a k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can report on a cluster in a '
                    'different namespace.'))
@click.option('--strict/--no-strict', default=False,
              help=('Exit 1 when the cluster is not healthy, so that a shell '
                    'can branch on the result. The report is printed either '
                    'way; only the exit code changes.'))
@click.pass_context
def k3s_health(ctx, name=None, namespace=None, strict=False):
    c = _bind_cluster_context(ctx, name, namespace)
    report = c.health()
    _render_health(c.reporter, report)

    # Nothing is printed here. The report above has already said what is
    # wrong, in more detail than an exit code can, and a second line
    # saying the same thing would be one more thing for a caller parsing
    # this output to trip over. sys.exit() rather than a
    # K3sClusterException, because nothing failed: the command did what
    # it was asked and is reporting the answer in the one channel a shell
    # can read without parsing. That also keeps it out of
    # GroupCatchClusterExceptions, which prints str(e) for everything it
    # catches.
    if strict and not report['healthy']:
        sys.exit(1)


def _render_health(out, report):
    """Render Cluster.health()'s report for a human.

    This writes to the reporter rather than to print(), which the older
    commands in this module use. Those pre-date the reporter and their
    comments say so; there is no reason to add another bare print() now,
    and a health check is the command most likely to be run by something
    which is also using the process's stdout for its own output.

    Nothing here decides anything, and by default neither does its
    caller: an unhealthy cluster is reported and the command still exits
    zero, because producing the report is what was asked for and it
    succeeded. A library caller which wants to branch on the answer calls
    Cluster.health() and reads the dict, which is the whole point of
    decision 7 of the phase 3 plan; a shell caller which wants the same
    thing passes --strict, which changes the exit code and nothing else.
    The default stays as it is because "the cluster is unwell" and "the
    health check could not run" are different answers and an exit code
    which conflates them is worse than one which reports neither.
    """
    out.write('Cluster %s in namespace %s is %s\n' % (
        report['name'], report['namespace'],
        'healthy' if report['healthy'] else 'NOT healthy'))

    if report['interrupted']:
        out.write("  state: %s (interrupted: this cluster never finished being "
                  'built)\n' % report['state'])
    else:
        out.write('  state: %s\n' % report['state'])

    out.write('  nodes:\n')
    if not report['nodes']:
        out.write('    this cluster has no nodes\n')
    for node in report['nodes']:
        # 'control_plane' is the metadata's spelling, and is what the
        # report carries; create_and_await_instances() does the same
        # substitution for the same reason.
        role = node['role'].replace('_', ' ')
        marker = 'ok' if node['healthy'] else '!!'
        if not node['exists']:
            out.write('    [%s] %s (%s): this instance no longer exists\n'
                      % (marker, node['uuid'], role))
            _render_signals(out, node)
            _render_kubernetes(out, node, report.get('kubernetes'))
            continue
        # 'or' on the name for the same reason as on the agent state:
        # _node_health() reads every field with .get() so that a health
        # check cannot crash on the instance it most needs to report, and
        # the literal string None is not a name.
        out.write('    [%s] %s (%s, %s): instance %s, agent %s\n' % (
            marker, node['name'] or '(unnamed)', node['uuid'], role,
            node['state'], node['agent_state'] or 'not yet contactable'))
        _render_signals(out, node)
        _render_kubernetes(out, node, report.get('kubernetes'))

    api = report['api']
    if api['answered']:
        out.write('  k3s API: answered on %s\n' % api['instance_uuid'])
    else:
        out.write('  k3s API: did not answer (%s)\n' % api['error'])

    # kubectl's own output, which is the most useful thing in the report
    # when the API answered (it lists the k3s nodes and whether they are
    # Ready) and the explanation when it did not.
    for stream in ['stdout', 'stderr']:
        for line in (api.get(stream) or '').rstrip().split('\n'):
            if line:
                out.write('    %s\n' % line)

    # What the Kubernetes probe said about the cluster as a whole. Each
    # node's own readings are on its lines above; these two are the facts
    # which belong to no node. Neither is a judgement: a stale node object
    # is reported so that it cannot hide, and a probe which did not answer
    # is why every node above says 'not read'.
    kubernetes = report.get('kubernetes')
    if isinstance(kubernetes, dict):
        if not kubernetes.get('answered'):
            out.write('  Kubernetes probe: did not answer (%s)\n'
                      % (kubernetes.get('error') or 'unknown'))
        else:
            unmatched = kubernetes.get('unmatched_nodes')
            if isinstance(unmatched, list) and unmatched:
                out.write('  Kubernetes: unmatched nodes %s\n'
                          % ', '.join(_text(name) for name in unmatched))
    out.flush()


def _render_signals(out, node):
    """Write the one-line summary of a node's signals, if it has any.

    The line is indented further than the node line it belongs to, so that
    it reads as a property of that node and not as another node, and it is
    only ever a statement of what was read. Nothing is judged here: there
    are no markers and no thresholds, because whether 3 restarts or 200 MiB
    available is a problem depends on what the cluster is for, and the
    caller who knows that diffs the raw readings against a baseline (see
    docs/library-api.md). A reading which could not be taken is written as
    'unknown' rather than dropped, so the line keeps its shape and a
    missing reading is visibly missing, and the literal string None never
    appears.

    A report without 'signals' at all (from an older library, or a
    hand-built dict) is skipped rather than reported as an error, as
    nothing was probed and nothing is being claimed.

    The same reports are why every reading is checked for being the type
    health() documents before it is shown, and one which is not is
    'unknown' exactly as None is. The counts, the sizes and the boot time
    must be an int -- and not a bool, which Python counts as one, but which
    a report saying ``True`` OOM kills is not a count of -- and the unit and
    its state must be a string. Without that a boot time or size which
    went through JSON as a float, or was written as a string by a caller
    building the dict, raises TypeError from the arithmetic or from
    datetime and loses the whole report, or renders as a fractional MiB,
    and ``'3'`` restarts or ``True`` OOM kills render as if they were
    readings; a value the renderer cannot vouch for is not shown as one.
    """
    signals = node.get('signals')
    if signals is None:
        return

    if not signals.get('probed'):
        out.write('        signals: not read (%s)\n'
                  % (signals.get('error') or 'unknown'))
        return

    def mib(reading):
        return str(reading // 1048576) if _is_count(reading) else 'unknown'

    # The type checks mean only an int ever reaches the division, str() or
    # datetime, whoever built the report. Nothing the parser produces comes
    # near what str() refuses -- more than 4300 digits, on Python 3.11 and
    # later -- because it caps every reading at twenty digits, 2**64 - 1,
    # and the memory sizes it scales by 1024 gain four more at most. The
    # int checks, and mib() dividing before it calls str(), exist for the
    # hand-built report, which can hold anything: a float or a string is
    # 'unknown' rather than a TypeError or a fractional MiB, and a size is
    # shortened before it is turned into text rather than after. An int
    # thousands of digits long is not something health() can return, and
    # is not defended against beyond that. A timestamp is different, and
    # _utc_iso() says why.
    booted = _utc_iso(signals.get('booted_at'))

    readings = [
        'booted %s' % booted,
        '%s %s, %s' % (
            _text(signals.get('k3s_unit')), _text(signals.get('k3s_state')),
            _counted(signals.get('k3s_restarts'), 'restart')),
        _counted(signals.get('oom_kills'), 'OOM kill'),
        '%s of %s MiB available' % (
            mib(signals.get('memory_available_bytes')),
            mib(signals.get('memory_total_bytes')))]

    # etcd only exists on the control plane, so a worker's line is shorter
    # by design rather than by a failed reading.
    if node.get('role') == 'control_plane':
        readings.append('etcd %s MiB, snapshots %s MiB' % (
            mib(signals.get('etcd_bytes')),
            mib(signals.get('etcd_snapshot_bytes'))))

    line = ', '.join(readings)
    if signals.get('error'):
        line += ' (%s)' % signals['error']
    out.write('        %s\n' % line)


def _is_count(reading):
    """Whether a reading is an int, which a bool is not."""
    return isinstance(reading, int) and not isinstance(reading, bool)


def _text(reading):
    """A reading which is a string as itself, and anything else as 'unknown'."""
    return reading if isinstance(reading, str) else 'unknown'


def _count(reading):
    return str(reading) if _is_count(reading) else 'unknown'


def _counted(reading, noun):
    """A count and its noun, singular for exactly one.

    Plural for everything else: zero, other counts, and 'unknown', which
    reads as "an unknown number of restarts". _is_count() first, so that
    True is not one.
    """
    singular = _is_count(reading) and reading == 1
    return '%s %s%s' % (_count(reading), noun, '' if singular else 's')


def _utc_iso(reading):
    """Unix seconds as a UTC ISO 8601 time, or 'unknown' for anything which is not one datetime can hold.

    Explicitly UTC: the operator and the node are rarely in the same
    timezone and a bare local time would be wrong for one of them. A
    timestamp can be an int far past what datetime takes (the parsers
    accept twenty digits), which raises OverflowError, OSError or
    ValueError depending on the platform and where it overflows. That is a
    reading which cannot be shown rather than a reason to lose the whole
    report, so it is 'unknown', as one which could not be read is.
    """
    if not _is_count(reading):
        return 'unknown'
    try:
        return datetime.fromtimestamp(reading, timezone.utc).strftime(
            '%Y-%m-%dT%H:%M:%SZ')
    except (OverflowError, OSError, ValueError):
        return 'unknown'


def _render_kubernetes(out, node, probe):
    """Write the lines saying what Kubernetes reports of a node, if its entry has any.

    probe is the report's top level ``kubernetes``, which is where the
    reason a node was not read lives when the probe did not answer.

    This is written in the style of _render_signals(), and with the same
    rules: the lines are indented under the node's line, they state what
    was read and nothing is judged. A pressure condition is named when it
    is True and there are no thresholds, because whether a node under disk
    pressure matters depends on what the cluster is for. A value which is
    not the type health() documents is 'unknown', and the literal string
    None never appears. A report without 'kubernetes' on a node (from an
    older library, or a hand-built dict) is skipped, as nothing was probed
    and nothing is being claimed.

    A node can be unread for two different reasons, and the line says
    which, because "the probe did not answer" and "this node could not be
    matched" call for different next steps. When the probe did not answer
    the reason is the probe's own error. When it did, every other node
    has readings, so this node's are None because it has no name to match
    (its instance is gone), or because another node's name is the same once
    lowercased and nothing can say which kubelet the one Kubernetes node
    object belongs to. The renderer has only the report, so it tells the
    two apart by whether the entry has a name: health() gives no other way
    for a node to be unread under an answered probe.

    A pressure condition which is not 'True' or 'False' is not 'no
    pressure': 'Unknown' is the node controller having stopped hearing from
    the kubelet, and a condition the node does not report at all is None,
    and saying "no pressure" for either would be a claim. Each is named
    with 'unknown' beside it.
    """
    kubernetes = node.get('kubernetes')
    if not isinstance(kubernetes, dict):
        return

    if kubernetes.get('registered') is None:
        if isinstance(probe, dict) and probe.get('answered'):
            if not node.get('name'):
                reason = 'no instance name to match'
            else:
                reason = 'another node has the same name'
        else:
            reason = (probe.get('error') if isinstance(probe, dict) else None) or 'unknown'
        out.write('        kubernetes: not read (%s)\n' % reason)
        return

    if kubernetes['registered'] is not True:
        line = 'not registered'
    else:
        ready = kubernetes.get('ready')
        if ready == 'True':
            line = 'Ready'
        elif ready in ('False', 'Unknown'):
            line = 'NotReady (%s)' % ready
        else:
            line = 'readiness unknown'

        # No "since" for a Ready which has no time, and one for a time
        # which is there but cannot be shown.
        if kubernetes.get('ready_since') is not None:
            line += ' since %s' % _utc_iso(kubernetes['ready_since'])

        pressures = []
        for key, condition in (('memory_pressure', 'MemoryPressure'),
                               ('disk_pressure', 'DiskPressure'),
                               ('pid_pressure', 'PIDPressure')):
            status = kubernetes.get(key)
            if status == 'True':
                pressures.append(condition)
            elif status != 'False':
                pressures.append('%s unknown' % condition)
        line += ', ' + (', '.join(pressures) if pressures else 'no pressure')

    out.write('        kubernetes: %s\n' % line)

    # One line for each container whose latest termination was an OOM kill.
    # A node which is not registered can still have them, since pods are
    # filed under the node name they ran on, so these are not conditional
    # on the line above.
    oom_killed = kubernetes.get('oom_killed')
    if not isinstance(oom_killed, list):
        return
    for kill in oom_killed:
        if not isinstance(kill, dict):
            kill = {}
        out.write('            OOM killed: %s/%s %s at %s, %s\n' % (
            _text(kill.get('namespace')), _text(kill.get('pod')),
            _text(kill.get('container')), _utc_iso(kill.get('finished_at')),
            _counted(kill.get('restarts'), 'restart')))


@k3s.command(name='delete', help='Destroy a k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can alter clusters in a '
                    'different namespace.'))
@click.option('--kubeconfig/--no-kubeconfig', default=True,
              help=('Remove the deleted cluster from your local ~/.kube/config. '
                    'This is the counterpart of the same flag on create.'))
@click.pass_context
def k3s_delete(ctx, name=None, namespace=None, kubeconfig=True):
    # As with create's --kubeconfig, the library default is off and the
    # command line passes True, so this command behaves as it always has.
    _bind_cluster_context(ctx, name, namespace).delete(
        update_kubeconfig=kubeconfig)


@k3s.command(name='expand-workers', help='Add workers to a k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--worker-count', type=click.INT, help='The number of workers',
              default=2)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can alter clusters in a '
                    'different namespace.'))
@click.pass_context
def k3s_expand_workers(ctx, name=None, worker_count=None, namespace=None):
    _bind_cluster_context(ctx, name, namespace).expand_workers(worker_count)


@k3s.command(name='remove-worker', help='Remove workers from a k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--worker', 'workers', type=click.STRING, multiple=True,
              required=True,
              help=('The instance UUID of a worker to remove. Repeat the '
                    'option to remove more than one.'))
@click.option('--only-if-empty', is_flag=True, default=False,
              help=('Refuse to remove a worker which still has pods on it, '
                    'other than those of a DaemonSet, mirror pods and those '
                    'which have already finished. The node is cordoned before '
                    'its pods are listed, so nothing can be scheduled onto it '
                    'between the two.'))
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can alter clusters in a '
                    'different namespace.'))
@click.pass_context
def k3s_remove_worker(ctx, name=None, workers=None, only_if_empty=False,
                      namespace=None):
    # workers is a tuple, because the option is multiple=True. The library
    # API takes a list, so that a caller reading one back out of a result
    # and passing it straight in does the obvious thing.
    _bind_cluster_context(ctx, name, namespace).remove_worker(
        list(workers), only_if_empty=only_if_empty)


@k3s.command(name='expand-addresses',
             help='Add floating addresses for metallb to a k3s cluster')
@click.argument('name', type=click.STRING)
@click.option('--address-count', type=click.INT, help='The number of addresses to add',
              default=2)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can alter clusters in a '
                    'different namespace.'))
@click.pass_context
def k3s_expand_addresses(ctx, name=None, address_count=None, namespace=None):
    _bind_cluster_context(ctx, name, namespace).expand_addresses(address_count)


@k3s.command(name='update-os', help='Update the OS on all nodes')
@click.argument('name', type=click.STRING)
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can alter clusters in a '
                    'different namespace.'))
@click.pass_context
def k3s_update_os(ctx, name=None, namespace=None):
    _bind_cluster_context(ctx, name, namespace).update_os()


def load(cli):
    cli.add_command(k3s)
