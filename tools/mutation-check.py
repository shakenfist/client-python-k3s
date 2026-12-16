#!/usr/bin/env python3
"""Break each defended property on purpose, and confirm a test says so.

A green suite says the tests pass. It does not say any of them would
have failed, and the difference matters most for the properties nobody
exercises by hand -- a secret that must not reach stderr, a heredoc body
that must not be able to end itself, a file that must be created 0600.
Reading the test cannot tell "this holds" from "this cannot fail".

So each entry below is a one-line edit which makes a stated property
false, together with the test that is supposed to notice. The script
applies one, runs that test, requires a failure, and puts the file back
from a copy taken before the edit. From a copy rather than
``git checkout``, because a directory-wide checkout discards whatever
else is uncommitted in that directory, which is easy to do in a script
and painful to find out about afterwards.

Not wired into CI: it rewrites the working tree, and it costs one test
run per mutation. Run it by hand when the properties change, and when
responding to a review -- the count is quoted in the pull request, so
the set visibly grows rather than being re-improvised each round.

Usage:
    python3 tools/mutation-check.py [-v] [--only SUBSTRING]
"""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PKG = 'shakenfist_client_k3s'

# (what the mutation falsifies, file, text to find, text to put there,
#  the test which must fail, how to run it).
#
# Keep the replacement minimal. A mutation which breaks an import, or
# which breaks half the suite, proves nothing: every test fails and none
# of them is evidence about this property.
#
# The last field is 'stestr' or 'tox'. It is not a preference. The
# Ansible module harness runs the module as a script, so sys.path[0] is
# the tests directory and the repository root is never on the path: those
# tests import the *installed* package, and a bare `stestr run` therefore
# tests whatever was last installed rather than the working tree. A
# mutation checked that way silently survives -- which is how this was
# found, and it is shakenfist/client-python-k3s#106. 'tox' reinstalls
# from the tree first, which costs a few seconds and is the only way the
# result means anything for those tests.
MUTATIONS = [
    (
        'the node token is redacted out of a failed command line',
        PKG + '/progress.py',
        "    return _SECRET_ASSIGNMENT_RE.sub(r'\\1=' + REDACTED, text)",
        '    return text',
        PKG + '.tests.test_progress.RedactCommandLineTestCase',
        'stestr',
    ),
    (
        'K3S_TOKEN is in the set of names treated as secret',
        PKG + '/progress.py',
        "SECRET_ENVIRONMENT_NAMES = ('K3S_TOKEN',)",
        'SECRET_ENVIRONMENT_NAMES = ()',
        PKG + '.tests.test_ansible_module.SecretsTestCase',
        'tox',
    ),
    (
        'a heredoc body cannot contain a line equal to its delimiter',
        PKG + '/cluster.py',
        "    if delimiter in body.split('\\n'):",
        '    if False:',
        PKG + '.tests.test_cluster.HeredocDelimiterTestCase',
        'stestr',
    ),
    (
        'expand-addresses checks recorded addresses before it spends',
        PKG + '/cluster.py',
        "        for value in md.get(key) or []:",
        '        for value in []:',
        PKG + '.tests.test_cluster.ExpandAddressesChecksTheDocumentFirstTestCase',
        'stestr',
    ),
    (
        'a routed address from the API is checked before it is recorded',
        PKG + '/cluster.py',
        """                if not _is_address(addr):
                    raise exceptions.ClusterMetadataError.not_an_address(
                        self.name, 'routed_addresses', addr)
""",
        '',
        PKG + '.tests.test_cluster.AllocateMetallbAddressesTestCase',
        'stestr',
    ),
    (
        'an address has to be a string, not just something ip_address takes',
        PKG + '/cluster.py',
        '    if not isinstance(value, str):\n        return False\n',
        '',
        PKG + '.tests.test_cluster.ExpandAddressesChecksTheDocumentFirstTestCase',
        'stestr',
    ),
    (
        'the local kubeconfig is created unreadable by other users',
        PKG + '/cluster.py',
        'os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)',
        'os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)',
        PKG + '.tests.test_library_api.OptionalKubeconfigTestCase',
        'stestr',
    ),
    (
        '~/.kube is created unreadable by other users',
        PKG + '/cluster.py',
        'os.makedirs(kube_dir, mode=0o700, exist_ok=True)',
        'os.makedirs(kube_dir, mode=0o755, exist_ok=True)',
        PKG + '.tests.test_library_api.OptionalKubeconfigTestCase',
        'stestr',
    ),
    (
        'kubectl config view runs as an argument list, not through a shell',
        PKG + '/cluster.py',
        "['kubectl', 'config', 'view', '--flatten'],",
        "'kubectl config view --flatten', shell=True,",
        PKG + '.tests.test_cluster.NoShellInvocationTestCase',
        'stestr',
    ),
    (
        'a release lookup error body is bounded',
        PKG + '/primitives.py',
        "            product, url, r.status_code, r.text[:RESPONSE_SNIPPET_BYTES])",
        "            product, url, r.status_code, r.text)",
        PKG + '.tests.test_primitives.GetK3sReleaseTestCase',
        'stestr',
    ),
    (
        'a release lookup body which does not parse is quoted bounded',
        PKG + '/primitives.py',
        "            'k3s', url, r.text[:RESPONSE_SNIPPET_BYTES])",
        "            'k3s', url, r.text)",
        PKG + '.tests.test_primitives.GetK3sReleaseTestCase',
        'stestr',
    ),
    (
        'a release lookup gives up on an upstream which never answers',
        PKG + '/primitives.py',
        '            timeout=RELEASE_LOOKUP_TIMEOUT)',
        '            )',
        PKG + '.tests.test_primitives.FetchFailureTestCase',
        'stestr',
    ),
    (
        'the Longhorn chart index cannot construct Python objects',
        PKG + '/primitives.py',
        '        index = yaml.safe_load(r.text)',
        '        index = yaml.load(r.text, Loader=yaml.UnsafeLoader)',
        PKG + '.tests.test_primitives.GetLonghornReleaseTestCase',
        'stestr',
    ),
    (
        'a Longhorn kubeVersion this cannot read rules its chart out',
        PKG + '/primitives.py',
        '            if fits:\n',
        '            if fits is not False:\n',
        PKG + '.tests.test_primitives.LonghornCompatibilityTestCase',
        'stestr',
    ),
    (
        'a release cache time which cannot be believed is not used',
        PKG + '/primitives.py',
        '            and 0 < updated <= time.time() + RELEASE_CACHE_LIFETIME)',
        '            and True) or True',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a Longhorn cache time which cannot be believed is not used',
        PKG + '/primitives.py',
        "                or not isinstance(version_cache.get('charts'), dict)\n"
        "                or not _cache_time_is_usable(version_cache.get('updated'))):",
        "                or not isinstance(version_cache.get('charts'), dict)):",
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a release cache with no time, or time zero, is not used',
        PKG + '/primitives.py',
        '            and 0 < updated <= time.time() + RELEASE_CACHE_LIFETIME)',
        '            and 0 <= updated <= time.time() + RELEASE_CACHE_LIFETIME)',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'the Longhorn fallback keeps the fetch error\'s context',
        PKG + '/primitives.py',
        '            if selected is None:\n                raise\n',
        '            if selected is None:\n                raise e from None\n',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a cached k3s release which is not a release name is not used',
        PKG + '/primitives.py',
        '                or not all(isinstance(r, str) and r for r in releases.values())\n',
        '',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a release lookup never turns TLS verification off',
        PKG + '/primitives.py',
        '            timeout=RELEASE_LOOKUP_TIMEOUT)',
        '            timeout=RELEASE_LOOKUP_TIMEOUT, verify=False)',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired k3s cache stands in for an unreachable upstream',
        PKG + '/primitives.py',
        "    'request_failed', 'unreadable_response', 'no_usable_k3s_channels',",
        "    'unreadable_response', 'no_usable_k3s_channels',",
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired Longhorn cache stands in for an index with nothing usable',
        PKG + '/primitives.py',
        "    'no_parsable_longhorn_release'))",
        '    ))',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired release cache stands in for a 5xx',
        PKG + '/primitives.py',
        '        return (error.status_code >= 500',
        '        return (error.status_code >= 600',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired release cache does not stand in for a 4xx which is an answer',
        PKG + '/primitives.py',
        '                or error.status_code in RETRYABLE_CLIENT_STATUSES)',
        '                or error.status_code >= 400)',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired k3s cache answers only for a channel it names',
        PKG + '/primitives.py',
        "                    and version_cache.get('releases', {}).get(release_channel)):",
        "                    and version_cache.get('releases', {})):",
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired Longhorn cache answers only if it has charts',
        PKG + '/primitives.py',
        "            if not (_upstream_unavailable(e) and version_cache.get('charts')):",
        '            if not _upstream_unavailable(e):',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'an expired Longhorn cache answers only if it has a chart for the release',
        PKG + '/primitives.py',
        '            if selected is None:\n                raise\n',
        '',
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a stale k3s copy is not written back, so upstream is asked again',
        PKG + '/primitives.py',
        "            _warn_stale_copy('k3s', K3S_CHANNELS_URL, updated, e, reporter)\n",
        "            _warn_stale_copy('k3s', K3S_CHANNELS_URL, updated, e, reporter)\n"
        "            version_cache['updated'] = time.time()\n",
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a forced k3s refresh never falls back to the cache it skipped',
        PKG + '/primitives.py',
        "    if force_cache_update:\n"
        "        version_cache = {'updated': 0}\n"
        "        reporter.debug('Forcing cache update')\n"
        "    else:\n"
        "        namespace_md = client.get_namespace_metadata(namespace)\n"
        "        version_cache = namespace_md.get(\n"
        "            K3S_VERSION_CACHE_KEY,",
        "    if False:\n"
        "        version_cache = {'updated': 0}\n"
        "        reporter.debug('Forcing cache update')\n"
        "    else:\n"
        "        namespace_md = client.get_namespace_metadata(namespace)\n"
        "        version_cache = namespace_md.get(\n"
        "            K3S_VERSION_CACHE_KEY,",
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a forced Longhorn refresh never falls back to the cache it skipped',
        PKG + '/primitives.py',
        "    if force_cache_update:\n"
        "        version_cache = {'updated': 0}\n"
        "        reporter.debug('Forcing cache update')\n"
        "    else:\n"
        "        namespace_md = client.get_namespace_metadata(namespace)\n"
        "        version_cache = namespace_md.get(\n"
        "            LONGHORN_VERSION_CACHE_KEY,",
        "    if False:\n"
        "        version_cache = {'updated': 0}\n"
        "        reporter.debug('Forcing cache update')\n"
        "    else:\n"
        "        namespace_md = client.get_namespace_metadata(namespace)\n"
        "        version_cache = namespace_md.get(\n"
        "            LONGHORN_VERSION_CACHE_KEY,",
        PKG + '.tests.test_primitives.StaleCopyTestCase',
        'stestr',
    ),
    (
        'a k3s cache whose releases is not a dict is fetched past',
        PKG + '/primitives.py',
        '        if (not isinstance(releases, dict)\n',
        "        if ('releases' not in version_cache\n",
        PKG + '.tests.test_primitives.GetK3sReleaseTestCase',
        'stestr',
    ),
    (
        'a stale k3s release is still held to the release floor',
        PKG + '/cluster.py',
        '    if version < K3S_RELEASE_FLOOR:',
        '    if False:',
        PKG + '.tests.test_library_api.K3sConfigTestCase.test_a_stale_release_below_the_floor_registers_nothing',
        'stestr',
    ),
    (
        'every reasoned exception answers all of its fields',
        PKG + '/exceptions.py',
        "    FIELDS = ('name', 'namespace', 'key', 'value')",
        '    FIELDS = ()',
        PKG + '.tests.test_exceptions.TotalAttributesTestCase',
        'stestr',
    ),
    (
        'a trailing + does not hide a k3s key the plugin owns',
        PKG + '/cluster.py',
        "        if key != 'tls-san+' and key.rstrip('+') in owned:",
        "        if key != 'tls-san+' and key in owned:",
        PKG + '.tests.test_cluster.ValidateK3sConfigTestCase',
        'stestr',
    ),
    (
        "k3s's one-letter alias for an owned key is owned too",
        PKG + '/cluster.py',
        "    # token install_control_plane() fetched from the first server.\n"
        "    'token',\n    # k3s's alias for token.\n    't',\n",
        "    # token install_control_plane() fetched from the first server.\n"
        "    'token',\n",
        PKG + '.tests.test_cluster.ValidateK3sConfigTestCase',
        'stestr',
    ),
    (
        "a k3s configuration key containing '=' is refused",
        PKG + '/cluster.py',
        "        if '=' in key:",
        '        if False:',
        PKG + '.tests.test_cluster.ValidateK3sConfigTestCase',
        'stestr',
    ),
    (
        'k3s configuration which would end its own heredoc is refused',
        PKG + '/cluster.py',
        "    if K3S_CONFIG_DELIMITER in text.split('\\n'):",
        '    if False:',
        PKG + '.tests.test_cluster.ValidateK3sConfigTestCase',
        'stestr',
    ),
    (
        'a YAML alias in a k3s configuration file is refused',
        PKG + '/cluster.py',
        'Loader=_NoAliasSafeLoader)',
        'Loader=yaml.SafeLoader)',
        PKG + '.tests.test_cluster.ReadK3sConfigTestCase',
        'stestr',
    ),
    (
        'k3s configuration is checked before the cluster name is registered',
        PKG + '/cluster.py',
        "    validate_k3s_config(server_config, 'server')\n",
        '',
        PKG + '.tests.test_library_api.K3sConfigTestCase',
        'stestr',
    ),
    (
        'a k3s release below the floor is refused before the name is registered',
        PKG + '/cluster.py',
        '        check_k3s_release(target_release, release_channel)\n',
        '',
        PKG + '.tests.test_library_api.K3sConfigTestCase',
        'stestr',
    ),
    (
        'only a well-formed k3s release string is read',
        PKG + '/cluster.py',
        "r'v([0-9]{1,9})\\.([0-9]{1,9})\\.([0-9]{1,9})(?:[-+][0-9A-Za-z.+-]*)?\\Z',",
        "r'^v(\\d+)\\.(\\d+)\\.(\\d+)',",
        PKG + '.tests.test_cluster.CheckK3sReleaseTestCase',
        'stestr',
    ),
    (
        'the recorded kubeconfig names the floating address, whatever k3s bound',
        PKG + '/cluster.py',
        "        kc['clusters'][0]['cluster']['server'] = (\n"
        "            'https://%s:6443' % md['api_address_floating'])",
        "        kc['clusters'][0]['cluster']['server'] = kc['clusters'][0]['cluster']['server'].replace(\n"
        "            '127.0.0.1', md['api_address_floating'])",
        PKG + '.tests.test_library_api.KubeconfigServerTestCase',
        'stestr',
    ),
    (
        "delete -v redacts the caller's k3s configuration",
        PKG + '/cluster.py',
        "                    or (k in ('server_config', 'agent_config') and md[k])):",
        '                    or False):',
        PKG + '.tests.test_cluster.SecretRedactionTestCase',
        'stestr',
    ),
    (
        'the Progress reporter is constructed in exactly one place',
        PKG + '/cluster.py',
        '        p = self.start_progress(1)\n        '
        "p.phase('Adding metallb addresses')",
        '        p = progress.Progress(stream=None)\n        '
        "p.phase('Adding metallb addresses')",
        PKG + '.tests.test_cluster.ProgressIsStartedInOnePlaceTestCase',
        'stestr',
    ),
    (
        "a node's signals never affect healthy",
        PKG + '/cluster.py',
        "                        and all(node['healthy'] for node in nodes)",
        "                        and all(node['healthy'] and not node['signals']['error'] for node in nodes)",
        PKG + '.tests.test_cluster.HealthSignalsTestCase',
        'stestr',
    ),
    (
        "no raw command output reaches a node's signals report",
        PKG + '/cluster.py',
        "        signals = {'probed': probe['probed'], 'error': probe['error']}",
        "        signals = {'probed': probe['probed'], 'error': probe['error'], 'stderr': probe['stderr']}",
        PKG + '.tests.test_cluster.HealthSignalsTestCase',
        'stestr',
    ),
    (
        'the etcd snapshot directory is shell quoted in the signals command',
        PKG + '/cluster.py',
        '                % shlex.quote(snapshot_dir or K3S_ETCD_SNAPSHOT_DIR)))',
        '                % (snapshot_dir or K3S_ETCD_SNAPSHOT_DIR)))',
        PKG + '.tests.test_cluster.NodeSignalsCommandTestCase',
        'stestr',
    ),
    (
        'a relative etcd-snapshot-dir is not sized',
        PKG + '/cluster.py',
        "        if snapshot_dir and not snapshot_dir.startswith('/'):",
        '        if False:',
        PKG + '.tests.test_cluster.NodeSignalsCommandTestCase',
        'stestr',
    ),
    (
        'the first occurrence of a key in the signals output wins',
        PKG + '/cluster.py',
        '        raw.setdefault(key.strip(), value.strip())',
        '        raw[key.strip()] = value.strip()',
        PKG + '.tests.test_cluster.ParseNodeSignalsTestCase',
        'stestr',
    ),
    (
        'a count or size reading is at most twenty digits',
        PKG + '/cluster.py',
        "NODE_SIGNAL_INTEGER_RE = re.compile(r'\\A[0-9]{1,20}\\Z')",
        "NODE_SIGNAL_INTEGER_RE = re.compile(r'\\A[0-9]+\\Z')",
        PKG + '.tests.test_cluster.ParseNodeSignalsTestCase',
        'stestr',
    ),
    (
        'a boot_id which is not a UUID is reported as None',
        PKG + '/cluster.py',
        "    boot_id = _signal_string(raw, 'boot_id', NODE_SIGNAL_BOOT_ID_RE)",
        "    boot_id = raw.get('boot_id')",
        PKG + '.tests.test_cluster.ParseNodeSignalsTestCase',
        'stestr',
    ),
    (
        'a boot_id is reported in lowercase, so one boot is one string',
        PKG + '/cluster.py',
        "    signals['boot_id'] = boot_id.lower() if boot_id else None",
        "    signals['boot_id'] = boot_id or None",
        PKG + '.tests.test_cluster.ParseNodeSignalsTestCase',
        'stestr',
    ),
    (
        'a k3s_state which is not an ActiveState is reported as None',
        PKG + '/cluster.py',
        "        signals['k3s_state'] = _signal_string(\n"
        "            raw, 'ActiveState', NODE_SIGNAL_STATE_RE)",
        "        signals['k3s_state'] = raw.get('ActiveState') or None",
        PKG + '.tests.test_cluster.ParseNodeSignalsTestCase',
        'stestr',
    ),
    (
        'a Kubernetes probe record with one invalid field is dropped whole',
        PKG + '/cluster.py',
        '        if value is _NOT_A_READING:\n            return None\n',
        '        if value is _NOT_A_READING:\n            value = None\n',
        PKG + '.tests.test_cluster.ParseKubernetesReadingsTestCase',
        'stestr',
    ),
    (
        'the first Kubernetes node record for a name wins',
        PKG + '/cluster.py',
        "            nodes.setdefault(values.pop('name'), values)",
        "            nodes[values.pop('name')] = values",
        PKG + '.tests.test_cluster.ParseKubernetesReadingsTestCase',
        'stestr',
    ),
    (
        'a node condition status is True, False or Unknown',
        PKG + '/cluster.py',
        '    if value not in KUBERNETES_CONDITION_STATUSES:',
        '    if False:',
        PKG + '.tests.test_cluster.ParseKubernetesReadingsTestCase',
        'stestr',
    ),
    (
        'a node or pod name is at most 253 characters',
        PKG + '/cluster.py',
        "    r'\\A(?=.{1,253}\\Z)'",
        "    r'\\A(?=.{1,}\\Z)'",
        PKG + '.tests.test_cluster.ParseKubernetesReadingsTestCase',
        'stestr',
    ),
    (
        'a namespace or container name is at most 63 characters',
        PKG + '/cluster.py',
        "KUBERNETES_LABEL_RE = re.compile(r'\\A[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?\\Z')",
        "KUBERNETES_LABEL_RE = re.compile(r'\\A[a-z0-9]([-a-z0-9]*[a-z0-9])?\\Z')",
        PKG + '.tests.test_cluster.ParseKubernetesReadingsTestCase',
        'stestr',
    ),
    (
        'a Kubernetes timestamp is converted as UTC, not local time',
        PKG + '/cluster.py',
        '    return calendar.timegm(moment.timetuple())',
        '    return int(time.mktime(moment.timetuple()))',
        PKG + '.tests.test_cluster.ParseKubernetesReadingsTestCase',
        'stestr',
    ),
    (
        'the probe templates test a condition type before eq compares it',
        PKG + '/cluster.py',
        """            '{{if .type}}{{if eq .type "%(condition)s"}}'""",
        """            '{{if true}}{{if eq .type "%(condition)s"}}'""",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase',
        'stestr',
    ),
    (
        'a node condition status is printed only once it is one of the three',
        PKG + '/cluster.py',
        '''        value = ('{{if eq .status "True" "False" "Unknown"}}{{.status}}'\n'''
        "                 '{{end}}')\n",
        "        value = '{{.status}}'\n",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase',
        'stestr',
    ),
    (
        "an OOM kill's container name is the pod spec's, not the status's",
        PKG + '/cluster.py',
        "        '{{if .name}}{{if $pod.spec}}{{range $pod.spec.%(spec)s}}'\n"
        "        '{{if .name}}{{if eq .name $status.name}}{{.name}}{{end}}{{end}}'\n"
        "        '{{end}}{{end}}{{end}}' % {'spec': spec_containers} + _KUBERNETES_TAB +\n",
        "        '{{if .name}}{{.name}}{{end}}' + _KUBERNETES_TAB +\n",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase',
        'stestr',
    ),
    (
        'the node condition columns are printed in the order they are parsed',
        PKG + '/cluster.py',
        "    _node_condition_template('MemoryPressure', 'status') + _KUBERNETES_TAB +\n"
        "    _node_condition_template('DiskPressure', 'status') + _KUBERNETES_TAB +\n"
        "    _node_condition_template('PIDPressure', 'status') + _KUBERNETES_TAB +\n",
        "    _node_condition_template('PIDPressure', 'status') + _KUBERNETES_TAB +\n"
        "    _node_condition_template('DiskPressure', 'status') + _KUBERNETES_TAB +\n"
        "    _node_condition_template('MemoryPressure', 'status') + _KUBERNETES_TAB +\n",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase'
        '.test_the_node_columns_are_in_the_order_the_parser_reads',
        'stestr',
    ),
    (
        'the oom columns are printed in the order they are parsed',
        PKG + '/cluster.py',
        "        '{{if exists . \"restartCount\"}}{{.restartCount}}{{end}}' +\n"
        "        _KUBERNETES_TAB + finished_at + _KUBERNETES_NEWLINE)\n",
        "        finished_at +\n"
        "        _KUBERNETES_TAB + '{{if exists . \"restartCount\"}}{{.restartCount}}{{end}}' + _KUBERNETES_NEWLINE)\n",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase'
        '.test_the_oom_columns_are_in_the_order_the_parser_reads',
        'stestr',
    ),
    (
        'a restart count of zero is printed by the pods template',
        PKG + '/cluster.py',
        """        '{{if exists . "restartCount"}}{{.restartCount}}{{end}}' +""",
        """        '{{if .restartCount}}{{.restartCount}}{{end}}' +""",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase',
        'stestr',
    ),
    (
        'a container killed twice reports the newer kill, once',
        PKG + '/cluster.py',
        "    '{{if not $reported}}' +",
        "    '{{if true}}' +",
        PKG + '.tests.test_cluster.KubernetesProbeCommandTestCase',
        'stestr',
    ),
    (
        'the Kubernetes probe fails if its node read fails',
        PKG + '/cluster.py',
        "    ' && kubectl get pods -A --kubeconfig /etc/rancher/k3s/k3s.yaml'",
        "    '; kubectl get pods -A --kubeconfig /etc/rancher/k3s/k3s.yaml'",
        PKG + '.tests.test_cluster.KubernetesProbeCommandRunsTestCase',
        'stestr',
    ),
    (
        'healthy requires every node to be Ready',
        PKG + '/cluster.py',
        "                        and kubernetes['answered']\n"
        "                        and all(node['kubernetes']['ready'] == 'True' for node in nodes))",
        "                        and kubernetes['answered'])",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a node whose Ready is Unknown, or unread, is not Ready',
        PKG + '/cluster.py',
        "                        and all(node['kubernetes']['ready'] == 'True' for node in nodes))",
        "                        and all(node['kubernetes']['ready'] != 'False' for node in nodes))",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        # The kubernetes['answered'] term of healthy cannot be mutated on
        # its own: a probe which did not answer leaves every ready None,
        # so the readiness term already refuses it and removing the
        # answered term changes no report. What the failed probe's
        # unhealthiness rests on is this gate, so it is the mutation.
        'nothing is read from a Kubernetes probe which did not answer',
        PKG + '/cluster.py',
        "        if not probe['answered']:\n"
        "            for node in nodes:\n"
        "                node['kubernetes'] = self._unread_kubernetes()\n",
        "        if probe['stdout'] is None:\n"
        "            for node in nodes:\n"
        "                node['kubernetes'] = self._unread_kubernetes()\n",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a probe whose output did not come back has not answered',
        PKG + '/cluster.py',
        "        elif probe['stdout'] is None:\n",
        '        elif False:\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a probe whose output Shaken Fist stored as a blob is read from it',
        PKG + '/cluster.py',
        '        return self._read_output_blob(blob_uuid)\n',
        '        return None, None\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        # The round trip is outside the shared probe budget, so it is made
        # only for a result which names a blob. Without the test, the read
        # of no blob at all becomes a ResourceNotFoundException reported
        # as the probe's error.
        'a blob is read only when the result names one',
        PKG + '/cluster.py',
        '        if output is not None or not blob_uuid:\n',
        '        if output is not None:\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a blob over the read limit is not parsed',
        PKG + '/cluster.py',
        '        if len(data) > COMMAND_OUTPUT_LIMIT_BYTES:\n'
        '            return None, (\n',
        '        if False:\n'
        '            return None, (\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'the read limit is the most read, not the first size refused',
        PKG + '/cluster.py',
        '        if len(data) > COMMAND_OUTPUT_LIMIT_BYTES:\n'
        '            return None, (\n',
        '        if len(data) >= COMMAND_OUTPUT_LIMIT_BYTES:\n'
        '            return None, (\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a blob read stops at the limit rather than reading the whole blob',
        PKG + '/cluster.py',
        '                data.extend(chunk)\n'
        '                if len(data) > COMMAND_OUTPUT_LIMIT_BYTES:\n'
        '                    break\n',
        '                data.extend(chunk)\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a blob which cannot be read is a probe which did not answer, not a traceback',
        PKG + '/cluster.py',
        '        except (apiclient.APIException, requests.exceptions.RequestException) as e:\n'
        '            return None, (\n'
        "                'printed more than the 10 KiB Shaken Fist returns inline, and '\n",
        '        except ZeroDivisionError as e:\n'
        '            return None, (\n'
        "                'printed more than the 10 KiB Shaken Fist returns inline, and '\n",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a connection lost part way through a blob read is a probe which did not answer',
        PKG + '/cluster.py',
        '        except (apiclient.APIException, requests.exceptions.RequestException) as e:\n',
        '        except apiclient.APIException as e:\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a blob which is not UTF-8 is a probe which did not answer, not a traceback',
        PKG + '/cluster.py',
        '        except UnicodeDecodeError:\n'
        '            return None, (\n'
        "                'printed output which is not valid UTF-8",
        '        except ZeroDivisionError:\n'
        '            return None, (\n'
        "                'printed output which is not valid UTF-8",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a failed command\'s output stored as a blob is read for its error (#136)',
        PKG + '/cluster.py',
        '                output, unread = self._command_output(result, stream)\n',
        '                output, unread = result.get(stream), None\n',
        PKG + '.tests.test_cluster.ReapExecuteBlobOutputTestCase',
        'stestr',
    ),
    (
        'a failed command\'s output which could not be read is a note, not empty',
        PKG + '/cluster.py',
        '                if unread:\n'
        '                    output = self._unread_note(stream, unread)\n',
        '',
        PKG + '.tests.test_cluster.ReapExecuteBlobOutputTestCase',
        'stestr',
    ),
    (
        'a stderr stored as a blob is found under stderr_blob',
        PKG + '/cluster.py',
        "        blob_uuid = result.get(stream + '_blob')\n",
        "        blob_uuid = result.get('stdout_blob')\n",
        PKG + '.tests.test_cluster.ReapExecuteBlobOutputTestCase',
        'stestr',
    ),
    (
        'a probe\'s stderr stored as a blob is read',
        PKG + '/cluster.py',
        "        probe['stderr'], stderr_unread = self._command_output(result, 'stderr')\n",
        "        probe['stderr'], stderr_unread = result.get('stderr'), None\n",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'a probe\'s stderr which could not be read is a note, not empty',
        PKG + '/cluster.py',
        "        if stderr_unread:\n"
        "            probe['stderr'] = self._unread_note('stderr', stderr_unread)\n",
        '',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'output stored as a blob is read whatever the exit code',
        PKG + '/cluster.py',
        "        probe['stdout'], unread = self._command_output(result, 'stdout')\n",
        "        probe['stdout'], unread = (self._command_output(result, 'stdout') if probe['return_code'] == 0\n"
        '                                   else (None, None))\n',
        PKG + '.tests.test_cluster.HealthSignalsTestCase',
        'stestr',
    ),
    (
        'a failed probe whose output could not be read says so',
        PKG + '/cluster.py',
        '            if unread:\n'
        "                probe['error'] += ' and ' + unread\n",
        '',
        PKG + '.tests.test_cluster.HealthTestCase',
        'stestr',
    ),
    (
        'the node level healthy does not take Kubernetes readiness',
        PKG + '/cluster.py',
        "            node['kubernetes']['oom_killed'] = readings['oom_killed'].get(name, [])\n",
        "            node['kubernetes']['oom_killed'] = readings['oom_killed'].get(name, [])\n"
        "            node['healthy'] = node['healthy'] and node['kubernetes']['ready'] == 'True'\n",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'oom_killed is None, not [], when nothing was read',
        PKG + '/cluster.py',
        '        return dict.fromkeys(KUBERNETES_NODE_KEYS)\n',
        '        return dict(dict.fromkeys(KUBERNETES_NODE_KEYS), oom_killed=[])\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'two nodes sharing a lowercased name are not given its readings',
        PKG + '/cluster.py',
        '            if not name or claims[name] > 1:\n',
        '            if not name:\n',
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'health() sends exactly the Kubernetes probe command the fake answers',
        PKG + '/cluster.py',
        '            kubernetes_aop, kubernetes_probe = self._submit_probe(\n'
        '                control_plane[0], K3S_KUBERNETES_PROBE_COMMAND)\n',
        '            kubernetes_aop, kubernetes_probe = self._submit_probe(\n'
        "                control_plane[0], K3S_KUBERNETES_PROBE_COMMAND + ' ')\n",
        PKG + '.tests.test_cluster.HealthKubernetesTestCase',
        'stestr',
    ),
    (
        'the API probe is submitted before the Kubernetes probe',
        PKG + '/cluster.py',
        '            api_aop, api = self._submit_probe(\n'
        '                control_plane[0], K3S_API_PROBE_COMMAND)\n'
        '            self.reporter.debug(\n'
        "                'Asking %s what Kubernetes says of each node' % control_plane[0])\n"
        '            kubernetes_aop, kubernetes_probe = self._submit_probe(\n'
        '                control_plane[0], K3S_KUBERNETES_PROBE_COMMAND)\n',
        '            kubernetes_aop, kubernetes_probe = self._submit_probe(\n'
        '                control_plane[0], K3S_KUBERNETES_PROBE_COMMAND)\n'
        '            api_aop, api = self._submit_probe(\n'
        '                control_plane[0], K3S_API_PROBE_COMMAND)\n',
        PKG + '.tests.test_cluster.HealthSignalsTestCase.'
        'test_the_api_probe_is_submitted_first_and_the_kubernetes_probe_second',
        'stestr',
    ),
    (
        'a probe collected after the deadline is read, not judged as submitted',
        PKG + '/cluster.py',
        "        while aop['state'] in AGENT_OP_PENDING_STATES:\n"
        "            aop = self.client.get_agent_operation(aop['uuid'])\n",
        "        while aop['state'] in AGENT_OP_PENDING_STATES:\n"
        "            if deadline is not None and time.monotonic() >= deadline:\n"
        "                break\n"
        "            aop = self.client.get_agent_operation(aop['uuid'])\n",
        PKG + '.tests.test_cluster.HealthSignalsTestCase.'
        'test_signals_collected_after_the_deadline_are_read_not_judged_as_submitted',
        'stestr',
    ),
    (
        'an agent operation is read before the wait sleeps',
        PKG + '/cluster.py',
        "        while aop['state'] in AGENT_OP_PENDING_STATES:\n"
        "            aop = self.client.get_agent_operation(aop['uuid'])\n",
        "        while aop['state'] in AGENT_OP_PENDING_STATES:\n"
        '            time.sleep(1)\n'
        "            aop = self.client.get_agent_operation(aop['uuid'])\n",
        PKG + '.tests.test_cluster.AwaitExecuteTimeoutTestCase',
        'stestr',
    ),
    (
        'an aborted operation ends a wait for an instance to go idle',
        PKG + '/cluster.py',
        "AGENT_OP_FAILED_STATES = ('error', 'expired', 'abort')",
        "AGENT_OP_FAILED_STATES = ('error', 'expired')",
        PKG + '.tests.test_cluster.AgentOperationEndingsTestCase.'
        'test_a_preexisting_aborted_operation_does_not_wedge_the_wait',
        'stestr',
    ),
    (
        'the health renderer shows a reading which is not an int as unknown',
        PKG + '/__init__.py',
        '    return isinstance(reading, int) and not isinstance(reading, bool)',
        '    return reading is not None',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'the health renderer does not take a bool for a count',
        PKG + '/__init__.py',
        '    return isinstance(reading, int) and not isinstance(reading, bool)',
        '    return isinstance(reading, int)',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'a boot time datetime cannot hold renders as unknown',
        PKG + '/__init__.py',
        '    except (OverflowError, OSError, ValueError):',
        '    except ZeroDivisionError:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'a count of one renders singular',
        PKG + '/__init__.py',
        "    return '%s %s%s' % (_count(reading), noun, '' if singular else 's')",
        "    return '%s %ss' % (_count(reading), noun)",
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'delete leaves a network it did not create in place',
        PKG + '/cluster.py',
        '            if self._owns_node_network(md):',
        '            if True:',
        PKG + '.tests.test_cluster.DeleteNodeNetworkOwnershipTestCase',
        'stestr',
    ),
    (
        'create records a network it was given as borrowed',
        PKG + '/cluster.py',
        "            'node_network_created': not network,",
        "            'node_network_created': True,",
        PKG + '.tests.test_library_api.ClusterLifecycleTestCase'
        '.test_delete_leaves_a_network_it_was_given',
        'stestr',
    ),
    (
        'an older cluster is classified by its network name',
        PKG + '/cluster.py',
        "        return network.get('name') == 'k3s-%s-node' % self.name",
        '        return True',
        PKG + '.tests.test_cluster.DeleteNodeNetworkOwnershipTestCase',
        'stestr',
    ),
    (
        'the node names a readiness wait interpolates are quoted',
        PKG + '/cluster.py',
        '    quoted = [shlex.quote(node_name) for node_name in node_names]',
        '    quoted = list(node_names)',
        PKG + '.tests.test_cluster.ShellQuotingTestCase',
        'stestr',
    ),
    (
        'the readiness wait is one command for every node',
        PKG + '/cluster.py',
        "            [md['control_plane_nodes'][0]], [nodes_ready_command(node_names)])",
        "            [md['control_plane_nodes'][0]],\n"
        "            [nodes_ready_command([n]) for n in node_names])",
        PKG + '.tests.test_cluster.AwaitNodesReadyTestCase',
        'stestr',
    ),
    (
        "a caller's snapshot directory is read after every other signal",
        PKG + '/cluster.py',
        "            commands.append(_signal_reading(\n"
        "                'etcd_snapshot_bytes',\n",
        "            commands.insert(0, _signal_reading(\n"
        "                'etcd_snapshot_bytes',\n",
        PKG + '.tests.test_cluster.NodeSignalsCommandTestCase'
        '.test_an_absolute_snapshot_directory_is_still_sized',
        'stestr',
    ),
    (
        'the readiness wait gives up inside the agent operation deadline',
        PKG + '/cluster.py',
        'NODE_REGISTRATION_ATTEMPTS = 24\n',
        'NODE_REGISTRATION_ATTEMPTS = 60\n',
        PKG + '.tests.test_cluster.NodesReadyCommandTestCase',
        'stestr',
    ),
    (
        'a node is waited for by the lowercased name kubelet registered',
        PKG + '/cluster.py',
        '    return name.lower()\n',
        '    return name\n',
        PKG + '.tests.test_cluster.CreateAwaitsNodesReadyTestCase',
        'stestr',
    ),
    (
        'create waits for every node to be Ready',
        PKG + '/cluster.py',
        "        self.await_nodes_ready(\n"
        "            md['control_plane_nodes'] + md['worker_nodes'])\n",
        '',
        PKG + '.tests.test_cluster.CreateAwaitsNodesReadyTestCase',
        'stestr',
    ),
    (
        'expand-workers waits for the workers it added to be Ready',
        PKG + '/cluster.py',
        '        self.await_nodes_ready(new_workers)\n',
        '',
        PKG + '.tests.test_cluster.ExpandWorkersAwaitsNodesReadyTestCase',
        'stestr',
    ),
    (
        'expand-workers waits only for the workers it added',
        PKG + '/cluster.py',
        '        self.await_nodes_ready(new_workers)\n',
        "        self.await_nodes_ready(md['worker_nodes'])\n",
        PKG + '.tests.test_cluster.ExpandWorkersAwaitsNodesReadyTestCase'
        '.test_only_the_new_workers_are_waited_for',
        'stestr',
    ),
    (
        'a pressure condition which was not read is not rendered as no pressure',
        PKG + '/__init__.py',
        "            elif status != 'False':",
        '            elif False:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'a pressure condition which is True is named',
        PKG + '/__init__.py',
        "            if status == 'True':",
        '            if False:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'a node unread for its own reason is not blamed on the Kubernetes probe',
        PKG + '/__init__.py',
        "            if not node.get('name'):",
        '            if True:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'a Ready with no time is rendered without since',
        PKG + '/__init__.py',
        "        if kubernetes.get('ready_since') is not None:",
        '        if True:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'the Kubernetes probe not answering is rendered',
        PKG + '/__init__.py',
        "        if not kubernetes.get('answered'):",
        '        if False:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'unmatched Kubernetes nodes are rendered',
        PKG + '/__init__.py',
        '            if isinstance(unmatched, list) and unmatched:',
        '            if False:',
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'an OOM kill count of one renders singular',
        PKG + '/__init__.py',
        "            _counted(kill.get('restarts'), 'restart')))",
        "            '%s restarts' % _count(kill.get('restarts'))))",
        PKG + '.tests.test_commands.HealthRenderingReporterTestCase',
        'stestr',
    ),
    (
        'Cluster.__init__ refuses a name whose metadata key is a release cache',
        PKG + '/cluster.py',
        '        if md_key in primitives.RESERVED_METADATA_KEYS:',
        '        if False:',
        PKG + '.tests.test_cluster.ReservedClusterNameTestCase',
        'stestr',
    ),
    (
        'create() applies the cluster name rule before anything is built',
        PKG + '/cluster.py',
        '    validate_cluster_name(name)\n'
        '    validate_create_counts(control_plane_count, worker_count,\n',
        '    validate_create_counts(control_plane_count, worker_count,\n',
        PKG + '.tests.test_library_api.NameAndCountRefusalTestCase',
        'stestr',
    ),
    (
        'a cluster name has to match the permitted characters',
        PKG + '/cluster.py',
        '    if not isinstance(name, str) or not CLUSTER_NAME_PATTERN.match(name):',
        '    if not isinstance(name, str):',
        PKG + '.tests.test_cluster.ValidateClusterNameTestCase',
        'stestr',
    ),
    (
        'create() needs at least one control plane node',
        PKG + '/cluster.py',
        '    validate_counts(1, **{control_plane_name: control_plane_count})',
        '    validate_counts(0, **{control_plane_name: control_plane_count})',
        PKG + '.tests.test_cluster.ValidateCreateArgumentsTestCase',
        'stestr',
    ),
    (
        'k3s create validates its arguments before it binds the namespace',
        PKG + '/__init__.py',
        '    validate_create_arguments(name, control_plane_count, worker_count,\n'
        '                              metal_address_count, **checked)\n',
        '',
        PKG + '.tests.test_cli_errors.ArgumentRefusalTestCase',
        'stestr',
    ),
    (
        'the Ansible module refuses a bad name when it would create the cluster',
        'collection/plugins/modules/sf_k3s_cluster.py',
        '            sf_cluster.validate_create_arguments(cluster.name, **shape)\n',
        '            pass\n',
        PKG + '.tests.test_ansible_module.NameRuleTestCase',
        'tox',
    ),
    (
        'the Ansible module refuses a bad node size or k3s key when it would create the cluster',
        'collection/plugins/modules/sf_k3s_cluster.py',
        '            sf_cluster.validate_create_arguments(cluster.name, **shape)\n',
        '            pass\n',
        PKG + '.tests.test_ansible_module.CreationArgumentTestCase',
        'tox',
    ),
    (
        "the Ansible module's default node sizes are the library's",
        'collection/plugins/modules/sf_k3s_cluster.py',
        "        'worker_memory': {'default': 2048, 'type': 'int'},\n",
        "        'worker_memory': {'default': 4096, 'type': 'int'},\n",
        PKG + '.tests.test_ansible_module.CreateTestCase'
        '.test_the_default_sizes_are_the_librarys',
        'tox',
    ),
    (
        "delete -v does not log the kubeconfig read, which carries other clusters' credentials",
        PKG + '/cluster.py',
        'main_config_path, fqcn, log_stdout=False)',
        'main_config_path, fqcn, log_stdout=True)',
        PKG + '.tests.test_library_api.KubeconfigCleanupTestCase'
        '.test_the_kubeconfig_read_is_never_logged',
        'stestr',
    ),
    (
        "delete's kubeconfig cleanup acts on the file create wrote, not on KUBECONFIG",
        PKG + '/cluster.py',
        "['kubectl', '--kubeconfig', main_config_path] + list(args),",
        "['kubectl'] + list(args),",
        PKG + '.tests.test_library_api.OptionalKubeconfigTestCase'
        '.test_the_cleanup_acts_on_the_file_create_writes',
        'stestr',
    ),
    (
        'delete removes only the kubeconfig entries which are present',
        PKG + '/cluster.py',
        '            if fqcn not in present[section]:',
        '            if False:',
        PKG + '.tests.test_library_api.KubeconfigCleanupTestCase',
        'stestr',
    ),
    (
        "the collection's floor on this package covers what its module calls",
        'collection/requirements.txt',
        'shakenfist_client_k3s>=0.3.0\n',
        'shakenfist_client_k3s>=0.1.0\n',
        PKG + '.tests.test_collection_floor.CollectionFloorTestCase'
        '.test_the_floor_covers_every_referenced_symbol',
        'stestr',
    ),
    # The merge tier's health signal provocations, in
    # tools/ci_health_signals.py. Each check is what turns a provocation
    # into an assertion, and one which quietly stops comparing still
    # prints its readings and passes, so a live run would read the same.
    # 'stestr' is enough: the tests load the tool from the tree, not from
    # an installed package.
    (
        "a pod's limit kill has to raise the worker's oom_kills",
        'tools/ci_health_signals.py',
        'oom_after < oom_before + 1',
        'oom_after < oom_before',
        PKG + '.tests.test_ci_health_signals.CheckOomKillTestCase',
        'stestr',
    ),
    (
        'a provoked counter is only compared under an unchanged boot_id',
        'tools/ci_health_signals.py',
        "    if after['signals']['boot_id'] != before['signals']['boot_id']:",
        '    if False:',
        PKG + '.tests.test_ci_health_signals.CheckAutomaticRestartTestCase',
        'stestr',
    ),
    (
        "a fresh cluster's Kubernetes nodes are all matched",
        'tools/ci_health_signals.py',
        '    if unmatched != []:',
        '    if False:',
        PKG + '.tests.test_ci_health_signals.CheckBaselineTestCase',
        'stestr',
    ),
    (
        "a worker's NotReady and back has to move its ready_since",
        'tools/ci_health_signals.py',
        '    if not _is_count(before) or not _is_count(now) or now <= before:',
        '    if not _is_count(before) or not _is_count(now) or now < before:',
        PKG + '.tests.test_ci_health_signals.CheckReadySinceMovedTestCase',
        'stestr',
    ),
    (
        'a readiness the probe could not read is not a silent kubelet',
        'tools/ci_health_signals.py',
        "NOT_READY_STATUSES = ('False', 'Unknown')",
        "NOT_READY_STATUSES = ('False', 'Unknown', None)",
        PKG + '.tests.test_ci_health_signals.CheckKubeletSilentTestCase',
        'stestr',
    ),
    (
        'a killed k3s-agent has to be restarted exactly once',
        'tools/ci_health_signals.py',
        '    if not _is_count(restarts_before) or restarts != restarts_before + 1:',
        '    if not _is_count(restarts_before) or restarts < restarts_before + 1:',
        PKG + '.tests.test_ci_health_signals.CheckAutomaticRestartTestCase',
        'stestr',
    ),
    (
        'an etcd snapshot has to make the snapshot directory grow',
        'tools/ci_health_signals.py',
        '    if not _is_count(now) or now <= floor:',
        '    if not _is_count(now) or now < floor:',
        PKG + '.tests.test_ci_health_signals.CheckSnapshotSavedTestCase',
        'stestr',
    ),
    (
        'a NotReady worker has to make the cluster unhealthy',
        'tools/ci_health_signals.py',
        "    if report['healthy'] is not False:",
        '    if False:',
        PKG + '.tests.test_ci_health_signals.CheckNotReadyTestCase',
        'stestr',
    ),
    (
        "a NotReady worker has to leave the worker's own entry healthy",
        'tools/ci_health_signals.py',
        "    if worker['healthy'] is not True:",
        '    if False:',
        PKG + '.tests.test_ci_health_signals.CheckNotReadyTestCase',
        'stestr',
    ),
    (
        'disk pressure has to leave the cluster healthy',
        'tools/ci_health_signals.py',
        "    if report['healthy'] is not True:\n"
        "        problems.append('healthy is %r under disk pressure",
        "    if False:\n"
        "        problems.append('healthy is %r under disk pressure",
        PKG + '.tests.test_ci_health_signals.CheckDiskPressureTestCase',
        'stestr',
    ),
    (
        'a unit test cannot connect an internet socket',
        PKG + '/tests/network_guard.py',
        '    if sock.family in _INTERNET_FAMILIES:',
        '    if False:',
        PKG + '.tests.test_network_guard.InternetSocketsAreRefusedTestCase',
        'stestr',
    ),
    (
        'connect_ex is refused as well as connect',
        PKG + '/tests/network_guard.py',
        'def _guarded_connect_ex(self, address):\n    _refuse(self, address)\n',
        'def _guarded_connect_ex(self, address):\n',
        PKG + '.tests.test_network_guard.InternetSocketsAreRefusedTestCase',
        'stestr',
    ),
    (
        'importing the test package is what installs the guard',
        PKG + '/tests/__init__.py',
        '\nnetwork_guard.install()\n',
        '\n',
        PKG + '.tests.test_network_guard.InternetSocketsAreRefusedTestCase',
        'stestr',
    ),
    (
        'the guard leaves Unix domain sockets usable',
        PKG + '/tests/network_guard.py',
        '_INTERNET_FAMILIES = (socket.AF_INET, socket.AF_INET6)',
        '_INTERNET_FAMILIES = (socket.AF_INET, socket.AF_INET6, socket.AF_UNIX)',
        PKG + '.tests.test_network_guard.UnixSocketsStillWorkTestCase',
        'stestr',
    ),
    (
        'a unit test cannot resolve a name',
        PKG + '/tests/network_guard.py',
        '    if not _is_numeric(host):',
        '    if False:',
        PKG + '.tests.test_network_guard.NamesAreNotResolvedTestCase',
        'stestr',
    ),
    (
        'install() guards getaddrinfo, which is what urllib3 calls',
        PKG + '/tests/network_guard.py',
        '    socket.getaddrinfo = _guarded_getaddrinfo\n',
        '',
        PKG + '.tests.test_network_guard.NamesAreNotResolvedTestCase',
        'stestr',
    ),
    (
        'a reverse lookup is refused unless it is told to stay numeric',
        PKG + '/tests/network_guard.py',
        '    if not flags & socket.NI_NUMERICHOST:',
        '    if False:',
        PKG + '.tests.test_network_guard.NamesAreNotResolvedTestCase',
        'stestr',
    ),
    (
        'numeric addresses still resolve',
        PKG + '/tests/network_guard.py',
        '    try:\n        ipaddress.ip_address(host)\n',
        '    try:\n        raise ValueError(host)\n',
        PKG + '.tests.test_network_guard.NumericAddressesStillResolveTestCase',
        'stestr',
    ),
    (
        'the first server installs the recorded release, not a channel of that name',
        PKG + '/cluster.py',
        "'INSTALL_K3S_VERSION=%s sh -s - server'",
        "'INSTALL_K3S_CHANNEL=%s sh -s - server'",
        PKG + '.tests.test_cluster.InstallerIsPinnedToTheReleaseTestCase',
        'stestr',
    ),
    (
        'every other node installs the recorded release, not a channel of that name',
        PKG + '/cluster.py',
        "                    'INSTALL_K3S_VERSION=%s '\n",
        "                    'INSTALL_K3S_CHANNEL=%s '\n",
        PKG + '.tests.test_cluster.InstallerIsPinnedToTheReleaseTestCase',
        'stestr',
    ),
    # Unlike every other entry, the two below reach the network while they
    # are applied. With the harness unguarded the real create() makes its
    # release lookup; with only the lookup unguarded it resolves
    # update.k3s.io and is refused at the connect. The test fails whether
    # or not either succeeds, because it asserts on the guard's own
    # exception and on the refusal naming the host.
    (
        'the harness is refused at the lookup, before any DNS query',
        PKG + '/tests/network_guard.py',
        '    socket.getaddrinfo = _guarded_getaddrinfo\n',
        '',
        PKG + '.tests.test_network_guard.TheModuleHarnessIsGuardedTestCase',
        'tox',
    ),
    (
        'the Ansible module harness installs the guard in its own interpreter',
        PKG + '/tests/module_harness.py',
        '    network_guard.install()\n',
        '',
        PKG + '.tests.test_network_guard.TheModuleHarnessIsGuardedTestCase',
        'tox',
    ),
    (
        'create() writes the cluster state before it lists the name',
        PKG + '/cluster.py',
        '        self.set_metadata(md)\n'
        '\n'
        '        all_clusters.append(self.name)\n'
        '        self.client.set_namespace_metadata_item(\n'
        '            self.namespace, primitives.CLUSTER_LIST, all_clusters)\n',
        '        all_clusters.append(self.name)\n'
        '        self.client.set_namespace_metadata_item(\n'
        '            self.namespace, primitives.CLUSTER_LIST, all_clusters)\n'
        '\n'
        '        self.set_metadata(md)\n',
        PKG + '.tests.test_cluster.CreateWritesItsStateBeforeItsNameTestCase'
        '.test_the_metadata_is_written_before_the_name_is_listed',
        'stestr',
    ),
    (
        'a missing borrowed network is refused as a K3sClusterException',
        PKG + '/cluster.py',
        '                raise exceptions.NetworkNotFoundError(network) from e\n',
        '                raise\n',
        PKG + '.tests.test_library_api.NetworkAndSshKeyRefusalTestCase'
        '.test_a_missing_network_is_a_k3s_cluster_exception',
        'stestr',
    ),
    (
        'delete() frees a listed name which has no metadata',
        PKG + '/cluster.py',
        '                if self.name not in primitives.cluster_list(namespace_md, self.namespace):\n'
        '                    raise exceptions.ClusterNotFoundError.does_not_exist(self.name)\n',
        '                if True:\n'
        '                    raise exceptions.ClusterNotFoundError.does_not_exist(self.name)\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase',
        'stestr',
    ),
    (
        'a failed orphan network delete leaves the name listed',
        PKG + '/cluster.py',
        "        network_name = 'k3s-%s-node' % self.name\n"
        '        network = None\n',
        '        self._unlist()\n'
        "        network_name = 'k3s-%s-node' % self.name\n"
        '        network = None\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_a_failed_network_delete_leaves_the_name_listed',
        'stestr',
    ),
    (
        'the Ansible module frees a listed name without state on state: absent',
        'collection/plugins/modules/sf_k3s_cluster.py',
        '    if (cluster.get_metadata() is None\n'
        '            and not _listed_without_state(cluster)):\n',
        '    if cluster.get_metadata() is None:\n',
        PKG + '.tests.test_ansible_module.ListedWithoutStateTestCase',
        'tox',
    ),
    (
        'the Ansible module refuses a listed name without state on state: present',
        'collection/plugins/modules/sf_k3s_cluster.py',
        '    if _listed_without_state(cluster):\n'
        '        module.fail_json(\n'
        '            changed=False,\n'
        "            msg=('Cluster %s is in the cluster list",
        '    if False:\n'
        '        module.fail_json(\n'
        '            changed=False,\n'
        "            msg=('Cluster %s is in the cluster list",
        PKG + '.tests.test_ansible_module.ListedWithoutStateTestCase',
        'tox',
    ),
    (
        'a cluster list which is a string is refused, not searched',
        PKG + '/primitives.py',
        '    if not isinstance(value, list) or not all(isinstance(name, str) for name in value):\n',
        '    if False:\n',
        PKG + '.tests.test_cluster.ClusterListWhichIsNotAListTestCase',
        'stestr',
    ),
    (
        'delete() decides to free a name from a fresh read, not its cache',
        PKG + '/cluster.py',
        '            md = namespace_md.get(md_key)\n'
        '            self._metadata[md_key] = md\n',
        '            md = None\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_a_document_written_after_a_cached_miss_is_deleted_as_a_cluster',
        'stestr',
    ),
    (
        'a retried delete does not look for a network it already destroyed',
        PKG + '/cluster.py',
        "        elif md.get('node_network_created') and md.get('state') != 'deleted':\n",
        "        elif md.get('node_network_created'):\n",
        PKG + '.tests.test_cluster.DeleteInterruptedClusterTestCase'
        '.test_a_retried_delete_does_not_warn_on_a_server_without_lookup_by_name',
        'stestr',
    ),
    (
        'the free path does not find deleted networks of its name',
        PKG + '/tests/fakes.py',
        "                       if n['state'] in NETWORK_ACTIVE_STATES]\n",
        '                       ]\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_networks_earlier_clusters_of_this_name_left_deleted_are_not_found',
        'stestr',
    ),
    (
        'a delete forgets the network it destroyed, so a retry does not destroy it again',
        PKG + '/cluster.py',
        "            md['node_network'] = None\n",
        '            pass\n',
        PKG + '.tests.test_cluster.DeleteInterruptedClusterTestCase'
        '.test_a_delete_stopped_after_the_network_went_finishes_when_run_again',
        'stestr',
    ),
    (
        'an orphan network another cluster records is never deleted',
        PKG + '/cluster.py',
        "            recorded_by = _network_recorded_by(namespace_md, network['uuid'])\n",
        '            recorded_by = None\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_a_network_another_cluster_records_is_kept',
        'stestr',
    ),
    (
        'only a cluster document can keep an orphan network',
        PKG + '/cluster.py',
        '        if (key.startswith(prefix) and key not in primitives.RESERVED_METADATA_KEYS\n',
        '        if (key.startswith(prefix)\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_other_clusters_and_the_version_caches_do_not_keep_the_orphan',
        'stestr',
    ),
    (
        'delete() recovers a network create allocated and never recorded',
        PKG + '/cluster.py',
        '            self._delete_unrecorded_node_network(\n'
        '                self.client.get_namespace_metadata(self.namespace))\n',
        '            pass\n',
        PKG + '.tests.test_cluster.CreateWritesItsStateBeforeItsNameTestCase'
        '.test_an_interruption_before_the_network_is_recorded_is_recoverable',
        'stestr',
    ),
    (
        'an orphan network is deleted within the namespace',
        PKG + '/cluster.py',
        "                self.client.delete_network(network['uuid'], namespace=self.namespace)\n",
        "                self.client.delete_network(network['uuid'])\n",
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_the_network_is_deleted_within_the_namespace',
        'stestr',
    ),
    (
        'an orphan network is deleted only if the API answered with its name',
        PKG + '/cluster.py',
        "            elif (network.get('name') == network_name\n",
        '            elif (True\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_a_network_the_api_answered_with_another_name_is_kept',
        'stestr',
    ),
    (
        'an orphan network is deleted only if the API answered from this namespace',
        PKG + '/cluster.py',
        "                    and network.get('namespace', self.namespace) == self.namespace):\n",
        '                    and True):\n',
        PKG + '.tests.test_cluster.DeleteFreesAListedNameWithoutStateTestCase'
        '.test_a_network_the_api_answered_for_another_namespace_is_kept',
        'stestr',
    ),
    (
        'an ambiguous borrowed network is refused as a K3sClusterException',
        PKG + '/cluster.py',
        '                raise exceptions.NetworkNotFoundError.ambiguous(network) from e\n',
        '                raise\n',
        PKG + '.tests.test_library_api.NetworkAndSshKeyRefusalTestCase'
        '.test_an_ambiguous_network_registers_nothing',
        'stestr',
    ),
    (
        'the emptiness check cordons the node before it lists its pods',
        PKG + '/cluster.py',
        """                    self.execute_and_await(
                        [md['control_plane_nodes'][0]],
                        ['kubectl cordon %s '
                         '--kubeconfig /etc/rancher/k3s/k3s.yaml' % quoted])
""",
        '',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_the_node_is_cordoned_before_its_pods_are_listed',
        'stestr',
    ),
    (
        'a pod in the way refuses the removal',
        PKG + '/cluster.py',
        '                    if pods:\n',
        '                    if False:\n',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_a_live_pod_refuses_the_removal',
        'stestr',
    ),
    (
        "a DaemonSet's pod and a finished pod are not in the way",
        PKG + '/cluster.py',
        """    return [pod for pod in pods
            if not pod['daemonset']
            and not pod['mirror']
            and pod['phase'] not in KUBERNETES_FINISHED_POD_PHASES]""",
        '    return list(pods)',
        PKG + '.tests.test_cluster.PodsInTheWayTestCase',
        'stestr',
    ),
    (
        'a mirror pod is not in the way',
        PKG + '/cluster.py',
        "            and not pod['mirror']\n",
        '            and True\n',
        PKG + '.tests.test_cluster.PodsInTheWayTestCase'
        '.test_a_mirror_pod_is_not_in_the_way',
        'stestr',
    ),
    (
        'a result recording no output at all is not an empty node',
        PKG + '/cluster.py',
        '        if stdout is None:\n',
        '        if False:\n',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_a_result_recording_no_output_is_not_an_empty_node',
        'stestr',
    ),
    (
        'output which could not be read is not an empty node',
        PKG + '/cluster.py',
        # The whole statement, because '        if unread:' alone is a
        # substring of the same line at a deeper indent elsewhere in this
        # file and the search is not anchored to a line start.
        """        if unread:
            raise exceptions.WorkerPodsUnreadableError.not_read(""",
        """        if False:
            raise exceptions.WorkerPodsUnreadableError.not_read(""",
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_output_which_could_not_be_read_is_not_an_empty_node',
        'stestr',
    ),
    (
        'a result recording both output and a blob is not an empty node',
        PKG + '/cluster.py',
        "        if result.get('stdout') is not None and "
        "result.get('stdout_blob'):\n",
        '        if False:\n',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_a_result_recording_output_and_a_blob_is_not_an_empty_node',
        'stestr',
    ),
    (
        'the pod listing is read from the operation as it completed',
        PKG + '/cluster.py',
        '        aop = self.reap_execute(aop)\n',
        '        self.reap_execute(aop)\n',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_the_listing_is_read_from_the_operation_as_it_completed',
        'stestr',
    ),
    (
        "the refusal's message caps the pods it renders",
        PKG + '/exceptions.py',
        '            for pod in self.pods[:self.DESCRIBED_PODS])',
        '            for pod in self.pods)',
        PKG + '.tests.test_exceptions.WorkerNotEmptyErrorTestCase'
        '.test_the_rendered_list_is_capped_and_the_rest_counted',
        'stestr',
    ),
    (
        'a refusal is reported as a refusal, not as a removal which broke',
        PKG + '/cluster.py',
        '        if refused:\n',
        '        if False:\n',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_a_refusal_leaves_the_node_schedulable',
        'stestr',
    ),
    (
        'a pod listing with a line nobody can read is not an empty node',
        PKG + '/cluster.py',
        "        if readings['unreadable_lines']:\n",
        '        if False:\n',
        PKG + '.tests.test_cluster.RemoveWorkerOnlyIfEmptyTestCase'
        '.test_a_line_which_cannot_be_read_refuses_rather_than_assuming',
        'stestr',
    ),
    (
        "a command's dependency edge names the previous command on its own "
        'instance',
        PKG + '/cluster.py',
        "                if fate_share and instance_uuid in previous_op:\n"
        "                    edge['depends_on'] = [apiclient.agent_dependency(\n"
        '                        previous_op[instance_uuid])]\n',
        '                if fate_share and aops:\n'
        "                    edge['depends_on'] = [apiclient.agent_dependency(\n"
        '                        aops[-1])]\n',
        PKG + '.tests.test_cluster.ExecuteAndAwaitFateSharingTestCase'
        '.test_two_commands_on_two_instances_are_two_chains',
        'stestr',
    ),
    (
        'a cluster which cannot accept an edge is not sent one',
        PKG + '/cluster.py',
        "        fate_share = self.client.check_capability("
        "'agentoperation-dependencies')\n",
        '        fate_share = True\n',
        PKG + '.tests.test_cluster.ExecuteAndAwaitFateSharingTestCase'
        '.test_a_cluster_without_the_capability_submits_unchained_with_a_note',
        'stestr',
    ),
    (
        'the degrade note is written only when something was submitted',
        PKG + '/cluster.py',
        '        if instance_uuids and not fate_share and len(cmds) > 1:\n',
        '        if not fate_share and len(cmds) > 1:\n',
        PKG + '.tests.test_cluster.ExecuteAndAwaitFateSharingTestCase'
        '.test_a_call_with_no_instances_says_nothing',
        'stestr',
    ),
    (
        'the degrade note is written only when the edges were not declared',
        PKG + '/cluster.py',
        '        if instance_uuids and not fate_share and len(cmds) > 1:\n',
        '        if instance_uuids and len(cmds) > 1:\n',
        PKG + '.tests.test_cluster.ExecuteAndAwaitFateSharingTestCase'
        '.test_a_capable_cluster_is_told_nothing_about_fate_sharing',
        'stestr',
    ),
]


def run(test_id, runner, verbose):
    """Run one test, and say whether it failed.

    See the note on the last field of MUTATIONS for why some of these
    have to go through tox rather than straight to stestr.
    """
    if runner == 'tox':
        argv = ['tox', '-epy3', '--', test_id]
    else:
        # The tox venv's stestr if there is one, so the script works from
        # a plain shell and not only from inside an activated environment.
        stestr = os.path.join(ROOT, '.tox', 'py3', 'bin', 'stestr')
        if not os.path.exists(stestr):
            stestr = shutil.which('stestr')
        if not stestr:
            print('No stestr found. Run tox -epy3 once, or activate an')
            print('environment which has it.')
            sys.exit(2)
        # --no-subunit-trace keeps the output readable when -v is on; the
        # return code is what this reads either way.
        argv = [stestr, 'run', '--no-subunit-trace', test_id]
    # No bytecode is written for a mutated file. Python trusts a cached
    # .pyc whose recorded source mtime, in whole seconds, and size both
    # match, so two mutations of one file which happen to be the same
    # length, applied within the same second, run the first one's code
    # under the second's name. That happened, and the survivor it reported
    # was a property the suite does enforce. tox.ini sets the same for
    # the 'tox' runner; the restore puts the original's mtime back, so its
    # own cached bytecode stays valid.
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
    proc = subprocess.run(argv, cwd=ROOT, env=env, capture_output=True, text=True)
    if verbose:
        sys.stdout.write(proc.stdout[-4000:])
        sys.stdout.write(proc.stderr[-2000:])
    return proc.returncode != 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('-v', '--verbose', action='store_true',
                        help='show each test run output')
    parser.add_argument('--only', metavar='SUBSTRING',
                        help='run only mutations whose description matches')
    args = parser.parse_args()

    dirty = subprocess.run(['git', 'status', '--porcelain', '--', PKG],
                           cwd=ROOT, capture_output=True, text=True).stdout
    if dirty.strip():
        # Not refused: verifying before committing is the normal case, and
        # each file is restored from a copy taken immediately before its
        # own edit. Worth saying out loud because if this is killed
        # between the write and the restore, `git diff` will not separate
        # the mutation from your own work.
        print('Note: uncommitted changes under %s/. Each file is restored'
              % PKG)
        print('from a copy, but do not interrupt a run.\n')

    selected = [m for m in MUTATIONS
                if not args.only or args.only in m[0]]
    if not selected:
        print('No mutation matched %r' % args.only)
        return 2

    print('Checking that the suite notices %d broken properties.\n'
          % len(selected))
    survived = []
    for i, (what, relpath, old, new, test_id, runner) in enumerate(
            selected, 1):
        path = os.path.join(ROOT, relpath)
        with open(path, encoding='utf-8') as f:
            source = f.read()

        count = source.count(old)
        if count != 1:
            print('%2d. CANNOT APPLY  %s' % (i, what))
            print('       %s matches %d times in %s, expected 1.'
                  % (old.splitlines()[0][:60], count, relpath))
            print('       The code moved. Update this script, do not skip it.')
            survived.append(what)
            continue

        backup = tempfile.NamedTemporaryFile(
            prefix='mutation-', suffix=os.path.basename(relpath),
            delete=False)
        backup.close()
        shutil.copy2(path, backup.name)
        try:
            with open(path, 'w', encoding='utf-8') as f:
                f.write(source.replace(old, new))
            noticed = run(test_id, runner, args.verbose)
        finally:
            shutil.copy2(backup.name, path)
            os.unlink(backup.name)

        print('%2d. %-9s %s' % (i, 'caught' if noticed else 'SURVIVED', what))
        if not noticed:
            print('       %s passed with the property broken.' % test_id)
            survived.append(what)

    print()
    if survived:
        print('%d of %d mutations survived. Each is a property the suite'
              % (len(survived), len(selected)))
        print('claims to enforce and does not.')
        return 1
    print('All %d mutations were caught.' % len(selected))
    return 0


if __name__ == '__main__':
    sys.exit(main())
