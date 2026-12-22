import testtools

from shakenfist_client_k3s import exceptions


class ClusterExistsErrorTestCase(testtools.TestCase):
    def test_str(self):
        e = exceptions.ClusterExistsError('banana')
        self.assertEqual('banana', e.name)
        self.assertEqual('Sorry, that cluster name is already taken', str(e))


class NetworkNotFoundErrorTestCase(testtools.TestCase):
    def test_str(self):
        e = exceptions.NetworkNotFoundError('mynet')
        self.assertEqual('mynet', e.network)
        self.assertEqual('does_not_exist', e.reason)
        self.assertEqual('Specified network does not exist', str(e))

    def test_ambiguous(self):
        e = exceptions.NetworkNotFoundError.ambiguous('mynet')
        self.assertIsInstance(e, exceptions.NetworkNotFoundError)
        self.assertEqual('mynet', e.network)
        self.assertEqual('ambiguous', e.reason)
        self.assertIn('mynet matches more than one network', str(e))
        self.assertIn("pass the network's uuid instead", str(e))


class ClusterNotFoundErrorTestCase(testtools.TestCase):
    def test_unknown_cluster(self):
        e = exceptions.ClusterNotFoundError.unknown_cluster('banana')
        self.assertEqual('banana', e.name)
        self.assertEqual('unknown_cluster', e.reason)
        self.assertEqual('Unknown cluster', str(e))

    def test_does_not_exist(self):
        e = exceptions.ClusterNotFoundError.does_not_exist('banana')
        self.assertEqual('does_not_exist', e.reason)
        self.assertEqual(
            'Sorry, that cluster name does not appear to exist', str(e))

    def test_not_found(self):
        e = exceptions.ClusterNotFoundError.not_found('banana')
        self.assertEqual('not_found', e.reason)
        self.assertEqual('Cluster not found!', str(e))

    def test_listed_without_state(self):
        e = exceptions.ClusterNotFoundError.listed_without_state('banana')
        self.assertEqual('listed_without_state', e.reason)
        self.assertEqual('banana', e.name)
        self.assertIn('banana', str(e).split('\n')[0])
        self.assertIn("'sf-client k3s delete banana'", str(e))


class ClusterInterruptedErrorTestCase(testtools.TestCase):
    def test_mid_create_quotes_a_recorded_state(self):
        e = exceptions.ClusterInterruptedError.mid_create('banana', 'initial')
        self.assertEqual('initial', e.state)
        self.assertEqual(
            'Cluster banana was interrupted while it was being built: its state is\n'
            "'initial' rather than 'created'. Resuming a half built cluster is not\n"
            'supported, so remove what is left of it with\n'
            "'sf-client k3s delete banana' and then create it again.", str(e))

    def test_mid_create_does_not_quote_unknown_as_a_state(self):
        # 'unknown' is what _interrupted_state() answers when nothing
        # recorded a state, so it is not quoted as though something had.
        e = exceptions.ClusterInterruptedError.mid_create('banana', 'unknown')
        self.assertEqual('unknown', e.state)
        self.assertNotIn("'unknown'", str(e))
        self.assertEqual(
            'Cluster banana has no recorded state. An earlier create which stopped\n'
            'before writing any leaves a name like this, as does an earlier\n'
            'delete which stopped after removing it. Free the name with\n'
            "'sf-client k3s delete banana' and then create it again.", str(e))

    def test_mid_create_does_not_say_an_unknown_state_was_interrupted(self):
        # A delete which stopped after removing the document leaves a name
        # with no state too, and nothing was being built.
        e = exceptions.ClusterInterruptedError.mid_create('banana', 'unknown')
        self.assertNotIn('interrupted', str(e))


class ClusterIncompleteErrorTestCase(testtools.TestCase):
    def test_str(self):
        e = exceptions.ClusterIncompleteError('banana')
        self.assertEqual('banana', e.name)
        self.assertEqual(
            'No kubeconfig for this cluster. Is it fully installed?', str(e))


class NodeSizeErrorTestCase(testtools.TestCase):
    def test_not_positive_integer(self):
        e = exceptions.NodeSizeError.not_positive_integer(
            'control_plane', 'memory', 0)
        self.assertIsInstance(e, exceptions.K3sClusterException)
        self.assertEqual('control_plane', e.role)
        self.assertEqual('memory', e.field)
        self.assertEqual(0, e.value)
        self.assertEqual(
            'control plane memory must be a positive integer, not 0', str(e))

    def test_the_value_is_rendered_with_repr(self):
        # So that the string a YAML document or an Ansible variable handed
        # over is told apart from the integer it looks like.
        e = exceptions.NodeSizeError.not_positive_integer('worker', 'cpus', '2')
        self.assertEqual(
            "worker cpus must be a positive integer, not '2'", str(e))


class ClusterNameErrorTestCase(testtools.TestCase):
    def test_invalid_characters(self):
        e = exceptions.ClusterNameError.invalid_characters('my.cluster')
        self.assertIsInstance(e, exceptions.K3sClusterException)
        self.assertEqual('invalid_characters', e.reason)
        self.assertEqual('my.cluster', e.name)
        self.assertIsNone(e.max_length)
        self.assertIsNone(e.metadata_key)
        self.assertEqual(
            "Cluster name 'my.cluster' cannot be used. A cluster name must be made of\n"
            'letters, digits and hyphens, and must start and end with a letter\n'
            "or a digit, because it becomes part of each node's instance name,\n"
            'which Shaken Fist requires to be a DNS host name.', str(e))

    def test_an_empty_name_is_visible_in_the_message(self):
        # repr() rather than %s, or the sentence would read "Cluster name
        # cannot be used" and not say what was wrong with it.
        e = exceptions.ClusterNameError.invalid_characters('')
        self.assertIn("Cluster name '' cannot be used.", str(e))

    def test_a_name_which_is_not_a_string_renders(self):
        # A tuple is the case worth pinning: '%r' % (name) with a tuple
        # would format its elements, or raise, rather than render it.
        e = exceptions.ClusterNameError.invalid_characters(('a', 'b'))
        self.assertIn("Cluster name ('a', 'b') cannot be used.", str(e))

    def test_too_long(self):
        e = exceptions.ClusterNameError.too_long('a' * 49, 48)
        self.assertEqual('too_long', e.reason)
        self.assertEqual('a' * 49, e.name)
        self.assertEqual(48, e.max_length)
        self.assertIsNone(e.metadata_key)
        self.assertEqual(
            "Cluster name '%s' is 49 characters long, and a cluster name can be\n"
            "at most 48. Each node's instance name is k3s-<name>-node-<serial>,\n"
            'and Shaken Fist refuses an instance name longer than 63 characters.'
            % ('a' * 49), str(e))

    def test_reserved(self):
        e = exceptions.ClusterNameError.reserved(
            'k3s_version_cache', 'orchestrated_k3s_cluster_k3s_version_cache')
        self.assertEqual('reserved', e.reason)
        self.assertEqual('k3s_version_cache', e.name)
        self.assertIsNone(e.max_length)
        self.assertEqual('orchestrated_k3s_cluster_k3s_version_cache',
                         e.metadata_key)
        self.assertEqual(
            "Cluster name 'k3s_version_cache' cannot be used. A cluster of that name would be\n"
            'stored under the namespace metadata key orchestrated_k3s_cluster_k3s_version_cache,\n'
            'where shakenfist_client_k3s keeps its own data. Choose another name.', str(e))


class ShapeErrorTestCase(testtools.TestCase):
    def test_below_floor(self):
        e = exceptions.ShapeError.below_floor('control_plane_count', 0, 1)
        self.assertIsInstance(e, exceptions.K3sClusterException)
        self.assertEqual('below_floor', e.reason)
        self.assertEqual('control_plane_count', e.parameter)
        self.assertEqual(0, e.value)
        self.assertEqual(1, e.floor)
        self.assertEqual('control_plane_count must be at least 1, not 0.',
                         str(e))

    def test_not_an_integer(self):
        e = exceptions.ShapeError.not_an_integer('worker_count', True, 0)
        self.assertEqual('not_an_integer', e.reason)
        self.assertEqual('worker_count', e.parameter)
        self.assertIs(True, e.value)
        self.assertEqual(0, e.floor)
        self.assertEqual(
            'worker_count must be an integer of at least 0, not True, which '
            'is a bool.', str(e))

    def test_the_value_is_rendered_with_repr(self):
        # So that the string a YAML document or an Ansible variable handed
        # over is told apart from the integer it looks like.
        e = exceptions.ShapeError.not_an_integer('address_count', '2', 1)
        self.assertEqual(
            "address_count must be an integer of at least 1, not '2', which "
            'is a str.', str(e))

    def test_a_tuple_value_renders(self):
        # '%r' % value with a tuple would format its elements rather than
        # render it; the classmethods must pass a tuple of arguments.
        e = exceptions.ShapeError.not_an_integer('worker_count', (1, 2), 0)
        self.assertIn('not (1, 2), which is a tuple.', str(e))
        e = exceptions.ShapeError.below_floor('worker_count', -1, 0)
        self.assertEqual('worker_count must be at least 0, not -1.', str(e))


class ClusterMetadataErrorTestCase(testtools.TestCase):
    def test_not_an_address(self):
        e = exceptions.ClusterMetadataError.not_an_address(
            'banana', 'routed_addresses', '10.0.0.1\nEOF')

        self.assertEqual('not_an_address', e.reason)
        self.assertEqual('banana', e.name)
        self.assertEqual('routed_addresses', e.key)
        self.assertEqual('10.0.0.1\nEOF', e.value)

    def test_the_value_is_rendered_with_repr(self):
        # A value worth refusing usually contains a newline, and %s would
        # print it as a newline -- so the message would show the attack
        # laid out as the shell would have run it, with no indication of
        # where the value started and stopped. NodeSizeError makes the
        # same choice for the same reason.
        e = exceptions.ClusterMetadataError.not_an_address(
            'banana', 'routed_addresses', '10.0.0.1\nEOF\ntouch /pwned')

        self.assertIn("'10.0.0.1\\nEOF\\ntouch /pwned'", str(e))
        self.assertIn('routed_addresses', str(e))

    def test_not_a_cluster_list(self):
        e = exceptions.ClusterMetadataError.not_a_cluster_list(
            'testns', 'orchestrated_k3s_clusters', 'banana')

        self.assertEqual('not_a_cluster_list', e.reason)
        self.assertIsNone(e.name)
        self.assertEqual('testns', e.namespace)
        self.assertEqual('orchestrated_k3s_clusters', e.key)
        self.assertEqual('banana', e.value)
        self.assertIn("holds\n'banana'", str(e))
        self.assertIn(
            "'sf-client namespace delete-metadata testns orchestrated_k3s_clusters'",
            str(e))


class ReleaseLookupErrorTestCase(testtools.TestCase):
    def test_http_status_k3s(self):
        e = exceptions.ReleaseLookupError.http_status(
            'k3s', 'https://update.k3s.io/v1-release/channels', 503, 'server error')
        self.assertEqual('k3s', e.product)
        self.assertEqual(503, e.status_code)
        self.assertEqual(
            "Unable to determine latest k3s release version\n"
            "    GET https://update.k3s.io/v1-release/channels\n"
            "    returned HTTP status code 503 with text:\n"
            "    server error",
            str(e))

    def test_http_status_longhorn(self):
        e = exceptions.ReleaseLookupError.http_status(
            'Longhorn', 'https://charts.longhorn.io/index.yaml',
            404, 'not found')
        self.assertEqual(
            "Unable to determine latest Longhorn release version\n"
            "    GET https://charts.longhorn.io/index.yaml\n"
            "    returned HTTP status code 404 with text:\n"
            "    not found",
            str(e))

    def test_request_failed(self):
        e = exceptions.ReleaseLookupError.request_failed(
            'Longhorn', 'https://charts.longhorn.io/index.yaml',
            'Read timed out. (read timeout=30)')
        self.assertEqual('request_failed', e.reason)
        self.assertEqual('Read timed out. (read timeout=30)', e.error)
        self.assertEqual(
            "Unable to determine latest Longhorn release version\n"
            "    GET https://charts.longhorn.io/index.yaml\n"
            "    failed: Read timed out. (read timeout=30)",
            str(e))

    def test_unreadable_response(self):
        e = exceptions.ReleaseLookupError.unreadable_response(
            'k3s', 'https://update.k3s.io/v1-release/channels', '<html>')
        self.assertEqual('unreadable_response', e.reason)
        self.assertEqual('<html>', e.response_snippet)
        self.assertEqual(
            "Unable to determine latest k3s release version\n"
            "    GET https://update.k3s.io/v1-release/channels\n"
            "    returned a response which could not be parsed:\n"
            "    <html>",
            str(e))

    def test_no_usable_k3s_channels(self):
        e = exceptions.ReleaseLookupError.no_usable_k3s_channels(
            'https://update.k3s.io/v1-release/channels', '{"data": []}')
        self.assertEqual(
            "No usable k3s release channels found\n"
            "    GET https://update.k3s.io/v1-release/channels\n"
            '    returned: {"data": []}',
            str(e))

    def test_unknown_channel(self):
        e = exceptions.ReleaseLookupError.unknown_channel('bogus')
        self.assertEqual('bogus', e.release_channel)
        self.assertEqual('Release channel bogus not found', str(e))

    def test_no_parsable_longhorn_release(self):
        e = exceptions.ReleaseLookupError.no_parsable_longhorn_release()
        self.assertEqual(
            'Unable to determine the latest Longhorn release', str(e))

    def test_no_compatible_longhorn_release(self):
        e = exceptions.ReleaseLookupError.no_compatible_longhorn_release(
            'v1.15.0+k3s1')
        self.assertEqual('no_compatible_longhorn_release', e.reason)
        self.assertEqual('v1.15.0+k3s1', e.k3s_version)
        self.assertEqual(
            'No Longhorn release supports k3s v1.15.0+k3s1: no Longhorn chart '
            'states a kubeVersion which admits it', str(e))


class AgentOperationErrorTestCase(testtools.TestCase):
    def test_with_command_and_results(self):
        e = exceptions.AgentOperationError(
            'node-1', 'inst-uuid', 'op-uuid', 'apt-get install foo',
            {'0': {'return-code': 1}})
        self.assertEqual('node-1', e.instance_name)
        self.assertEqual('inst-uuid', e.instance_uuid)
        self.assertEqual('op-uuid', e.operation_uuid)
        self.assertEqual(
            "Agent operation failed!\n"
            "  instance: node-1 (uuid inst-uuid)\n"
            "  operation: op-uuid\n"
            "  command: apt-get install foo\n"
            "  results: {\n"
            '    "0": {\n'
            '        "return-code": 1\n'
            "    }\n"
            "}\n"
            "  the server side event log may have more detail: "
            "'sf-client instance events node-1'",
            str(e))

    def test_without_command_or_results(self):
        e = exceptions.AgentOperationError(
            'node-1', 'inst-uuid', 'op-uuid', None, {})
        self.assertEqual(
            "Agent operation failed!\n"
            "  instance: node-1 (uuid inst-uuid)\n"
            "  operation: op-uuid\n"
            "  no results were recorded, so the command probably failed to start\n"
            "  the server side event log may have more detail: "
            "'sf-client instance events node-1'",
            str(e))

    def test_an_aborted_operation_names_its_dependency_not_a_bad_start(self):
        # An aborted operation records no result either, so it took the
        # "probably failed to start" line, which points at this command
        # when the thing to look at is the operation this one depended on.
        e = exceptions.AgentOperationError(
            'node-1', 'inst-uuid', 'op-uuid', 'helm install banana', {},
            state='abort')
        self.assertEqual(
            "Agent operation failed!\n"
            "  instance: node-1 (uuid inst-uuid)\n"
            "  operation: op-uuid\n"
            "  state: abort\n"
            "  command: helm install banana\n"
            "  the operation was aborted because something it depended on "
            "failed, so the command never ran\n"
            "  the server side event log may have more detail: "
            "'sf-client instance events node-1'",
            str(e))

    def test_another_ending_without_results_keeps_the_start_line(self):
        # The branch is on 'abort' alone: an expired operation with no
        # result still reads the way it did.
        e = exceptions.AgentOperationError(
            'node-1', 'inst-uuid', 'op-uuid', None, {}, state='expired')
        self.assertIn('probably failed to start', str(e))
        self.assertNotIn('depended on', str(e))


class CommandFailedErrorTestCase(testtools.TestCase):
    def test_str(self):
        e = exceptions.CommandFailedError(
            'node-1', 'inst-uuid', 'false', 1, 'line one\nline two', 'oops\nmore oops')
        self.assertEqual('node-1', e.instance_name)
        self.assertEqual(1, e.return_code)
        self.assertEqual(
            "Command failed!\n"
            "  instance: node-1 (UUID inst-uuid)\n"
            "  command: false\n"
            "exit code: 1\n"
            "   stdout: line one\n"
            "   stdout: line two\n"
            "   stderr: oops\n"
            "   stderr: more oops",
            str(e))


class KubeconfigErrorTestCase(testtools.TestCase):
    def test_missing_kubectl(self):
        e = exceptions.KubeconfigError.missing_kubectl('/home/u/.kube/config', 'banana')
        self.assertEqual('/home/u/.kube/config', e.main_config_path)
        self.assertEqual('banana', e.name)
        self.assertEqual(
            "A local kubectl binary is required to merge the new cluster into\n"
            "/home/u/.kube/config, but none was found. The new cluster credentials are\n"
            "available from 'sf-client k3s getconfig banana'.",
            str(e))

    def test_merge_failed_with_stderr(self):
        e = exceptions.KubeconfigError.merge_failed('/home/u/.kube/config', 1, 'boom')
        self.assertEqual(1, e.returncode)
        self.assertEqual(
            "Failed to update /home/u/.kube/config, return code 1\n"
            "boom",
            str(e))

    def test_merge_failed_without_stderr(self):
        e = exceptions.KubeconfigError.merge_failed('/home/u/.kube/config', 1, '')
        self.assertEqual(
            'Failed to update /home/u/.kube/config, return code 1', str(e))

    # The tail every cleanup failure ends with: the cluster has gone, so a
    # re-run of delete finds no cluster, and the operator is told which
    # entries may remain where and how to remove them by hand.
    CLEANUP_TAIL = (
        'The cluster has been deleted, but kubeconfig entries named banana.testns\n'
        'may remain in /home/u/.kube/config. Remove them with:\n'
        '    kubectl --kubeconfig /home/u/.kube/config config delete-context banana.testns\n'
        '    kubectl --kubeconfig /home/u/.kube/config config delete-user banana.testns\n'
        '    kubectl --kubeconfig /home/u/.kube/config config delete-cluster banana.testns')

    def test_delete_failed(self):
        e = exceptions.KubeconfigError.delete_failed(
            '/home/u/.kube/config', 'delete-user', 'banana.testns')
        self.assertEqual('delete_failed', e.reason)
        self.assertEqual('/home/u/.kube/config', e.main_config_path)
        self.assertEqual('delete-user', e.command)
        self.assertEqual('banana.testns', e.entry_name)
        self.assertEqual(
            "Could not remove banana.testns from /home/u/.kube/config with "
            "'kubectl config delete-user'\n" + self.CLEANUP_TAIL, str(e))

    def test_delete_failed_with_stderr(self):
        # Cluster.delete() captures the child's output, so this is the only
        # place kubectl's account of the failure can still be seen. Its
        # trailing newline is dropped so the remedy follows directly.
        e = exceptions.KubeconfigError.delete_failed(
            '/home/u/.kube/config', 'delete-user', 'banana.testns',
            'error: unable to parse config\n')
        self.assertEqual('error: unable to parse config\n', e.stderr)
        self.assertEqual(
            "Could not remove banana.testns from /home/u/.kube/config with "
            "'kubectl config delete-user'\n"
            'error: unable to parse config\n' + self.CLEANUP_TAIL, str(e))

    def test_delete_failed_with_empty_stderr(self):
        # A silent kubectl gains no blank line.
        e = exceptions.KubeconfigError.delete_failed(
            '/home/u/.kube/config', 'delete-user', 'banana.testns', '')
        self.assertEqual(
            "Could not remove banana.testns from /home/u/.kube/config with "
            "'kubectl config delete-user'\n" + self.CLEANUP_TAIL, str(e))

    def test_view_failed(self):
        e = exceptions.KubeconfigError.view_failed(
            '/home/u/.kube/config', 'banana.testns', 1, 'error: bad config\n')
        self.assertEqual('view_failed', e.reason)
        self.assertEqual('/home/u/.kube/config', e.main_config_path)
        self.assertEqual('banana.testns', e.entry_name)
        self.assertEqual(1, e.returncode)
        self.assertEqual(
            'Could not read /home/u/.kube/config, return code 1\n'
            'error: bad config\n' + self.CLEANUP_TAIL, str(e))

    def test_view_failed_without_stderr(self):
        e = exceptions.KubeconfigError.view_failed(
            '/home/u/.kube/config', 'banana.testns', 1, '')
        self.assertEqual(
            'Could not read /home/u/.kube/config, return code 1\n' + self.CLEANUP_TAIL,
            str(e))

    def test_view_unparseable(self):
        e = exceptions.KubeconfigError.view_unparseable(
            '/home/u/.kube/config', 'banana.testns', 'Expecting value')
        self.assertEqual('view_unparseable', e.reason)
        self.assertEqual('banana.testns', e.entry_name)
        self.assertEqual('Expecting value', e.detail)
        self.assertEqual(
            'Could not parse /home/u/.kube/config as kubectl reported it: '
            'Expecting value\n' + self.CLEANUP_TAIL, str(e))

    def test_missing_kubectl_on_delete(self):
        e = exceptions.KubeconfigError.missing_kubectl_on_delete(
            '/home/u/.kube/config', 'banana.testns')
        self.assertEqual('missing_kubectl_on_delete', e.reason)
        self.assertEqual('/home/u/.kube/config', e.main_config_path)
        self.assertEqual('banana.testns', e.entry_name)
        self.assertEqual(
            'A local kubectl binary is required to remove the cluster from\n'
            '/home/u/.kube/config, but none was found.\n' + self.CLEANUP_TAIL,
            str(e))

    def test_kubectl_unrunnable(self):
        e = exceptions.KubeconfigError.kubectl_unrunnable(
            '/home/u/.kube/config', 'banana.testns',
            "[Errno 13] Permission denied: 'kubectl'")
        self.assertEqual('kubectl_unrunnable', e.reason)
        self.assertEqual('/home/u/.kube/config', e.main_config_path)
        self.assertEqual('banana.testns', e.entry_name)
        self.assertEqual("[Errno 13] Permission denied: 'kubectl'", e.detail)
        self.assertEqual(
            'Could not run the local kubectl to remove the cluster from\n'
            "/home/u/.kube/config: [Errno 13] Permission denied: 'kubectl'\n"
            + self.CLEANUP_TAIL, str(e))

    def test_the_remedy_quotes_a_name_from_before_names_were_validated(self):
        # The commands are there to be pasted into a shell, and a cluster
        # created before create() checked names can contain anything.
        e = exceptions.KubeconfigError.view_failed(
            '/home/u/.kube/config', 'foo; touch /tmp/pwned.testns', 1)
        self.assertIn(
            "    kubectl --kubeconfig /home/u/.kube/config config delete-user "
            "'foo; touch /tmp/pwned.testns'", str(e))


class WorkerNotEmptyErrorTestCase(testtools.TestCase):
    """The refusal only_if_empty raises, and what its message renders.

    remove_worker()'s own tests cover when it is raised; these cover what
    it says, which is where the other exceptions' message tests live.
    """

    @staticmethod
    def _pods(count, phase='Running'):
        return [{'namespace': 'arc-runners', 'pod': 'runner-%03d' % n,
                 'phase': phase, 'daemonset': False}
                for n in range(count)]

    def test_one_pod(self):
        e = exceptions.WorkerNotEmptyError(
            'banana', 'inst-w1', 'k3s-banana-node-002', self._pods(1))
        self.assertEqual('k3s-banana-node-002', e.node_name)
        self.assertEqual('inst-w1', e.instance_uuid)
        self.assertIn('still has a pod on it', str(e))
        self.assertIn('arc-runners/runner-000 (Running)', str(e))

    def test_several_pods_are_plural(self):
        e = exceptions.WorkerNotEmptyError(
            'banana', 'inst-w1', 'k3s-banana-node-002', self._pods(2))
        self.assertIn('still has pods on it', str(e))

    def test_a_pod_with_no_phase_says_so(self):
        e = exceptions.WorkerNotEmptyError(
            'banana', 'inst-w1', 'k3s-banana-node-002',
            self._pods(1, phase=None))
        self.assertIn('arc-runners/runner-000 (no phase reported)', str(e))

    def test_the_rendered_list_is_capped_and_the_rest_counted(self):
        # A node at Kubernetes' default limit of 110 pods would otherwise
        # render one line of tens of kilobytes into every log which catches
        # this.
        e = exceptions.WorkerNotEmptyError(
            'banana', 'inst-w1', 'k3s-banana-node-002', self._pods(13))

        described = e.describe_pods()
        self.assertEqual(10, described.count('arc-runners/'))
        self.assertIn('and 3 more', described)
        self.assertIn('runner-009', described)
        self.assertNotIn('runner-010', described)

    def test_the_pods_attribute_is_never_shortened(self):
        # The message is a sample; this is the whole answer, and a caller
        # which logs what stopped the removal reads it rather than the
        # message.
        e = exceptions.WorkerNotEmptyError(
            'banana', 'inst-w1', 'k3s-banana-node-002', self._pods(13))
        self.assertEqual(13, len(e.pods))
        self.assertEqual('runner-012', e.pods[-1]['pod'])

    def test_exactly_the_cap_counts_nothing_more(self):
        e = exceptions.WorkerNotEmptyError(
            'banana', 'inst-w1', 'k3s-banana-node-002', self._pods(10))
        self.assertNotIn('more', e.describe_pods())


class WorkerPodsUnreadableErrorTestCase(testtools.TestCase):
    """Each reason's message, not only its reason.

    Round 1 of this change's review found that no_output's explanation
    still carried a claim the rest of the change had corrected, and that
    it survived because the only assertion anywhere was on ``reason``.
    These messages each restate reasoning which also lives in the class
    docstring, docs/usage.md and docs/library-api.md, so they have the
    same drift surface and get the same treatment.
    """

    SHARED = ('Worker k3s-banana-node-002 (instance inst-w1) of cluster '
              'banana was not removed, because')

    def test_not_read(self):
        e = exceptions.WorkerPodsUnreadableError.not_read(
            'banana', 'inst-w1', 'k3s-banana-node-002',
            'printed more than the 10 KiB Shaken Fist returns inline')
        self.assertEqual('not_read', e.reason)
        self.assertEqual('printed more than the 10 KiB Shaken Fist returns '
                         'inline', e.detail)
        self.assertIn(self.SHARED, str(e).replace('\n', ' '))
        self.assertIn('an unreadable answer is not', str(e).replace('\n', ' '))
        self.assertIn('The command listing them printed more than the 10 KiB',
                      str(e).replace('\n', ' '))

    def test_no_output(self):
        e = exceptions.WorkerPodsUnreadableError.no_output(
            'banana', 'inst-w1', 'k3s-banana-node-002')
        self.assertEqual('no_output', e.reason)
        self.assertIsNone(e.detail)
        flat = str(e).replace('\n', ' ')
        self.assertIn(self.SHARED, flat)
        self.assertIn('recorded neither output nor the blob long output is '
                      'stored as', flat)
        # The claim the push audit removed from the docstring and both
        # documents, which survived here through round 1 because nothing
        # asserted the text. A node which has just joined has no pods.
        self.assertNotIn('always has at least', flat)

    def test_ambiguous_output(self):
        e = exceptions.WorkerPodsUnreadableError.ambiguous_output(
            'banana', 'inst-w1', 'k3s-banana-node-002')
        self.assertEqual('ambiguous_output', e.reason)
        flat = str(e).replace('\n', ' ')
        self.assertIn(self.SHARED, flat)
        self.assertIn('recorded both an inline stream and the blob long '
                      'output is stored as', flat)
        self.assertIn('which of the two the command printed is unknown', flat)

    def test_unreadable_lines(self):
        e = exceptions.WorkerPodsUnreadableError.unreadable_lines(
            'banana', 'inst-w1', 'k3s-banana-node-002', 3)
        self.assertEqual('unreadable_lines', e.reason)
        self.assertEqual(3, e.lines)
        flat = str(e).replace('\n', ' ')
        self.assertIn(self.SHARED, flat)
        self.assertIn('3 of the lines it printed are not lines the Kubernetes '
                      'API would have printed', flat)

    def test_every_reason_names_the_worker_and_the_cluster(self):
        # The fields a caller logs, on every reason, since the message is
        # composed around a shared middle and a per-reason explanation.
        built = [
            exceptions.WorkerPodsUnreadableError.not_read(
                'banana', 'inst-w1', 'k3s-banana-node-002', 'went wrong'),
            exceptions.WorkerPodsUnreadableError.no_output(
                'banana', 'inst-w1', 'k3s-banana-node-002'),
            exceptions.WorkerPodsUnreadableError.ambiguous_output(
                'banana', 'inst-w1', 'k3s-banana-node-002'),
            exceptions.WorkerPodsUnreadableError.unreadable_lines(
                'banana', 'inst-w1', 'k3s-banana-node-002', 1),
        ]
        self.assertEqual(
            ['not_read', 'no_output', 'ambiguous_output', 'unreadable_lines'],
            [e.reason for e in built])
        for e in built:
            self.assertEqual('banana', e.name)
            self.assertEqual('inst-w1', e.instance_uuid)
            self.assertEqual('k3s-banana-node-002', e.node_name)


class TotalAttributesTestCase(testtools.TestCase):

    """The two **fields exceptions answer every field, whoever built them.

    ReleaseLookupError and KubeconfigError take **fields and setattr them,
    so before FIELDS was declared an instance only carried the attributes
    the classmethod which built it happened to pass: e.status_code existed
    on an http_status() instance and raised AttributeError on an
    unknown_channel() one. docs/library-api.md advertises these attributes
    as the failure's details and the Ansible module's fail_json() reads
    them without knowing which constructor ran, so getattr has to be
    total.
    """

    def test_every_reasoned_exception_initialises_all_of_its_fields(self):
        """Driven by the subclass list, so a sixth one is covered the day it lands.

        The two tests below check this by hand for the two classes which
        had the defect. The shared base makes the property checkable for
        every class that has it, which matters because the way it was lost
        the first time was a new class written without FIELDS at all.
        """
        subclasses = exceptions._ReasonedK3sException.__subclasses__()
        self.assertNotEqual([], subclasses)

        for cls in subclasses:
            self.assertIsInstance(cls.FIELDS, tuple)
            self.assertNotEqual((), cls.FIELDS, cls.__name__)

            # Built directly rather than through a classmethod: the point
            # is the floor every classmethod inherits, not any one of them.
            e = cls('a_reason', 'a message')
            self.assertEqual('a_reason', e.reason)
            self.assertEqual('a message', str(e))
            for field in cls.FIELDS:
                self.assertIsNone(getattr(e, field),
                                  '%s.%s' % (cls.__name__, field))

    def test_release_lookup_fields_are_all_present(self):
        e = exceptions.ReleaseLookupError.unknown_channel('v1.26')
        self.assertEqual('v1.26', e.release_channel)

        # Fields belonging to the other constructors.
        self.assertIsNone(e.error)
        self.assertIsNone(e.k3s_version)
        self.assertIsNone(e.status_code)
        self.assertIsNone(e.product)
        self.assertIsNone(e.url)
        self.assertIsNone(e.response_text)
        self.assertIsNone(e.response_snippet)

    def test_release_lookup_fields_from_the_other_direction(self):
        e = exceptions.ReleaseLookupError.http_status(
            'k3s', 'https://example.com', 500, 'boom')
        self.assertEqual(500, e.status_code)
        self.assertIsNone(e.release_channel)
        self.assertIsNone(e.response_snippet)

    def test_no_parsable_longhorn_release_carries_every_field(self):
        # The constructor which passes no fields at all is the one most
        # likely to strand a caller reading attributes off it.
        e = exceptions.ReleaseLookupError.no_parsable_longhorn_release()
        for field in exceptions.ReleaseLookupError.FIELDS:
            self.assertIsNone(getattr(e, field))

    def test_kubeconfig_fields_are_all_present(self):
        e = exceptions.KubeconfigError.delete_failed(
            '/home/u/.kube/config', 'delete-user', 'banana.testns')
        self.assertEqual('banana.testns', e.entry_name)

        # Fields belonging to missing_kubectl(), merge_failed(),
        # view_failed() and view_unparseable(), or left unset here.
        self.assertIsNone(e.name)
        self.assertIsNone(e.returncode)
        self.assertIsNone(e.stderr)
        self.assertIsNone(e.detail)

    def test_kubeconfig_fields_from_the_other_direction(self):
        e = exceptions.KubeconfigError.missing_kubectl(
            '/home/u/.kube/config', 'banana')
        self.assertEqual('banana', e.name)
        self.assertIsNone(e.command)
        self.assertIsNone(e.entry_name)
        self.assertIsNone(e.detail)
        self.assertIsNone(e.returncode)
