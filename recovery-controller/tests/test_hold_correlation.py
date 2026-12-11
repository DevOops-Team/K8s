import copy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError
from integrations.dynamodb import Store
from recovery.hold_correlation import group_key
from recovery.retry_policy import Runner
from test_checkpoint_contract import WarningProducer


def init(**changes):
    return dict(event_id='init', component='ckpt-init', exit_code=4, detail={'transient': False},
                job_id='job', generation=1, cluster='eks-b', node='node',
                pod_uid='pod', jobset_uid='js', **changes)


def classifier():
    return dict(event_id='classifier', classification_type='fault.detected', source='pod',
                category='infra', suggested_action='hold', job_id='job', generation=1,
                cluster='eks-b', node='node')


class Table:
    """Small durable inbox fake; conditional writes can be interrupted between operations."""
    name = 'recovery'

    def __init__(self):
        self.items = {}
        self.meta = SimpleNamespace(client=SimpleNamespace(transact_write_items=self.transaction))
        self.after_anchor = None
        self.before_transaction = None
        self.scans = 0

    def get_item(self, Key, **_):
        value = self.items.get(Key['pk'])
        return {'Item': copy.deepcopy(value)} if value else {}

    def scan(self, **_):
        self.scans += 1
        return {'Items': copy.deepcopy(list(self.items.values()))}

    def put_item(self, Item, **kw):
        old = self.items.get(Item['pk'])
        if (old and kw.get('ConditionExpression') == 'attribute_not_exists(pk)') or (
                kw.get('ConditionExpression') == 'event_id = :old' and
                (not old or old['event_id'] != kw['ExpressionAttributeValues'][':old'])):
            raise ClientError({'Error': {'Code': 'ConditionalCheckFailedException'}}, 'PutItem')
        self.items[Item['pk']] = copy.deepcopy(Item)
        if Item.get('kind') == 'hold-group' and self.after_anchor:
            callback, self.after_anchor = self.after_anchor, None
            callback()
        return {}

    def update_item(self, Key, ExpressionAttributeNames, ExpressionAttributeValues, ReturnValues, **_):
        item = self.items[Key['pk']]
        old = copy.deepcopy(item)
        for name, key in ExpressionAttributeNames.items():
            if name != '#prior_state': item[key] = copy.deepcopy(ExpressionAttributeValues[':' + name[1:]])
        if ':history_entry' in ExpressionAttributeValues:
            v = ExpressionAttributeValues
            item['hold_history'] = item.get('hold_history', v[':history_seed']) + v[':history_entry']
        return {'Attributes': old if ReturnValues == 'ALL_OLD' else copy.deepcopy(item)}

    def transaction(self, TransactItems):
        if self.before_transaction:
            callback, self.before_transaction = self.before_transaction, None
            callback()
        parent, child = [op['Update'] for op in TransactItems]
        owner, incoming = [self.items[op['Key']['pk']] for op in (parent, child)]
        pv, cv = parent['ExpressionAttributeValues'], child['ExpressionAttributeValues']
        valid = (owner['state'] == 'HOLD' and not owner.get('hold_configuration_retry')
                 and not owner.get('hold_recheck_retired')
                 and not owner.get('relocation_request') and incoming['state'] == cv[':prior']
                 and (':updated' not in pv or owner['updated_at'] == pv[':updated']))
        if not valid:
            raise ClientError({'Error': {'Code': 'TransactionCanceledException'},
                               'CancellationReasons': [{'Code': 'ConditionalCheckFailed'}, {'Code': 'None'}]}, 'TransactWriteItems')
        owner.setdefault('related_hold_event_ids', set()).update(pv[':ids'])
        if ':init' in pv: owner['related_init_failure'] = copy.deepcopy(pv[':init'])
        for name,field in parent['ExpressionAttributeNames'].items():
            if name.startswith('#primary'):owner[field]=copy.deepcopy(pv[':'+name[1:]])
        for name, key in child['ExpressionAttributeNames'].items():
            if name != '#state': incoming[key] = copy.deepcopy(cv[':' + name[1:]])


class HoldCorrelationTests(unittest.TestCase):
    def setUp(self):
        self.table = Table()
        self.store = Store(self.table, Mock(), clock=lambda: 100)
        self.metrics = SimpleNamespace(record_hold=Mock(), record_rejected=Mock())
        self.patcher = patch.dict('sys.modules', {'runtime.metrics': self.metrics})
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        for event in (init(), classifier()): self.store.accept(event, event['event_id'])

    def hold(self, rid):
        if rid == 'init':
            return self.store.save(rid, state='HOLD', action='HOLD', failure_class='INIT_NON_TRANSIENT_FAILURE',
                reason='init failure is not transient; verify permissions and configuration before retry')
        return self.store.save(rid, state='HOLD', action='HOLD', reason='HOLD')

    def test_both_orders_prefer_init_reason_and_count_once(self):
        for first, second in [('init', 'classifier'), ('classifier', 'init')]:
            with self.subTest(first=first):
                self.setUp()
                before = self.hold(first)
                follower = self.hold(second)
                root = self.store.get(first)
                self.assertEqual((follower['state'], follower['related_event_id']), ('IGNORED', first))
                self.assertEqual(root['hold_reason_code'], 'init_non_transient_failure')
                self.assertEqual(root['hold_diagnostic']['recorded_at'], before['hold_diagnostic']['recorded_at'])
                self.assertEqual(root['related_hold_event_ids'], {second})
                self.assertEqual(self.metrics.record_hold.call_count, 1)
                self.assertEqual(self.store.get(second)['event']['event_id'], second)

    def test_redelivery_is_idempotent_and_publishes_link_not_second_held(self):
        self.hold('init')
        child = self.hold('classifier')
        self.store.accept(classifier(), 'classifier')
        self.assertEqual(self.store.get('classifier'), child)
        producer = WarningProducer()
        Runner(self.store, Mock(), producer, 'recovery.action').deliver(child, 100)
        self.assertEqual(producer.payload['type'], 'recovery.decided')
        self.assertEqual(producer.payload['payload']['related_event_id'], 'init')
        self.assertEqual(producer.payload['payload']['related_hold_reason'], 'HOLD')
        self.assertEqual(self.metrics.record_hold.call_count, 1)

    def test_new_generation_or_conflicting_identity_is_not_merged(self):
        for key, value in [('generation', 2), ('cluster', 'eks-a'), ('job_id', 'other'),
                           ('node', 'other'), ('pod_uid', 'other'), ('jobset_uid', 'other')]:
            with self.subTest(key=key):
                self.setUp()
                self.hold('init')
                self.table.items['event#classifier']['event'][key] = value
                self.assertEqual(self.hold('classifier')['state'], 'HOLD')
                self.assertEqual(self.metrics.record_hold.call_count, 2)

    def test_unrelated_hold_types_are_not_merged(self):
        for key, value in [('category', 'network'), ('source', 'node'), ('suggested_action', 'restart_in_place')]:
            with self.subTest(key=key):
                self.setUp()
                self.hold('init')
                self.table.items['event#classifier']['event'][key] = value
                self.assertEqual(self.hold('classifier')['state'], 'HOLD')

    def test_closed_or_explicitly_resuming_hold_starts_new_incident(self):
        for changes in ({'state': 'RECOVERED'}, {'state': 'RECEIVED', 'hold_configuration_retry': True},
                        {'hold_configuration_retry': True}, {'relocation_request': 'rr'},
                        {'hold_recheck_retired': True}):
            with self.subTest(changes=changes):
                self.setUp()
                self.hold('init')
                self.table.items['event#init'].update(changes)
                self.assertEqual(self.hold('classifier')['state'], 'HOLD')
                self.assertEqual(self.metrics.record_hold.call_count, 2)

    def test_old_unresolved_hold_is_adopted_once_without_scan_on_later_poll(self):
        self.hold('init')
        self.table.items = {k: v for k, v in self.table.items.items() if not k.startswith('hold-group#')}
        child = self.hold('classifier')
        self.assertEqual(child['related_event_id'], 'init')
        scans = self.table.scans
        self.hold('init')
        self.assertEqual(self.table.scans, scans)

    def test_concurrent_second_arrival_waits_for_first_transition(self):
        followers = []
        self.table.after_anchor = lambda: followers.append(self.hold('classifier'))
        self.hold('init')
        self.assertEqual(followers[0]['state'], 'RECEIVED')
        self.assertEqual(self.hold('classifier')['state'], 'IGNORED')
        self.assertEqual(self.metrics.record_hold.call_count, 1)

    def test_classifier_first_retains_explicit_repair_action_without_automatic_retry(self):
        from integrations.hold_control import snapshot
        from recovery.straggler_recheck import effective_event
        self.hold('classifier')
        self.hold('init')
        root = self.store.get('classifier')
        self.assertEqual(root['hold_reason_code'], 'init_non_transient_failure')
        self.assertEqual(snapshot(root)['availableActions'], ['recheck_after_repair'])
        self.assertNotEqual(effective_event(root).get('component'), 'ckpt-init')
        root['hold_configuration_retry'] = True
        derived = effective_event(root)
        self.assertEqual((derived['event_id'], derived['component'], derived['pod_uid']),
                         ('classifier', 'ckpt-init', 'pod'))
        self.assertEqual(root['event'], classifier())

    def test_classifier_first_operator_recheck_preserves_identity_and_bounded_retry(self):
        from recovery.workflow import Workflow
        from recovery.hold_recheck import inspect
        from test_init_failure import ConnectedStore, Requests, event
        store, executor = ConnectedStore(), Requests()
        flow = Workflow(store, executor, execute=True)
        signal = dict(classifier(), event_id='root', job_id='j1', cluster='eks-a')
        flow.accept(signal)
        source = event(4, detail={'transient': False})
        record = store.save('root', state='HOLD', action='HOLD', reason='HOLD', related_init_failure=source,
            hold_recheck_request=dict(id='approval', reason='HOLD', generation=1, actor='operator',
                                     note='verified S3 access restored', expires_at=200))
        store.context = Mock(return_value=store.job)
        result = inspect(flow, record, 100)
        self.assertTrue(result['configuration_retry'])
        store.save('root', state='RECEIVED', hold_configuration_retry=True)
        self.assertEqual(flow.tick(store.get('root'))['state'], 'CLAIMED')
        self.assertEqual(flow.tick(store.get('root'))['state'], 'REQUESTED')
        self.assertEqual(len(executor.calls), 1)
        self.assertEqual(store.get('root')['event'], signal)

    def test_owner_changes_during_link_no_partial_write_or_false_suppression(self):
        self.hold('init')
        self.table.before_transaction = lambda: self.table.items['event#init'].update(state='RECOVERED')
        self.assertEqual(self.hold('classifier')['state'], 'RECEIVED')
        self.assertNotIn('related_hold_event_ids', self.store.get('init'))
        self.assertEqual(self.hold('classifier')['state'], 'HOLD')
        self.assertEqual(self.metrics.record_hold.call_count, 2)

    def test_scan_or_transaction_failure_does_not_fall_back_to_duplicate_hold(self):
        original = self.table.scan
        self.table.scan = Mock(side_effect=OSError('scan failed'))
        with self.assertRaises(OSError): self.hold('init')
        self.assertEqual(self.store.get('init')['state'], 'RECEIVED')
        self.table.scan = original
        self.hold('init')
        self.table.meta.client.transact_write_items = Mock(side_effect=OSError('unavailable'))
        with self.assertRaises(OSError): self.hold('classifier')
        self.assertEqual(self.store.get('classifier')['state'], 'RECEIVED')
        self.assertEqual(self.metrics.record_hold.call_count, 1)

    def test_missing_init_identity_is_not_silently_linked(self):
        self.hold('classifier')
        self.table.items['event#init']['event']['pod_uid'] = None
        result = self.store.save('init', state='HOLD', action='HOLD',
                                 failure_class='INIT_IDENTITY_MISSING', reason='identity missing')
        self.assertEqual(result['state'], 'HOLD')
        self.assertNotIn('related_event_id', result)

    def test_ambiguous_legacy_holds_are_not_merged(self):
        self.hold('init')
        old = copy.deepcopy(self.table.items['event#init'])
        old['pk'] = 'event#other-init'
        old['event']['event_id'] = 'other-init'
        self.table.items[old['pk']] = old
        self.table.items = {k: v for k, v in self.table.items.items() if not k.startswith('hold-group#')}
        self.assertEqual(self.hold('classifier')['state'], 'HOLD')


if __name__ == '__main__': unittest.main()
