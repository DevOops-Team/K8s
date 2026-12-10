"""Signed VPN requests are read-only; normalization remains the recovery gate."""
import copy
import hashlib
import hmac
import json
import re
import unittest
from unittest.mock import Mock
from botocore.exceptions import ClientError
from integrations.dynamodb import Store
from integrations.hold_control import HoldControl, snapshot
from integrations import vpn_recheck as vpn
from runtime.worker import accept_hold_message
from test_vpn_hold import NOW, outage, normalization

RID = '12345678-1234-1234-1234-123456789abc'
KEY = 'test-signing-key-that-is-at-least-32-bytes'


class Table:
    """Small conditional map for the single-item CAS used by HOLD commands."""
    def __init__(self):
        self.items = {}

    def get_item(self, Key, **_):
        item = self.items.get(Key['pk'])
        return {'Item': copy.deepcopy(item)} if item else {}

    def check(self, item, expression, names, values):
        for clause in expression.split(' AND '):
            clause = clause.strip()
            exists = re.fullmatch(r'attribute_(not_exists|exists)\(([^)]+)\)', clause)
            if exists:
                present = names.get(exists[2], exists[2]) in item
                good = not present if exists[1] == 'not_exists' else present
            else:
                field, value = clause.split('=')
                good = item.get(names.get(field.strip(), field.strip())) == values[value.strip()]
            if not good:
                raise ClientError({'Error': {'Code': 'ConditionalCheckFailedException'}}, 'UpdateItem')

    def put_item(self, Item, ConditionExpression, **_):
        self.check(self.items.get(Item['pk'], {}), ConditionExpression, {}, {})
        self.items[Item['pk']] = copy.deepcopy(Item)

    def update_item(self, Key, UpdateExpression, ConditionExpression,
                    ExpressionAttributeValues, ExpressionAttributeNames=None):
        names = ExpressionAttributeNames or {}
        item = self.items[Key['pk']]
        self.check(item, ConditionExpression, names, ExpressionAttributeValues)
        for assignment in UpdateExpression.removeprefix('SET ').split(','):
            field, value = assignment.strip().split('=')
            item[names.get(field, field)] = copy.deepcopy(ExpressionAttributeValues[value])


class VPNRecheckTests(unittest.TestCase):
    def setUp(self):
        self.table = Table()
        self.store = Mock()
        self.store.table = self.table
        self.store._conditional_failed = Store._conditional_failed
        self.store.placement.return_value = {}
        self.store.fencing_record.return_value = {'generation': 1, 'owner': 'eks-a'}
        self.store.get.side_effect = lambda rid: self.table.get_item(Key={'pk': 'event#'+rid}).get('Item')
        self.producer = Mock()
        self.messages = []
        def emit(topic, key, value, on_delivery):
            self.messages.append((topic, key, json.loads(value)))
            on_delivery(None, None)
        self.producer.produce.side_effect = emit
        self.producer.flush.return_value = 0
        self.control = HoldControl(self.store, self.producer, 'recovery.action', {}, signing_key=KEY)
        self.table.items['event#vpn-down'] = dict(pk='event#vpn-down', kind='event', event=outage(at=NOW-7200),
            state='HOLD', reason='collector_unhealthy', hold_diagnostic={'recorded_at': NOW-7200})
        self.control.publish_snapshot(self.current(), NOW)

    def current(self):
        return self.store.get('vpn-down')

    def item(self):
        return self.table.get_item(Key={'pk': 'hold-command#'+RID})['Item']

    def command(self):
        e = dict(event_id='hold-recheck-vpn-down-'+RID, schema_version=1,
            type='recovery.evidence_recheck_requested', source='backend', occurred_at='request-time',
            job_id='j1', generation=1, cluster='eks-a', payload=dict(request_id=RID,
            source_event_id='vpn-down', action=vpn.ACTION, state_version=1,
            hold_recorded_at=NOW-7200, reason_code='collector_unhealthy', actor='operator',
            note='VPN 복구 후 실제 상태 확인', requested_at=NOW, expires_at=NOW+900))
        return self.sign(e)

    def sign(self, e):
        p = e['payload']
        fields = [e['event_id'], e['occurred_at'], p['source_event_id'], p['request_id'], p['action'],
            e['job_id'], str(e['generation']), e['cluster'], str(p['state_version']),
            str(p['hold_recorded_at']), p['reason_code'], p['actor'], p['note'],
            str(p['requested_at']), str(p['expires_at'])]
        canonical = json.dumps(fields, ensure_ascii=False, separators=(',', ':')).encode()
        p['signature'] = hmac.new(KEY.encode(), canonical, hashlib.sha256).hexdigest()
        return e

    def accept(self):
        self.control.receive(self.command(), 'j1')
        return self.control.process(self.item(), NOW)

    def result(self, code='published'):
        p = dict(request_id=RID, source_event_id='vpn-down', action=vpn.ACTION, result_code=code)
        if code == 'published':
            p['new_event_id'] = 'vpn-up'
        return dict(event_id='hold-recheck-result/vpn-down/'+RID, schema_version=1,
            type=vpn.RESULT_TYPE, source='classifier', job_id='j1', generation=1, cluster='eks-a', payload=p)

    def normal(self):
        return dict(normalization(at=NOW+60), recheck_request_id=RID, source_event_id='vpn-down')

    def test_snapshot_only_offers_vpn_action_for_identified_active_management_hold(self):
        self.assertEqual(snapshot(self.current())['availableActions'], [vpn.ACTION])
        for change in ({'state': 'IGNORED'}, {'hold_recheck_retired': True},
                       {'explicit_cancel_request': True}, {'relocation_request': 'rr'},
                       {'vpn_resume_approved': True}):
            record = dict(self.current(), **change)
            self.assertNotIn(vpn.ACTION, snapshot(record)['availableActions'])
        for change in ({'generation': None}, {'job_id': None}, {'category': 'infra'}):
            record = self.current()
            record['event'].update(change)
            self.assertNotIn(vpn.ACTION, snapshot(record)['availableActions'])

    def test_backend_request_is_verified_without_classifier_republication(self):
        item = self.accept()
        self.assertEqual(item['state'], 'accepted')
        self.assertEqual(item['command']['type'], vpn.REQUEST_TYPE)
        self.assertEqual(item['command']['payload']['action'], 'recheck_vpn')
        self.assertNotIn('vpn_dispatch', item)
        self.assertFalse(any(topic == 'recovery.evidence.request' for topic, _, _ in self.messages))
        self.assertTrue(self.current()['vpn_recheck_request']['pending'])
        self.assertEqual(self.current()['state'], 'HOLD')
        self.store.claim.assert_not_called()
        self.control.publish_snapshot(self.current(), NOW+1)
        self.assertEqual(self.current()['hold_control_version'], 2)
        self.assertEqual(snapshot(self.current())['availableActions'], [])

    def test_signature_scope_and_snapshot_changes_prevent_dispatch(self):
        invalid = self.command()
        invalid['payload']['note'] += 'tampered'
        with self.assertRaisesRegex(ValueError, 'signature'):
            self.control.receive(invalid, 'j1')
        for field, value in [('state_version', 2), ('reason_code', 'other'), ('hold_recorded_at', NOW)]:
            self.setUp()
            command = self.command()
            command['payload'][field] = value
            self.control.receive(self.sign(command), 'j1')
            item = self.control.process(self.item(), NOW)
            self.assertEqual(item['state'], 'rejected')
            self.assertNotIn('vpn_dispatch', item)
            feedback = snapshot(self.current())['vpnRecheck']
            self.assertEqual(feedback['resultCode'], 'hold_changed')
            self.assertFalse(feedback['pending'])

    def test_duplicate_request_never_republishes_and_conflicting_uuid_is_rejected(self):
        first = self.accept()
        self.control.receive(self.command(), 'j1')
        self.control.process(self.item(), NOW+1)
        self.assertEqual(self.item()['command'], first['command'])
        self.assertFalse(any(topic == 'recovery.evidence.request' for topic, _, _ in self.messages))
        command = self.command()
        command['cluster'] = 'eks-b'
        with self.assertRaisesRegex(ValueError, 'different scope'):
            self.control.receive(self.sign(command), 'j1')

    def test_kafka_feedback_failure_retries_same_receipt_without_duplicate_query(self):
        item = self.accept()
        self.producer.flush.return_value = 1
        with self.assertRaises(RuntimeError):
            self.control.deliver(item)
        self.assertFalse(self.item()['published'])
        self.producer.flush.return_value = 0
        self.control.deliver(self.control.process(self.item(), NOW+1))
        self.assertTrue(self.item()['published'])
        self.assertFalse(any(topic == 'recovery.evidence.request' for topic, _, _ in self.messages))
        self.assertEqual(self.current()['state'], 'HOLD')

    def test_terminal_or_changed_execution_cannot_forward(self):
        for placement, fence in [({'user_stop_generation': 1}, {'generation': 1}),
                ({'terminal_execution': {'generation': 1, 'type': 'job.completed'}}, {'generation': 1}),
                ({}, {'generation': 2, 'recovery_id': 'another'}),
                ({}, {'generation': 1, 'rejected_generation': 1}), ({}, {})]:
            self.setUp()
            self.store.placement.return_value = placement
            self.store.fencing_record.return_value = fence
            item = self.accept()
            self.assertEqual(item['state'], 'rejected')
            self.assertNotIn('vpn_dispatch', item)

    def test_stopped_vpn_uses_old_identity_and_existing_fenced_generation(self):
        self.table.items['event#vpn-down']['vpn_stop_requested'] = True
        self.store.fencing_record.return_value = dict(generation=2, recovery_id='vpn-down',
            recovery_from_gen=1, recovery_to_gen=2, recovery_phase='GENERATION_ADVANCED',
            vpn_failure_stop=dict(event_id='vpn-down', from_generation=1, cluster='eks-a'))
        self.control.publish_snapshot(self.current(), NOW)
        command = self.command()
        command['payload']['state_version'] = self.current()['hold_control_version']
        self.control.receive(self.sign(command), 'j1')
        item = self.control.process(self.item(), NOW)
        self.assertEqual(item['state'], 'accepted')
        self.assertEqual(item['command']['generation'], 1)
        self.assertEqual(self.store.fencing_record('j1')['generation'], 2)
        self.store.claim.assert_not_called()

    def test_result_clears_pending_latch_but_never_closes_hold(self):
        for code in vpn.CODES:
            self.setUp()
            self.accept()
            self.control.publish_snapshot(self.current(), NOW+1)
            vpn.receive_result(self.control, self.result(code), 'j1', NOW+2)
            self.assertEqual(self.item()['state'], 'consumed')
            self.assertFalse(self.current()['vpn_recheck_request']['pending'])
            self.assertEqual(self.current()['state'], 'HOLD')
            self.control.publish_snapshot(self.current(), NOW+3)
            self.assertEqual(self.current()['hold_control_version'], 3)
            self.assertEqual(snapshot(self.current())['availableActions'], [vpn.ACTION])
            self.control.deliver(self.item())
            self.assertEqual(self.messages[-1][2]['payload']['action'], vpn.ACTION)

    def test_expiration_and_observe_never_forward_or_authorize(self):
        self.control.receive(self.command(), 'j1')
        self.assertEqual(self.control.process(self.item(), NOW+900)['state'], 'expired')
        self.setUp()
        self.control.execute = False
        self.assertEqual(self.accept()['result_code'], 'execute_mode_required')
        self.assertEqual(self.current()['vpn_recheck_request']['result_code'], 'execute_mode_required')

    def test_expired_accepted_request_releases_latch_without_releasing_hold(self):
        self.accept()
        item = self.control.process(self.item(), NOW+900)
        self.assertEqual(item['state'], 'expired')
        self.assertFalse(self.current()['vpn_recheck_request']['pending'])
        self.assertEqual(self.current()['state'], 'HOLD')
        self.assertEqual(vpn.event_problem(self.store, self.normal(), NOW+901), 'vpn_recheck_request_missing')

    def test_fault_and_result_can_arrive_in_either_order(self):
        for result_first in (True, False):
            self.setUp()
            self.accept()
            if result_first:
                vpn.receive_result(self.control, self.result(), 'j1', NOW+60)
            self.assertIsNone(vpn.event_problem(self.store, self.normal(), NOW+60))
            if not result_first:
                vpn.receive_result(self.control, self.result(), 'j1', NOW+60)
            vpn.receive_result(self.control, self.result(), 'j1', NOW+61)
            self.assertEqual(self.current()['state'], 'HOLD')

    def test_untrusted_mismatched_old_or_contradicting_results_are_rejected(self):
        self.assertIsNone(vpn.event_problem(self.store, normalization(), NOW+60))
        self.assertEqual(vpn.event_problem(self.store, self.normal(), NOW+60), 'vpn_recheck_request_missing')
        self.accept()
        event = self.normal()
        event['cluster'] = 'eks-b'
        self.assertEqual(vpn.event_problem(self.store, event, NOW+60), 'vpn_recheck_scope_mismatch')
        event = self.normal()
        event['site_evidence']['observed_at'] = normalization(at=NOW-100)['site_evidence']['observed_at']
        self.assertEqual(vpn.event_problem(self.store, event, NOW+60), 'vpn_recheck_evidence_predates_request')
        bad = self.result()
        bad['source'] = 'backend'
        with self.assertRaises(ValueError):
            vpn.receive_result(self.control, bad, 'j1', NOW+60)
        vpn.receive_result(self.control, self.result('still_down'), 'j1', NOW+60)
        self.assertEqual(vpn.event_problem(self.store, self.normal(), NOW+60), 'vpn_recheck_result_mismatch')
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            vpn.receive_result(self.control, self.result(), 'j1', NOW+61)

    def test_result_consumer_commits_only_after_durable_processing(self):
        consumer, control, msg = Mock(), Mock(), Mock()
        msg.value.return_value = json.dumps(self.result()).encode()
        msg.key.return_value = b'j1'
        accept_hold_message(consumer, control, msg, result=True)
        control.receive_result.assert_called_once()
        consumer.commit.assert_called_once()
        consumer.reset_mock()
        control.receive_result.side_effect = TimeoutError('DynamoDB unavailable')
        with self.assertRaises(TimeoutError):
            accept_hold_message(consumer, control, msg, result=True)
        consumer.commit.assert_not_called()
    def test_early_rejection_cannot_overwrite_another_pending_request(self):
        first = self.accept()
        wrong = copy.deepcopy(first)
        wrong['command']['payload']['request_id'] = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
        wrong['state'] = 'rejected'
        vpn.release_latch(self.control, wrong, 'hold_changed', NOW+1)
        self.assertEqual(self.current()['vpn_recheck_request']['id'], RID)
        self.assertTrue(self.current()['vpn_recheck_request']['pending'])

    def test_result_before_request_is_durable_and_consumed_after_authentication(self):
        vpn.receive_result(self.control, self.result('still_down'), 'j1', NOW)
        self.assertNotIn('hold-command#'+RID, self.table.items)
        self.assertIn('vpn-result#'+RID, self.table.items)
        self.assertNotIn('vpn_recheck_request', self.current())
        item = self.accept()
        self.assertEqual(item['state'], 'consumed')
        self.assertEqual(item['result_code'], 'still_down')
        self.assertFalse(self.current()['vpn_recheck_request']['pending'])
        self.assertEqual(self.current()['state'], 'HOLD')

    def test_result_before_request_processing_survives_consumer_restart(self):
        self.control.receive(self.command(), 'j1')
        vpn.receive_result(self.control, self.result(), 'j1', NOW+1)
        self.assertEqual(self.item()['state'], 'pending')
        restarted = HoldControl(self.store, self.producer, 'recovery.action', {}, signing_key=KEY)
        self.assertEqual(restarted.process(self.item(), NOW+2)['state'], 'consumed')
        self.assertEqual(self.item()['vpn_result']['new_event_id'], 'vpn-up')

    def test_published_result_completes_query_after_normalization_closed_history(self):
        self.accept()
        self.table.items['event#vpn-down']['state'] = 'IGNORED'
        vpn.receive_result(self.control, self.result(), 'j1', NOW+60)
        self.assertEqual(self.item()['state'], 'consumed')
        self.assertEqual(self.current()['state'], 'IGNORED')

    def test_no_result_after_expiry_releases_query_without_changing_hold(self):
        self.accept()
        self.assertEqual(self.control.process(self.item(), NOW+900)['state'], 'expired')
        self.assertFalse(self.current()['vpn_recheck_request']['pending'])
        self.assertEqual(self.current()['state'], 'HOLD')

    def test_concurrent_snapshot_and_result_intake_are_idempotent(self):
        self.accept()
        original = self.table.update_item
        raced = False
        def update(**kwargs):
            nonlocal raced
            if kwargs['UpdateExpression'].startswith('SET vpn_result=') and not raced:
                raced = True
                original(**kwargs)
                raise ClientError({'Error': {'Code': 'ConditionalCheckFailedException'}}, 'UpdateItem')
            return original(**kwargs)
        self.table.update_item = update
        vpn.receive_result(self.control, self.result(), 'j1', NOW+1)
        self.assertEqual(self.item()['state'], 'consumed')
        self.assertFalse(self.current()['vpn_recheck_request']['pending'])


class VPNNormalizationIntegrationTests(unittest.TestCase):
    def flow(self, stopped=False):
        from test_vpn_hold import VPNTests
        from recovery.vpn_hold import config
        case = VPNTests()
        case.setUp()
        if not stopped:
            case.flow.vpn_policy = config()
        case.receive(outage())
        command = dict(job_id='j1', generation=1, cluster='eks-a', payload=dict(
            action=vpn.ACTION, source_event_id='vpn-down', request_id=RID,
            requested_at=NOW, expires_at=NOW+900))
        receipt = dict(state='accepted', command=command)
        case.store.table = Mock()
        case.store.table.get_item.return_value = {'Item': receipt}
        return case, receipt

    def test_authenticated_normalization_closes_legacy_hold_only_after_real_evidence(self):
        case, _ = self.flow()
        case.now = NOW+60
        event = dict(normalization(), recheck_request_id=RID, source_event_id='vpn-down')
        result = case.receive(event)
        self.assertEqual(result['reason'], 'vpn_recovery_linked')
        self.assertTrue(result['vpn_recheck_validated'])
        self.assertEqual(case.store.get('vpn-down')['state'], 'IGNORED')
        self.assertEqual(case.requests.calls, [])

    def test_expired_result_cannot_close_hold_through_historical_scan(self):
        case, receipt = self.flow()
        receipt['command']['payload']['expires_at'] = NOW+30
        case.now = NOW+60
        event = dict(normalization(), recheck_request_id=RID, source_event_id='vpn-down')
        self.assertEqual(case.receive(event)['reason'], 'vpn_recheck_request_expired')
        self.assertEqual(case.step(now=NOW+10000)['state'], 'HOLD')
        self.assertNotIn('vpn_recheck_validated', case.store.get('vpn-up'))
        self.assertEqual(case.requests.calls, [])

    def test_stopped_execution_rechecks_old_generation_then_resumes_same_recovery(self):
        case, _ = self.flow(stopped=True)
        case.now = NOW+60
        event = dict(normalization(), recheck_request_id=RID, source_event_id='vpn-down')
        self.assertEqual(case.receive(event)['reason'], 'vpn_recovery_linked')
        case.step()
        self.assertEqual(case.step(now=NOW+90)['state'], 'REQUESTED')
        self.assertEqual(case.store.fencing.item['generation'], 2)
        self.assertEqual(case.requests.calls[0][1], 'restartInPlace')
        self.assertEqual(case.store.fencing.item['retry_count'], 1)

    def test_contract_normalization_needs_no_additional_request_tags(self):
        case, _ = self.flow(stopped=True)
        case.now = NOW+60
        event = normalization()
        self.assertNotIn('recheck_request_id', event)
        self.assertEqual(case.receive(event)['reason'], 'vpn_recovery_linked')
        case.step()
        self.assertEqual(case.step(now=NOW+90)['state'], 'REQUESTED')
        self.assertEqual(case.store.fencing.item['generation'], 2)

    def test_no_new_submission_while_vpn_has_no_normalization(self):
        case, _ = self.flow(stopped=True)
        for elapsed in (30, 300, 3600, 7200):
            self.assertEqual(case.step(now=NOW+elapsed)['state'], 'HOLD')
            self.assertEqual(case.requests.calls, [])
            self.assertEqual(case.store.fencing.item['generation'], 2)

    def test_cancel_of_fenced_generation_blocks_resume_even_if_normalization_arrives(self):
        for field in ('user_stop_generation', 'terminal_execution'):
            case, _ = self.flow(stopped=True)
            case.now = NOW+60
            case.receive(normalization())
            if field == 'user_stop_generation':
                case.store.nodes[field] = 2
            else:
                case.store.nodes[field] = dict(generation=2, type='job.cancelled')
            self.assertEqual(case.step(now=NOW+90)['state'], 'HOLD')
            self.assertEqual(case.requests.calls, [])

    def test_new_actual_placement_blocks_resume_without_relying_on_classifier_lifecycle(self):
        case, _ = self.flow(stopped=True)
        case.now = NOW+60
        case.receive(normalization())
        case.store.nodes.update(placement_generation=2, jobset_uid='another-new-run')
        self.assertEqual(case.step(now=NOW+90)['state'], 'HOLD')
        self.assertEqual(case.requests.calls, [])

    def test_original_must_be_an_actual_site_network_hold(self):
        from recovery.vpn_hold import recovered
        for changes in ({'source':'pod'}, {'category':'infra'}, {'suggested_action':'restart_in_place'}):
            original = dict(outage(), **changes)
            self.assertFalse(recovered(normalization(), original, NOW+60))
