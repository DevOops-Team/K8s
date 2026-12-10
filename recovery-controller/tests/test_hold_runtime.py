import unittest
from unittest.mock import Mock
from integrations.hold_control import config, HoldControl
from runtime.worker import accept_hold_message


class HoldRuntimeTests(unittest.TestCase):
    def test_legacy_false_cannot_disable_control(self):
        self.assertTrue(config()['enabled'])
        self.assertTrue(config({'enabled': False})['enabled'])

    def test_snapshot_runtime_does_not_require_command_secret(self):
        control = HoldControl(Mock(), Mock(), 'recovery.action', {}, signing_key='short')
        with self.assertRaisesRegex(ValueError, 'signing key'):
            control.receive({'type': 'recovery.evidence_recheck_requested',
                             'payload': {'action': 'recheck_after_repair'}}, 'job')

    def test_commit_only_after_durable_receive(self):
        consumer, control, msg = Mock(), Mock(), Mock()
        msg.value.return_value = b'{"type":"recovery.evidence_recheck_requested"}'
        msg.key.return_value = b'job'
        accept_hold_message(consumer, control, msg)
        control.receive.assert_called_once_with(
            {'type': 'recovery.evidence_recheck_requested'}, 'job')
        consumer.commit.assert_called_once_with(message=msg, asynchronous=False)
        consumer.reset_mock()
        control.receive.side_effect = RuntimeError('DynamoDB unavailable')
        with self.assertRaises(RuntimeError):
            accept_hold_message(consumer, control, msg)
        consumer.commit.assert_not_called()

    def test_invalid_input_is_committed(self):
        consumer, control, msg = Mock(), Mock(), Mock()
        msg.value.return_value = b'[]'
        accept_hold_message(consumer, control, msg)
        control.receive.assert_not_called()
        consumer.commit.assert_called_once()
