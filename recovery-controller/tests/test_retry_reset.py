import unittest
from decimal import Decimal
from unittest.mock import Mock

from integrations.dynamodb import Store


class RetryResetTests(unittest.TestCase):
    def test_only_current_generation_approval_at_one_interval_resets(self):
        fence = Mock()
        store = Store(Mock(), fence)
        current = dict(generation=Decimal('2'), recovery_phase='COMPLETED',
                       approved_gen=Decimal('2'), approved_step=Decimal('1100'),
                       recovery_resume_step=Decimal('1000'), retry_count=Decimal('3'))
        for changes, interval in (({}, None), ({'approved_step': 1099}, 100),
                                  ({'approved_gen': 1}, 100), ({'retry_reset_generation': 2}, 100),
                                  ({'recovery_id': 'other'}, 100)):
            row = {**current, **changes}
            self.assertIs(store.reset_retry_budget('job', row, interval), row)
        fence.update_item.assert_not_called()
        fence.update_item.return_value = {'Attributes': {**current, 'retry_count': 0}}
        self.assertEqual(store.reset_retry_budget('job', current, 100)['retry_count'], 0)
        request = fence.update_item.call_args.kwargs
        self.assertEqual(request['ExpressionAttributeValues'][':threshold'], 1100)
        self.assertIn('if_not_exists(recovery_attempts_total, :count)', request['UpdateExpression'])
