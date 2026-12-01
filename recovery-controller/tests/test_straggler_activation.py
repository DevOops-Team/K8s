import unittest
from integrations.relocation import straggler_capacity, DEFAULT_CAPACITY_URL


class StragglerActivationTests(unittest.TestCase):
    def test_execute_ignores_legacy_false_and_uses_capacity_service(self):
        for config in ({}, {'straggler_auto_migration_enabled': False},
                       {'straggler_auto_migration_enabled': True}):
            with self.subTest(config=config):
                self.assertEqual(straggler_capacity(config, True).url, DEFAULT_CAPACITY_URL)

    def test_observe_never_constructs_execution_client(self):
        self.assertIsNone(straggler_capacity({'straggler_auto_migration_enabled': True}, False))

    def test_explicit_endpoint_is_preserved(self):
        url = 'http://custom:8081/v1/recovery-capacity'
        self.assertEqual(straggler_capacity({'dispatcher_capacity_url': url}, True).url, url)

    def test_invalid_endpoint_and_legacy_flag_fail_validation(self):
        for config in ({'dispatcher_capacity_url': ''},
                       {'straggler_auto_migration_enabled': 'false'}):
            with self.subTest(config=config), self.assertRaises(ValueError):
                straggler_capacity(config, True)
