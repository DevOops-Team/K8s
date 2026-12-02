"""python -m unittest -v test_fence.py"""
import unittest

import fence


class Fence(unittest.TestCase):
    def test_owners_round_trip(self):
        self.assertEqual(fence.owners(" relocator, eks-off ,"), {"relocator", "eks-off"})
        self.assertEqual(fence.owners(None), set())
        self.assertEqual(fence.owners_value({"relocator", "eks-off"}), "eks-off,relocator")
        self.assertIsNone(fence.owners_value(set()))

    def test_requests_round_trip(self):
        items = [("training", "rr-a", "u-1"), ("training", "rr-b", "u-2")]
        self.assertEqual(fence.parse_requests(fence.requests_value(items)), items)
        self.assertEqual(fence.parse_requests(""), [])
        self.assertEqual(fence.parse_requests(None), [])

    def test_malformed_requests(self):
        for bad in ("rr-a", "training/rr-a", "rr-a:u1", "/rr-a:u1", "training/:u1", "training/rr-a:",
                    "training/a/b:u1", "training/rr-a:u1,,"):
            with self.subTest(bad=bad):
                self.assertIsNone(fence.parse_requests(bad))


if __name__ == "__main__":
    unittest.main()
