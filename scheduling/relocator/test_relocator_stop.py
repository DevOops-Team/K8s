"""relocator는 워커 API로 옛 실행 종료를 확인하지 않는다 (GPU-303). 근거는 복구 컨트롤러가 준다."""
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import relocator


class StopEvidenceTests(unittest.TestCase):
    def check(self, st):
        workers = Mock()
        ctx = SimpleNamespace(st=st, workers=workers, ann=lambda key: None)   # 컨트롤러 주석 없음
        with patch.object(relocator.kube, "kueue") as kueue, patch.object(relocator.client, "CoreV1Api") as core:
            out = relocator.old_gone_on_worker(ctx, "training", "job-j1-g0001")
        workers.get.assert_not_called()
        kueue.assert_not_called()
        core.assert_not_called()
        return out

    def test_worker_copy_without_controller_evidence_waits(self):
        ok, why = self.check({"sourceCluster": "eks-a"})
        self.assertFalse(ok)
        self.assertIn("relocator는 워커를 조회하지 않음", why)

    def test_seen_clusters_without_controller_evidence_wait(self):
        self.assertFalse(self.check({"seenClusters": ["eks-a", "eks-b"]})[0])

    def test_never_sent_to_a_worker_is_stopped(self):
        self.assertEqual(self.check({}), (True, "워커에 보내지기 전이었음"))


if __name__ == "__main__":
    unittest.main()
