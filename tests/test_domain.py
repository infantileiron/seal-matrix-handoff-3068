import unittest

from app.domain.contracts import DEMOS, POLICY, RECORDS
from app.domain.engine import evaluate
from app.domain.workflow import apply


class SealTests(unittest.TestCase):
    viewer = {"actor": "ac-1", "role": "viewer", "revision": 1}

    def search(self, query, records=RECORDS, context=viewer):
        return evaluate(query, records, POLICY, context)

    def test_alias_uses_fit_evidence(self):
        result = self.search(DEMOS[0][0])
        self.assertEqual((result["part"], result["items"][0]["edition"]), ("SEAL-S", 1))

    def test_two_model_mentions_require_clarification(self):
        self.assertEqual(self.search(DEMOS[3][0])["status"], "choose_model")

    def test_wash_joins_model_and_part_with_two_quotes(self):
        result = self.search(DEMOS[1][0])
        self.assertEqual([row["id"] for row in result["items"]], ["SE-C20", "SE-W-WASH"])
        self.assertIn(result["items"][1]["quote"], result["answer"])

    def test_station_only_instructions_fail_closed(self):
        self.assertEqual(self.search(DEMOS[2][0])["items"], [])
        self.assertEqual(len(self.search(DEMOS[2][0], context={**self.viewer, "role": "editor"})["items"]), 2)

    def test_dirty_mismatched_part_does_not_join(self):
        rows = [{**row, "part": "wrong"} if row["id"] == "SE-W-WASH" else row for row in RECORDS]
        self.assertEqual(self.search(DEMOS[1][0], rows)["status"], "insufficient_evidence")

    def test_follow_up_is_bound_to_actor_and_evidence(self):
        token = self.search({"text": "C20 装哪个密封圈"})["continue"]
        query = {"text": "如何交接", "continue": token}
        self.assertEqual(self.search(query)["status"], "supported")
        self.assertEqual(self.search(query, context={**self.viewer, "actor": "other"})["status"],
                         "restart_conversation")
        result = apply("replace-reference", {"id": "SE-W-WASH", "edition": 1, "text": "签收按主篮号登记。"},
                       RECORDS, POLICY, {})
        rows = [result["changes"][0] if row["id"] == "SE-W-WASH" else row for row in RECORDS]
        self.assertEqual(self.search(query, rows)["status"], "restart_conversation")

    def test_stale_reference_cannot_be_revoked(self):
        with self.assertRaises(ValueError):
            apply("revoke-reference", {"id": "SE-C12", "edition": 3}, RECORDS, POLICY, {})
