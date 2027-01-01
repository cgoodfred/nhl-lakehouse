"""Offline tests for the boundary between generated SQL and a local data snapshot."""

import io
import sqlite3
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import ask_nhl


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:", cached_statements=0)
        self.addCleanup(self.db.close)
        table = {"id": 1, "timestamp_ms": 0, "fields": ["game_id", "season"]}
        data = {
            "silver.games": {**table, "rows": [[1, 20252026], [2, 20252026]]},
            "gold.player_shots": {**table, "rows": [[1, 20252026]] * 30},
        }
        with redirect_stdout(io.StringIO()):
            self.schema = ask_nhl.populate(self.db, data)

    def test_allow_bounded_reads(self):
        result = ask_nhl.query(self.db, "SELECT COUNT(*) FROM goals")
        self.assertEqual(result["rows"], [(30,)])
        result = ask_nhl.query(
            self.db,
            "SELECT games.game_id, COUNT(goals.game_id) FROM games "
            "LEFT JOIN goals USING (game_id) GROUP BY games.game_id ORDER BY games.game_id",
        )
        self.assertEqual(result["rows"], [(1, 30), (2, 0)])
        result = ask_nhl.query(self.db, "SELECT * FROM goals")
        self.assertEqual(len(result["rows"]), ask_nhl.MAX_ROWS)
        self.assertTrue(result["truncated"])

    def test_reject_unsafe_plans(self):
        for sql in [
            "DROP TABLE games",
            "ATTACH ':memory:' AS other",
            "PRAGMA query_only=OFF",
            "SELECT * FROM games; DELETE FROM games",
            "WITH a AS (SELECT * FROM games) DELETE FROM goals",
            "SELECT * FROM sqlite_master",
            "SELECT load_extension('unused') FROM goals",
            "SELECT randomblob(100) FROM games",
            "SELECT 99",
        ]:
            with self.subTest(sql=sql), self.assertRaises((ValueError, sqlite3.Error)):
                ask_nhl.query(self.db, sql)
        self.assertEqual(self.db.execute("PRAGMA query_only").fetchone(), (1,))
        self.assertEqual(ask_nhl.query(self.db, "SELECT COUNT(*) FROM games")["rows"], [(2,)])

    def test_decline_unsupported(self):
        with patch.object(ask_nhl, "chat", return_value='{"sql":""}') as chat:
            with redirect_stdout(io.StringIO()) as output:
                ask_nhl.ask(self.db, "local", self.schema, "What are the salaries?")
            self.assertIn("cannot answer", output.getvalue())
            chat.assert_called_once()

    def test_time_limit(self):
        with patch.object(ask_nhl.time, "monotonic", side_effect=[1, 6]):
            with self.assertRaisesRegex(sqlite3.OperationalError, "interrupted"):
                ask_nhl.query(self.db, "SELECT COUNT(*) FROM goals a, goals b, goals c")


if __name__ == "__main__":
    unittest.main()
