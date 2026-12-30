"""Offline regression tests. Run with python -m unittest discover -s tests."""
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
with patch.dict(os.environ, NEO4J_URI="bolt://localhost:7687",
                NEO4J_USERNAME="test", NEO4J_PASSWORD="test",
                PYTHON_DOTENV_DISABLED="1"):
    import callbacks
    from app import create_app
    import neo4j_utils


def tearDownModule():
    neo4j_utils.driver.close()


class DashboardTests(unittest.TestCase):
    def test_small_layout_without_database_reads(self):
        with patch("mysql_utils.get_db_connection") as mysql, \
             patch("neo4j_utils.get_neo4j_connection") as neo, \
             patch("mongodb_utils.get_mongo_connection") as mongo:
            response = create_app().server.test_client().get("/_dash-layout")
            self.assertEqual(response.status_code, 200)
            self.assertLess(len(response.data), 100_000)
            for connect in (mysql, neo, mongo):
                connect.assert_not_called()

    @patch("callbacks.keyword_names")
    def test_dynamic_search(self, names):
        self.assertEqual(callbacks.search_keywords("  ", None), [])
        self.assertEqual(callbacks.search_keywords(None, "AI"), ["AI"])
        names.assert_not_called()
        names.return_value = ["applied AI", "AI", "AI systems", "ML"]
        self.assertEqual(callbacks.search_keywords(" ai ", None),
                         ["AI", "AI systems", "applied AI"])
        self.assertEqual(callbacks.search_keywords("missing", None), [])
        names.return_value = [f"topic {i}" for i in range(100)]
        result = callbacks.search_keywords("topic", "topic 90")
        self.assertEqual(len(result), 30)
        self.assertEqual(result.count("topic 90"), 1)

    @patch("callbacks.monotonic")
    def test_shared_options_and_cache_expiry(self, clock):
        clock.return_value = 0
        fetch = Mock(side_effect=[[], ["B", "A"], ["C"]])
        with patch("callbacks.institute_names", callbacks.cached_choices(fetch)):
            self.assertEqual(callbacks.load_university_choices(None), ((), ()))
            for _ in range(2):
                self.assertEqual(callbacks.load_university_choices(None), (("A", "B"), ("A", "B")))
            self.assertEqual(fetch.call_count, 2)
            clock.return_value = 301
            self.assertEqual(callbacks.load_university_choices(None), (("C",), ("C",)))
