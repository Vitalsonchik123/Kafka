import unittest

from common import config
from logs.processor import route


class TestLogs(unittest.TestCase):
    def test_error_routed(self):
        self.assertEqual(route("ERROR"), config.ERROR_LOGS_TOPIC)

    def test_debug_routed(self):
        self.assertEqual(route("DEBUG"), config.DEBUG_LOGS_TOPIC)

    def test_info_warn_not_routed(self):
        self.assertIsNone(route("INFO"))
        self.assertIsNone(route("WARN"))


if __name__ == "__main__":
    unittest.main()
