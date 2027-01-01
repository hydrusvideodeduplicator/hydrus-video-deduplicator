from __future__ import annotations

import unittest

from hydrusvideodeduplicator.config import Config, InvalidEnvironmentVariable


class TestConfig(unittest.TestCase):
    def test_hvd_gui(self):
        self.assertIs(Config._load({}).hvd_gui, False)
        for value in ("1", "true", "True", "yes", "on"):
            self.assertIs(Config._load({"HVD_GUI": value}).hvd_gui, True, value)
        for value in ("", "0", "false", "False", "no", "off"):
            self.assertIs(Config._load({"HVD_GUI": value}).hvd_gui, False, value)
        with self.assertRaises(InvalidEnvironmentVariable):
            Config._load({"HVD_GUI": "maybe"})


if __name__ == "__main__":
    unittest.main(module="test_config")
