import json
import unittest

from check_v02_requirements import verify


class EvidenceTests(unittest.TestCase):
    def check(self, *events):
        verify(map(json.dumps, (dict(Package=p, Test=t, Action=a) for p, t, a in events)),
               {"M0.01": ("one", "TestVector")})

    def test_requires_both_named_test_and_package_success(self):
        test = ("one", "TestVector", "pass")
        package = ("one", None, "pass")
        self.check(test, package)
        for events in [(test,), (package,), (("two", "TestVector", "pass"), package),
                       (("one", "TestVector", "skip"), package), (test, ("one", None, "fail"))]:
            with self.assertRaises(ValueError):
                self.check(*events)
