"""Check token renewal and expiry without waiting for Keycloak tokens to expire."""

import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import Mock, call, patch

import identities


def fake_connect(login):
    oid = {"peter": 101, "anna": 102}[login]
    pg = Mock()
    pg.execute.return_value.fetchone.return_value = (oid,)
    return nullcontext(pg)


class TokenProviderTest(unittest.TestCase):
    def setUp(self):
        self.tokens = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(identities, "TOKENS", self.tokens))

    def test_renewal_continues_during_other_login_outage(self):
        class StopRenewal(BaseException):
            pass

        peter_retrying = Event()
        anna_renewed = Event()

        def publish(login):
            if login == "peter":
                raise OSError("sign-in failed")
            return 60

        def sleep(seconds):
            if seconds == 5:
                peter_retrying.set()
                self.assertTrue(anna_renewed.wait(timeout=5))
            else:
                self.assertEqual(seconds, 30)
                anna_renewed.set()
            raise StopRenewal

        with (
            patch("identities.publish", side_effect=publish) as publish_mock,
            patch("identities.time.sleep", side_effect=sleep) as sleep_mock,
            self.assertLogs(level="ERROR"),
            ThreadPoolExecutor(max_workers=2) as workers,
        ):
            peter = workers.submit(identities.renew, "peter")
            self.assertTrue(peter_retrying.wait(timeout=5))
            anna = workers.submit(identities.renew, "anna")
            with self.assertRaises(StopRenewal):
                anna.result(timeout=5)
            with self.assertRaises(StopRenewal):
                peter.result(timeout=5)

        self.assertEqual(publish_mock.call_args_list, [call("peter"), call("anna")])
        self.assertEqual(sleep_mock.call_args_list, [call(5), call(30)])

    @patch("identities.connect", fake_connect)
    @patch("identities.sign_in")
    @patch("identities.time")
    def test_failed_renewal_preserves_token_and_deadline(self, clock, sign_in):
        sign_in.return_value = {"access_token": "original", "expires_in": 60}
        clock.time.return_value = 100
        identities.publish("peter")
        self.assertFalse(identities.ready())
        identities.publish("anna")
        self.assertTrue(identities.ready())

        clock.time.return_value = 130
        sign_in.return_value = {"access_token": "renewed", "expires_in": 60}
        before = set(self.tokens.iterdir())
        with patch("os.replace", side_effect=OSError("rename failed")):
            with self.assertRaisesRegex(OSError, "rename failed"):
                identities.publish("peter")
        self.assertEqual(set(self.tokens.iterdir()), before)
        identities.publish("anna")
        self.assertEqual((self.tokens / "101").read_text(), "original")
        self.assertEqual((self.tokens / "peter.ready").read_text(), "101 160")
        self.assertEqual((self.tokens / "102").read_text(), "renewed")
        self.assertTrue(identities.ready())

        clock.time.return_value = 160
        self.assertFalse(identities.ready())
        identities.publish("peter")
        self.assertTrue(identities.ready())
        (self.tokens / "102").unlink()
        self.assertFalse(identities.ready())

    @patch("identities.connect", fake_connect)
    @patch("identities.sign_in")
    @patch("identities.time")
    def test_failed_metadata_publication_preserves_deadline(self, clock, sign_in):
        sign_in.return_value = {"access_token": "original", "expires_in": 60}
        clock.time.return_value = 100
        identities.publish("peter")
        identities.publish("anna")
        self.assertTrue(identities.ready())

        clock.time.return_value = 130
        sign_in.return_value = {"access_token": "renewed", "expires_in": 60}
        before = set(self.tokens.iterdir())
        replace = os.replace

        def replace_token_only(source, destination):
            if destination == self.tokens / "peter.ready":
                raise OSError("metadata rename failed")
            replace(source, destination)

        with patch("os.replace", side_effect=replace_token_only):
            with self.assertRaisesRegex(OSError, "metadata rename failed"):
                identities.publish("peter")

        self.assertEqual(set(self.tokens.iterdir()), before)
        self.assertEqual((self.tokens / "101").read_text(), "renewed")
        self.assertEqual((self.tokens / "peter.ready").read_text(), "101 160")
        identities.publish("anna")
        self.assertTrue(identities.ready())
        clock.time.return_value = 160
        self.assertFalse(identities.ready())
