"""Check token renewal and expiry without waiting for Keycloak tokens to expire."""

import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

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
        self.assertEqual((self.tokens / "102").read_text(), "renewed")
        self.assertTrue(identities.ready())

        clock.time.return_value = 160
        self.assertFalse(identities.ready())
        identities.publish("peter")
        self.assertTrue(identities.ready())
        (self.tokens / "102").unlink()
        self.assertFalse(identities.ready())
