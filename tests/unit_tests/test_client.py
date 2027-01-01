from __future__ import annotations

import json
import unittest
from unittest import mock

import requests

import hydrusvideodeduplicator.hydrus_api as hydrus_api
from hydrusvideodeduplicator.client import ClientAPIException, InvalidQuery, create_client

SERVICES = {
    "services": {
        "local": {"type": int(hydrus_api.ServiceType.FILE_DOMAIN)},
        "trash": {"type": int(hydrus_api.ServiceType.TRASH)},
    }
}


class TestClient(unittest.TestCase):
    def test_file_service_keys(self):
        with mock.patch.object(hydrus_api.Client, "get_services", return_value=SERVICES):
            client = create_client(["local"], "http://localhost:45869", "key", None)
            self.assertEqual(client.file_service_keys, ["local"])
            for key in ("missing", "trash"):
                with self.assertRaises(ClientAPIException) as context:
                    create_client([key], "http://localhost:45869", "key", None)
                # Both messages are shown to the user.
                self.assertIn("Invalid file service key", context.exception.pretty_msg)
                self.assertIn(key, str(context.exception))

    def test_missing_cert(self):
        cert = "this-cert-does-not-exist.pem"
        with mock.patch.object(hydrus_api.Client, "get_services", return_value=SERVICES):
            with self.assertRaises(ClientAPIException) as context:
                create_client(["local"], "https://localhost:45869", "key", cert)
            self.assertIn("TLS cert not found", context.exception.pretty_msg)
            self.assertIn(cert, str(context.exception))
            # The cert isn't used for http so it doesn't matter if it's missing.
            create_client(["local"], "http://localhost:45869", "key", cert)

    def test_invalid_query(self):
        error = 'Could not parse system predicate "system:nonsense"!'
        with mock.patch.object(hydrus_api.Client, "get_services", return_value=SERVICES):
            client = create_client(["local"], "http://localhost:45869", "key", None)
        for body, expected in ((json.dumps({"error": error, "status_code": 400}), error), ("not json", "not json")):
            response = requests.Response()
            response.status_code = 400
            response._content = body.encode()
            with mock.patch.object(client.client.session, "request", return_value=response):
                with self.assertRaises(InvalidQuery) as context:
                    client.get_video_hashes(["system:nonsense"])
            self.assertEqual(str(context.exception), expected)
            self.assertIn(expected, context.exception.pretty_msg)
            self.assertNotIn("status_code", context.exception.pretty_msg)


if __name__ == "__main__":
    unittest.main(module="test_client")
