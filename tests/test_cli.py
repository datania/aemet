import io
import os
import unittest
from contextlib import redirect_stderr
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx

from aemet.cli import BASE_URL, fetch_climate_data, fetch_data, get_client

INVENTORY = f"{BASE_URL}/valores/climatologicos/inventarioestaciones/todasestaciones"
SIGNED_URL = (
    "https://opendata.aemet.es/opendata/sh/valore/cli/invent/example"
    "?Expires=1800000000&Signature=a~b%2Bc%3D&Key-Pair-Id=example"
)


@patch.dict(os.environ, AEMET_API_TOKEN="test-token")
@patch.object(httpx.HTTPTransport, "handle_request")
class FetchDataTests(unittest.TestCase):
    def test_only_the_api_request_gets_the_key(self, send):
        stations = [{"indicativo": "1234", "nombre": "Málaga"}]
        send.side_effect = [
            httpx.Response(200, json={"datos": SIGNED_URL}),
            httpx.Response(200, json=stations),
        ]

        with get_client() as client:
            self.assertEqual(fetch_data(client, INVENTORY), stations)

        api, download = [call.args[0] for call in send.call_args_list]
        self.assertEqual(api.url.params["api_key"], "test-token")
        self.assertEqual(str(download.url), SIGNED_URL)
        self.assertNotIn("api_key", download.headers)

    @patch("time.sleep")
    def test_persistent_api_401_fails_the_climate_export(self, sleep, send):
        day = datetime(2026, 12, 5)
        send.side_effect = [httpx.Response(401) for _ in range(5)]
        with (
            TemporaryDirectory() as output,
            get_client() as client,
            redirect_stderr(io.StringIO()),
            self.assertRaisesRegex(httpx.HTTPStatusError, "AEMET_API_TOKEN") as error,
        ):
            fetch_climate_data(client, Path(output), day, day)
        self.assertEqual(send.call_count, 5)
        self.assertEqual(sleep.call_count, 4)
        self.assertNotIn("test-token", str(error.exception))

    @patch("time.sleep")
    def test_errors_do_not_log_the_key_or_signature(self, sleep, send):
        send.side_effect = [
            httpx.Response(401),
            httpx.Response(200, json={"datos": SIGNED_URL}),
            *(httpx.Response(403) for _ in range(5)),
        ]
        log = io.StringIO()
        with (
            get_client() as client,
            redirect_stderr(log),
            self.assertRaises(RuntimeError) as error,
        ):
            fetch_data(client, INVENTORY)

        messages = log.getvalue() + str(error.exception)
        self.assertEqual(sleep.call_count, 5)
        for call in send.call_args_list[2:]:
            self.assertEqual(str(call.args[0].url), SIGNED_URL)
        self.assertIn("HTTP 403", messages)
        self.assertNotIn("test-token", messages)
        self.assertNotIn("Signature", messages)
