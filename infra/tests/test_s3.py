import datetime as dt
import hashlib
import io
import unittest

from infra import s3 as m


class SigningTests(unittest.TestCase):
    def test_key_escaping_preserves_path_and_encodes_utf8(self):
        self.assertEqual(
            m.canonical_uri("bucket", "/a b/док+ер%.json"),
            "/bucket//a%20b/%D0%B4%D0%BE%D0%BA%2B%D0%B5%D1%80%25.json",
        )

    def test_query_is_sorted_after_encoding_and_token_plus_is_not_space(self):
        self.assertEqual(
            m.canonical_query({"z": "+/=", "A": " ", "versioning": ""}),
            "A=%20&versioning=&z=%2B%2F%3D",
        )

    def test_range_and_metadata_are_signed(self):
        s3 = m.S3("http://127.0.0.1:9000", "example", "example-secret")
        request = s3.signed_request(
            "GET",
            "bucket",
            "a b",
            headers={"Range": "bytes=0-63"},
            now=dt.datetime(2026, 12, 8, tzinfo=dt.UTC),
        )
        headers = {key.lower(): value for key, value in request.header_items()}
        self.assertIn("host;range;x-amz-content-sha256;x-amz-date", headers["authorization"])
        self.assertEqual(headers["range"], "bytes=0-63")
        self.assertEqual(headers["host"], "127.0.0.1:9000")
        self.assertIn("/20261208/us-east-1/s3/aws4_request", headers["authorization"])
        self.assertNotIn("example-secret", headers["authorization"])

    def test_stream_upload_hash_length_and_optional_session_token(self):
        data = b"contents"
        stream = io.BytesIO(data)
        s3 = m.S3("https://s3.example.test", "access", "secret", token="temporary")
        request = s3.signed_request(
            "PUT",
            "bucket",
            "key",
            body=stream,
            payload_hash=hashlib.sha256(data).hexdigest(),
            length=len(data),
        )
        headers = {key.lower(): value for key, value in request.header_items()}
        self.assertIs(request.data, stream)
        self.assertEqual(headers["content-length"], "8")
        self.assertEqual(headers["x-amz-security-token"], "temporary")

    def test_endpoints_do_not_accept_paths_or_embedded_secrets(self):
        for endpoint in [
            "ftp://example.com",
            "https://user:pass@example.com",
            "http://example.com/prefix",
            "http://example.com?token=x",
        ]:
            with self.assertRaises(ValueError):
                m.S3(endpoint, "key", "secret")
