"""Streaming S3 requests shared by the batch runner and the local migration tool."""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import urllib.parse
import urllib.request
from pathlib import Path
from typing import BinaryIO

BLOCK = 64 * 1024
EMPTY_HASH = hashlib.sha256(b"").hexdigest()


def canonical_uri(bucket: str = "", key: str = "") -> str:
    path = "/" + bucket + ("/" + key if key else "")
    return urllib.parse.quote(path, safe="/-_.~")


def canonical_query(query: dict[str, str] | None = None) -> str:
    pairs = [
        (
            urllib.parse.quote(str(k), safe="-_.~"),
            urllib.parse.quote(str(v), safe="-_.~"),
        )
        for k, v in (query or {}).items()
    ]
    return "&".join(k + "=" + v for k, v in sorted(pairs))


def sha_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    count = 0
    with path.open("rb") as stream:
        while data := stream.read(BLOCK):
            digest.update(data)
            count += len(data)
    return digest.hexdigest(), count


class S3:
    def __init__(
        self,
        endpoint: str,
        access: str,
        secret: str,
        region: str = "us-east-1",
        token: str | None = None,
    ):
        endpoint = endpoint.rstrip("/")
        parsed = urllib.parse.urlsplit(endpoint)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.netloc
            or parsed.path
            or parsed.query
            or parsed.fragment
            or parsed.username
        ):
            raise ValueError("S3 endpoint must be an http(s) origin without path or credentials")
        self.endpoint, self.access, self.secret = endpoint, access, secret
        self.region, self.token = region, token

    def signed_request(
        self,
        method: str,
        bucket: str = "",
        key: str = "",
        *,
        query=None,
        headers=None,
        body: bytes | BinaryIO | None = None,
        payload_hash: str = EMPTY_HASH,
        length: int | None = None,
        now: dt.datetime | None = None,
    ):
        now = now or dt.datetime.now(dt.UTC)
        stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
        path, query_string = canonical_uri(bucket, key), canonical_query(query)
        hdr = {
            "host": urllib.parse.urlsplit(self.endpoint).netloc,
            "x-amz-date": stamp,
            "x-amz-content-sha256": payload_hash,
            **(headers or {}),
        }
        if self.token:
            hdr["x-amz-security-token"] = self.token
        if length is not None:
            hdr["content-length"] = str(length)
        hdr = {key.lower(): " ".join(str(value).split()) for key, value in hdr.items()}
        signed = ";".join(sorted(hdr))
        canonical_headers = "".join(f"{key}:{hdr[key]}\n" for key in sorted(hdr))
        canonical = f"{method}\n{path}\n{query_string}\n{canonical_headers}\n{signed}\n{payload_hash}"
        scope = f"{day}/{self.region}/s3/aws4_request"
        to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                stamp,
                scope,
                hashlib.sha256(canonical.encode()).hexdigest(),
            ]
        )
        signing_key = ("AWS4" + self.secret).encode()
        for item in [day, self.region, "s3", "aws4_request"]:
            signing_key = hmac.new(signing_key, item.encode(), hashlib.sha256).digest()
        signature = hmac.new(signing_key, to_sign.encode(), hashlib.sha256).hexdigest()
        hdr["Authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access}/{scope}, SignedHeaders={signed}, Signature={signature}"
        )
        target = self.endpoint + path + ("?" + query_string if query_string else "")
        return urllib.request.Request(target, data=body, headers=hdr, method=method)

    def request(self, *args, **kwargs):
        return urllib.request.urlopen(self.signed_request(*args, **kwargs), timeout=300)
