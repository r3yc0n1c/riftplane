from __future__ import annotations

import hashlib
from urllib.parse import urlparse

from minio import Minio
from minio.error import S3Error
from urllib3.exceptions import HTTPError

from errors import PoisonPillError, TransientError

MAX_UNCOMPRESSED_BYTES = 250 * 1024 * 1024  # 250 MiB


def parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    parsed = urlparse(s3_uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise PoisonPillError("INVALID_S3_URI", f"invalid s3_uri: {s3_uri}")
    return parsed.netloc, parsed.path.lstrip("/")


def fetch_and_verify(client: Minio, s3_uri: str, expected_sha256: str) -> bytes:
    """Fetch PDF bytes from MinIO and verify exact sha256 match."""
    bucket, key = parse_s3_uri(s3_uri)
    response = None
    try:
        response = client.get_object(bucket, key)
        data = response.read()
    except S3Error as exc:
        if exc.code in {"SlowDown", "InternalError", "ServiceUnavailable", "RequestTimeout"}:
            raise TransientError(exc.code or "S3_TRANSIENT", str(exc)) from exc
        raise TransientError(exc.code or "S3_ERROR", str(exc)) from exc
    except (HTTPError, OSError, TimeoutError) as exc:
        raise TransientError("MINIO_IO_ERROR", str(exc)) from exc
    finally:
        if response is not None:
            response.close()
            response.release_conn()

    actual = hashlib.sha256(data).hexdigest()
    if expected_sha256 and actual != expected_sha256.lower():
        raise PoisonPillError(
            "SHA256_MISMATCH",
            f"sha256 mismatch: expected {expected_sha256}, got {actual}",
        )
    return data
