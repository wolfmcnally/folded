"""Standard Webhooks signing and bounded public HTTPS callback transport."""

from __future__ import annotations

import base64
import hmac
import http.client
import ipaddress
import json
import socket
import ssl
import subprocess
import sys
import time
from urllib.parse import urlsplit

MAX_BODY = 262144
TIMEOUT = 10.0


class CallbackError(Exception):
    """Categorized diagnostics never include callback paths, keys or response text."""


def secret_key(value: str) -> bytes:
    try:
        if not isinstance(value, str) or not value.startswith("whsec_"):
            raise ValueError
        key = base64.b64decode(value[6:], validate=True)
        if not 24 <= len(key) <= 64:
            raise ValueError
        return key
    except (ValueError, TypeError) as exc:
        raise CallbackError("invalid-signing-secret") from exc


def signature(keys: list[str], event_id: str, timestamp: int, body: bytes) -> str:
    signed = event_id.encode() + b"." + str(timestamp).encode("ascii") + b"." + body
    return " ".join(
        "v1," + base64.b64encode(hmac.digest(secret_key(key), signed, "sha256")).decode()
        for key in keys
    )


def callback_url(value: str) -> tuple[str, int, str]:
    try:
        if not isinstance(value, str) or len(value) > 8192 or any(ord(c) < 33 for c in value):
            raise ValueError
        url = urlsplit(value)
        port = url.port or 443
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.fragment
            or not 1 <= port <= 65535
        ):
            raise ValueError
        return url.hostname, port, (url.path or "/") + ("?" + url.query if url.query else "")
    except (ValueError, TypeError) as exc:
        raise CallbackError("invalid-https-callback") from exc


def is_public_address(value: str) -> bool:
    try:
        address = ipaddress.ip_address(value)
        return (
            "%" not in value
            and address.is_global
            and not address.is_multicast
            and not address.is_reserved
            and not address.is_unspecified
        )
    except ValueError:
        return False


def public_addresses(host: str, port: int, timeout: float) -> list[str]:
    # DNS has no portable in-process deadline. Bound only our own isolated stdlib
    # resolver child; do not leave a stuck thread or change network settings.
    code = (
        "import socket,json,sys; a=list(dict.fromkeys(x[4][0] for x in "
        "socket.getaddrinfo(sys.argv[1],int(sys.argv[2]),type=socket.SOCK_STREAM))); "
        "assert 0<len(a)<=32; print(json.dumps(a))"
    )
    try:
        result = subprocess.run(
            [sys.executable, "-I", "-S", "-c", code, host, str(port)],
            capture_output=True,
            timeout=timeout,
            check=True,
        )
        addresses = json.loads(result.stdout)
        if not isinstance(addresses, list) or not addresses or len(addresses) > 32:
            raise ValueError
        if any(not isinstance(a, str) or not is_public_address(a) for a in addresses):
            raise CallbackError("non-public-callback-address")
        return addresses
    except CallbackError:
        raise
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        raise CallbackError("callback-resolution-failed") from exc


class PublicHttpsTransport:
    """Pin validated public DNS answers; verify hostname TLS; never follow redirects."""

    def __init__(self, resolve=public_addresses, timeout: float = TIMEOUT) -> None:
        self.resolve = resolve
        self.timeout = timeout

    def post(self, url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        host, port, path = callback_url(url)
        if len(body) > MAX_BODY:
            raise CallbackError("callback-request-too-large")
        end = time.monotonic() + self.timeout

        def budget() -> float:
            left = end - time.monotonic()
            if left <= 0:
                raise CallbackError("callback-timeout")
            return left

        addresses = self.resolve(host, port, budget())
        if not addresses or any(not is_public_address(a) for a in addresses):
            raise CallbackError("non-public-callback-address")
        raw = None
        last_error: OSError | None = None
        for ip in addresses:
            try:
                raw = socket.create_connection((ip, port), timeout=budget())
                break
            except OSError as exc:
                last_error = exc
        if raw is None:
            raise CallbackError("callback-transport-error") from last_error
        connection = http.client.HTTPSConnection(host, port, timeout=budget())
        try:
            raw.settimeout(budget())
            secured = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
            connection.sock = secured
            raw = None  # the HTTPS connection now owns it
            connection.sock.settimeout(budget())
            connection.request("POST", path, body, headers)
            connection.sock.settimeout(budget())
            response = connection.getresponse()
            data = bytearray()
            while True:
                secured.settimeout(budget())
                chunk = response.read1(min(8192, 65537 - len(data)))
                if not chunk:
                    break
                data.extend(chunk)
                if len(data) > 65536:
                    raise CallbackError("callback-response-too-large")
            return response.status, bytes(data)
        except CallbackError:
            raise
        except (OSError, ValueError, http.client.HTTPException) as exc:
            raise CallbackError("callback-transport-error") from exc
        finally:
            if raw is not None:
                raw.close()
            connection.close()
