#!/usr/bin/env python3
"""Reference AwanFS External KMS Helper RPC v1 daemon (`--sse-kms-provider helper-rpc`, #899).

Listens on a mode-0600 Unix domain socket, speaks length-prefixed JSON v1
(`[len: u32 BE][UTF-8 JSON]`, max 64 KiB), and wraps/unwraps 32-byte DEKs with
AES-256-GCM binding the 32-byte `aad_b64` digest.

Adapt `KeyBackend` to forward WrapDek/UnwrapDek to HashiCorp Vault Transit,
AWS KMS, GCP Cloud KMS, Azure Key Vault, or a PKCS#11 HSM outside the `awanfs`
process boundary.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import secrets
import socket
import struct
import threading
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

MAX_FRAME = 65_536
PROTOCOL_VERSION = 1


class LocalTomlKeyBackend:
    """Reference AES-256-GCM KEK backend backed by a static JSON key map."""

    def __init__(self, keys: dict[str, list[tuple[str, bytes]]], lease_ttl_secs: int = 60) -> None:
        self._keys = keys
        self._lease_ttl_secs = lease_ttl_secs

    def handle(self, req: dict) -> dict:
        req_id = req.get("request_id", 0)
        if req.get("protocol_version") != PROTOCOL_VERSION:
            return self._err(req_id, "InvalidRequest", "unsupported protocol_version")
        op = req.get("op")
        if op == "Health":
            return {
                "protocol_version": PROTOCOL_VERSION,
                "request_id": req_id,
                "op": "HealthOk",
                "backend": "kms-helper-local",
            }
        if op == "KeyExists":
            key_id = req.get("key_id", "")
            return {
                "protocol_version": PROTOCOL_VERSION,
                "request_id": req_id,
                "op": "KeyExistsOk",
                "exists": key_id in self._keys,
            }
        if op == "WrapDek":
            key_id = req.get("key_id", "")
            versions = self._keys.get(key_id)
            if not versions:
                return self._err(req_id, "KeyNotFound", f"unknown key {key_id!r}")
            dek = base64.b64decode(req["plaintext_dek_b64"], validate=True)
            aad = base64.b64decode(req["aad_b64"], validate=True)
            if len(dek) != 32 or len(aad) != 32:
                return self._err(req_id, "InvalidRequest", "dek and aad must be 32 bytes")
            key_version, kek = versions[-1]
            iv = secrets.token_bytes(12)
            wrapped = AESGCM(kek).encrypt(iv, dek, aad)
            return {
                "protocol_version": PROTOCOL_VERSION,
                "request_id": req_id,
                "op": "WrapDekOk",
                "key_version": key_version,
                "wrap_iv_b64": base64.b64encode(iv).decode("ascii"),
                "wrapped_dek_b64": base64.b64encode(wrapped).decode("ascii"),
                "lease_ttl_secs": self._lease_ttl_secs,
            }
        if op == "UnwrapDek":
            key_id = req.get("key_id", "")
            key_version = req.get("key_version", "")
            versions = self._keys.get(key_id)
            if not versions:
                return self._err(req_id, "KeyNotFound", f"unknown key {key_id!r}")
            kek = next((k for v, k in versions if v == key_version), None)
            if kek is None:
                return self._err(req_id, "KeyNotFound", f"unknown version {key_version!r}")
            iv = base64.b64decode(req["wrap_iv_b64"], validate=True)
            wrapped = base64.b64decode(req["wrapped_dek_b64"], validate=True)
            aad = base64.b64decode(req["aad_b64"], validate=True)
            try:
                plain = AESGCM(kek).decrypt(iv, wrapped, aad)
            except Exception:
                return self._err(req_id, "AuthTagMismatch", "GCM authentication failed")
            return {
                "protocol_version": PROTOCOL_VERSION,
                "request_id": req_id,
                "op": "UnwrapDekOk",
                "plaintext_dek_b64": base64.b64encode(plain).decode("ascii"),
                "lease_ttl_secs": self._lease_ttl_secs,
            }
        return self._err(req_id, "InvalidRequest", f"unknown op {op!r}")

    @staticmethod
    def _err(req_id: int, code: str, message: str) -> dict:
        return {
            "protocol_version": PROTOCOL_VERSION,
            "request_id": req_id,
            "op": "Error",
            "code": code,
            "message": message,
        }


def _recv_exact(conn: socket.socket, n: int) -> bytes | None:
    buf = bytearray()
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def _serve_client(conn: socket.socket, backend: LocalTomlKeyBackend) -> None:
    with conn:
        while True:
            hdr = _recv_exact(conn, 4)
            if hdr is None:
                return
            (length,) = struct.unpack(">I", hdr)
            if length == 0 or length > MAX_FRAME:
                return
            raw = _recv_exact(conn, length)
            if raw is None:
                return
            try:
                req = json.loads(raw.decode("utf-8"))
                if not isinstance(req, dict):
                    resp = LocalTomlKeyBackend._err(0, "InvalidRequest", "request must be a JSON object")
                else:
                    resp = backend.handle(req)
            except Exception:
                resp = LocalTomlKeyBackend._err(0, "InvalidRequest", "malformed helper RPC request")
            payload = json.dumps(resp, separators=(",", ":")).encode("utf-8")
            conn.sendall(struct.pack(">I", len(payload)) + payload)


def main() -> None:
    parser = argparse.ArgumentParser(description="Reference AwanFS KMS Helper RPC v1 daemon")
    parser.add_argument("--socket", required=True, help="Unix socket path (created mode 0600)")
    parser.add_argument("--keys-json", required=True, help="JSON mapping key_id -> hex 32-byte KEK")
    parser.add_argument("--lease-ttl-secs", type=int, default=60)
    args = parser.parse_args()

    keys_path = Path(args.keys_json)
    st = keys_path.stat()
    if st.st_mode & 0o077:
        raise SystemExit(f"refusing to read {keys_path}: permissions must be 0600 (owner-only)")
    raw_keys = json.loads(keys_path.read_text(encoding="utf-8"))
    keys = {kid: [("v1", bytes.fromhex(hex_key))] for kid, hex_key in raw_keys.items()}
    backend = LocalTomlKeyBackend(keys, lease_ttl_secs=args.lease_ttl_secs)

    sock_path = Path(args.socket)
    if sock_path.exists():
        sock_path.unlink()
    old_umask = os.umask(0o177)
    try:
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(sock_path))
        os.chmod(sock_path, 0o600)
        srv.listen(64)
    finally:
        os.umask(old_umask)

    while True:
        conn, _ = srv.accept()
        threading.Thread(target=_serve_client, args=(conn, backend), daemon=True).start()


if __name__ == "__main__":
    main()
