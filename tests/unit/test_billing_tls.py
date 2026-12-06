"""BILLING_GRPC_TLS: the channel is plain by default and TLS (with an optional CA file) when asked; a bad CA file is a clear failure."""

from pathlib import Path
from typing import Any

import grpc
import pytest

from connector.platform.billing.grpc_client import BillingGrpcClient
from tests.unit.test_settings import problems


def self_signed_pem() -> bytes:
    from datetime import UTC, datetime, timedelta

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "billing.internal")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now).not_valid_after(now + timedelta(days=1))
        .sign(key, hashes.SHA256())
    )  # fmt: skip
    return cert.public_bytes(serialization.Encoding.PEM)


async def test_the_default_is_a_plain_channel_and_tls_is_a_secure_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, str]] = []
    real_insecure, real_secure = grpc.aio.insecure_channel, grpc.aio.secure_channel

    def insecure(target: str, *a: Any, **k: Any) -> Any:
        calls.append(("insecure", target))
        return real_insecure(target, *a, **k)

    def secure(target: str, credentials: Any, *a: Any, **k: Any) -> Any:
        calls.append(("secure", target))
        return real_secure(target, credentials, *a, **k)

    monkeypatch.setattr(grpc.aio, "insecure_channel", insecure)
    monkeypatch.setattr(grpc.aio, "secure_channel", secure)
    ca = tmp_path / "ca.pem"
    ca.write_bytes(self_signed_pem())

    plain = BillingGrpcClient("127.0.0.1:50061", "t")
    plain._stub_in_this_loop()  # noqa: SLF001
    tls = BillingGrpcClient("billing.internal:50061", "t", tls=True, ca_file=str(ca))
    tls._stub_in_this_loop()  # noqa: SLF001
    system_roots = BillingGrpcClient("billing.internal:50061", "t", tls=True)
    system_roots._stub_in_this_loop()  # noqa: SLF001
    assert calls == [
        ("insecure", "127.0.0.1:50061"),
        ("secure", "billing.internal:50061"),
        ("secure", "billing.internal:50061"),
    ]
    for client in (plain, tls, system_roots):
        await client.close()


async def test_a_missing_ca_file_fails_loudly_when_the_channel_is_made(tmp_path: Path) -> None:
    client = BillingGrpcClient(
        "billing.internal:50061", "t", tls=True, ca_file=str(tmp_path / "missing.pem")
    )
    with pytest.raises(FileNotFoundError):
        client._stub_in_this_loop()  # noqa: SLF001


def test_production_refuses_tls_with_an_unreadable_ca_file(tmp_path: Path) -> None:
    assert any(
        "BILLING_GRPC_CA_FILE" in p
        for p in problems(BILLING_GRPC_TLS="true", BILLING_GRPC_CA_FILE=str(tmp_path / "nope.pem"))
    )  # type: ignore[arg-type]
    good = tmp_path / "ca.pem"
    good.write_bytes(self_signed_pem())
    assert not any(
        "BILLING_GRPC_CA_FILE" in p
        for p in problems(BILLING_GRPC_TLS="true", BILLING_GRPC_CA_FILE=str(good))
    )  # type: ignore[arg-type]
    assert problems(BILLING_GRPC_TLS="false") == []  # plain text on a private network is allowed
