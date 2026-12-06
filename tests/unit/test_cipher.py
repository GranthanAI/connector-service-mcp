import base64
from uuid import UUID

import pytest

from connector.platform.aad import aad_action_args, aad_credentials, aad_oauth_client
from connector.platform.crypto.aesgcm_cipher import AesGcmCipher
from connector.platform.crypto.keyring import Keyring, KeyringError
from connector.platform.errors import DecryptError
from connector.platform.observability import DECRYPT_FAILURES
from connector.platform.records import Sealed


def key(byte: bytes) -> str:
    return base64.b64encode(byte * 32).decode()


K1, K2 = "k1:" + key(b"a"), "k2:" + key(b"b")
CONN, USER = UUID(int=1), UUID(int=2)
AAD = aad_credentials(CONN, USER, "access")


def failures() -> float:
    return float(DECRYPT_FAILURES._value.get())


def test_round_trip_and_fresh_nonces() -> None:
    c = AesGcmCipher.from_config(K1)
    a, b = c.encrypt(b"secret-token", AAD), c.encrypt(b"secret-token", AAD)
    assert c.decrypt(a, AAD) == b"secret-token" == c.decrypt(b, AAD)
    assert a.blob != b.blob and a.key_id == "k1"
    assert c.decrypt(c.encrypt(b"", AAD), AAD) == b""
    assert len(a.blob) == 12 + len(b"secret-token") + 16


def test_wrong_aad_wrong_key_tamper_and_unknown_key_id_all_fail() -> None:
    c = AesGcmCipher.from_config(K1)
    sealed = c.encrypt(b"secret-token", AAD)
    before = failures()
    bad = [
        (sealed, aad_credentials(CONN, USER, "refresh")),
        (sealed, aad_credentials(CONN, UUID(int=3), "access")),
        (sealed, aad_oauth_client("github")),
        (Sealed("k1", sealed.blob[:-1] + bytes([sealed.blob[-1] ^ 1])), AAD),
        (Sealed("k1", bytes([sealed.blob[0] ^ 1]) + sealed.blob[1:]), AAD),
        (Sealed("k1", sealed.blob[:10]), AAD),
        (Sealed("zz", sealed.blob), AAD),
    ]
    for s, aad in bad:
        with pytest.raises(DecryptError) as err:
            c.decrypt(s, aad)
        assert "k1" not in str(err.value) and "key" not in str(err.value).lower()
    other_key_same_id = AesGcmCipher.from_config("k1:" + key(b"b"))
    with pytest.raises(DecryptError):
        other_key_same_id.decrypt(sealed, AAD)
    assert failures() == before + len(bad) + 1


def test_rotation_decrypts_old_data_and_encrypts_with_the_new_key() -> None:
    old = AesGcmCipher.from_config(K1).encrypt(b"x", AAD)
    rotated = AesGcmCipher.from_config(f"{K2},{K1}")
    assert rotated.current_key_id() == "k2"
    assert rotated.decrypt(old, AAD) == b"x"
    fresh = rotated.encrypt(b"y", AAD)
    assert fresh.key_id == "k2"
    with pytest.raises(DecryptError):
        AesGcmCipher.from_config(K1).decrypt(fresh, AAD)


def test_bad_key_configs_list_every_problem() -> None:
    short = base64.b64encode(b"x" * 16).decode()
    raw = ",".join(
        [
            f"BAD:{key(b'a')}",  # upper-case id
            f"k1:{key(b'a')}",  # fine
            f"k1:{key(b'b')}",  # duplicate id
            "k3:short",  # not 32 bytes (also not valid base64 padding)
            "k4:!!!",  # not base64
            "nocolon",  # no separator
            f"k5:{short}",  # 16 bytes
        ]
    )
    with pytest.raises(KeyringError) as err:
        Keyring.parse(raw)
    assert len(err.value.problems) == 6
    assert key(b"a") not in str(err.value)
    for empty in ("", " , ", "k1:"):
        with pytest.raises(KeyringError):
            Keyring.parse(empty)


def test_reprs_show_no_key_material_or_plaintext() -> None:
    c = AesGcmCipher.from_config(K1)
    sealed = c.encrypt(b"plain-secret", AAD)
    text = " ".join([repr(c), repr(c._keyring), repr(sealed), str(sealed)])
    assert key(b"a") not in text and "plain-secret" not in text
    assert base64.b64encode(sealed.blob).decode() not in text
    assert "bytes" in repr(sealed)


def test_aad_builders() -> None:
    assert aad_credentials(CONN, USER, "access") != aad_credentials(CONN, USER, "refresh")
    assert aad_action_args(CONN, USER) != aad_credentials(CONN, USER, "access")
    with pytest.raises(ValueError):
        aad_credentials(CONN, USER, "id_token")
