"""SecretCipher over AES-256-GCM (LLD 6.2). blob = nonce(12) || ciphertext+tag; the key id is stored beside it."""

import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from connector.platform.crypto.keyring import Keyring
from connector.platform.errors import DecryptError
from connector.platform.observability import DECRYPT_FAILURES
from connector.platform.records import Sealed

NONCE_BYTES = 12
TAG_BYTES = 16


class AesGcmCipher:
    def __init__(self, keyring: Keyring) -> None:
        self._keyring = keyring
        self._ciphers = {kid: AESGCM(key) for kid, key in keyring.keys.items()}

    @classmethod
    def from_config(cls, raw: str) -> "AesGcmCipher":
        return cls(Keyring.parse(raw))

    def current_key_id(self) -> str:
        return self._keyring.current_id

    def encrypt(self, plaintext: bytes, aad: bytes) -> Sealed:
        nonce = os.urandom(NONCE_BYTES)
        blob = nonce + self._ciphers[self._keyring.current_id].encrypt(nonce, plaintext, aad)
        return Sealed(key_id=self._keyring.current_id, blob=blob)

    def decrypt(self, sealed: Sealed, aad: bytes) -> bytes:
        cipher = self._ciphers.get(sealed.key_id)
        if cipher is None or len(sealed.blob) < NONCE_BYTES + TAG_BYTES:
            DECRYPT_FAILURES.inc()
            raise DecryptError("cannot decrypt")
        try:
            return cipher.decrypt(sealed.blob[:NONCE_BYTES], sealed.blob[NONCE_BYTES:], aad)
        except InvalidTag:
            DECRYPT_FAILURES.inc()
            raise DecryptError("cannot decrypt") from None

    def __repr__(self) -> str:
        return f"AesGcmCipher(current_key_id={self._keyring.current_id!r})"
