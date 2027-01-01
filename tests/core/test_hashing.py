from __future__ import annotations

import base64
from pathlib import Path
from uuid import UUID

from lamindb_setup.core.hashing import (
    HASH_LENGTH,
    b16_to_b64,
    hash_and_encode_as_b62,
    hash_code,
    hash_dir,
    hash_file,
    hash_file_first_last_50MB,
    hash_from_hashes_list,
    hash_string,
    to_b64_str,
)


def test_compute_hash():
    # first 16 bytes of the official BLAKE3 test vectors, in base64
    files = [
        ("", b16_to_b64("af1349b9f5f9a1a6a0404dea36dcc949"), 0),
        ("abc", b16_to_b64("6437b3ac38465133ffb63b75273a8db5"), 3),
    ]
    for content, hash, file_size in files:
        assert len(hash) == HASH_LENGTH
        filepath = Path("file_1")
        filepath.write_text(content)
        assert hash_file(filepath) == (file_size, hash, "blake3")
        assert hash_file(filepath, n_threads=1) == (file_size, hash, "blake3")
        filepath.unlink()


def test_hash_file_full_content(tmp_path):
    # two 120 MiB files that only differ in the middle, written sparse
    size = 120 * 1024**2
    for byte in (b"a", b"b"):
        with open(tmp_path / byte.decode(), "wb") as f:
            f.truncate(size)
            f.seek(size // 2)
            f.write(byte)
    hashes = [hash_file(tmp_path / name) for name in ("a", "b")]
    # one thread gives the same hashes as the default (one per CPU)
    assert [hash_file(tmp_path / name, n_threads=1) for name in ("a", "b")] == hashes
    assert hashes[0] != hashes[1]
    assert [h[2] for h in hashes] == ["blake3", "blake3"]
    first_last_hashes = [
        hash_file_first_last_50MB(tmp_path / name) for name in ("a", "b")
    ]
    # the first-last hash only covers the first and last 50 MiB
    assert first_last_hashes[0] == first_last_hashes[1]
    assert first_last_hashes[0][2] == "sha1-fl"
    # folders keep the first-last per-file hashes until "md5-d2"
    assert hash_dir(tmp_path)[1] == hash_from_hashes_list([first_last_hashes[0][1]] * 2)


def test_hash_file_first_last_50MB():
    filepath = Path("file_1")
    filepath.write_text("abc")
    # the hash of earlier versions for chunk_size=1
    assert hash_file_first_last_50MB(filepath, chunk_size=1)[1:] == (
        "p0EbDbQEP1wS-Tw6TuBjKS",
        "sha1-fl",
    )
    # up to one chunk it's the md5 of the content
    assert hash_file_first_last_50MB(filepath) == (3, hash_string("abc"), "md5")
    filepath.unlink()


def test_base64():
    mytest = b"test"
    b64_str = to_b64_str(mytest)
    b64_str_padded = f"{b64_str}=="
    assert base64.urlsafe_b64decode(b64_str_padded.encode()).hex() == mytest.hex()


def test_b16_to_b64():
    assert b16_to_b64("9b89c8c1acf79dba5b5341d1fff9806f") == "m4nIwaz3nbpbU0HR__mAbw"


def test_hash_code():
    sha1 = hash_code("./LICENSE")
    assert sha1.hexdigest() == "b09cd7856d58590578ee1a4f3ad45d1310a97f87"


def test_hash_and_encode_as_b62():
    id = UUID("10075f07-0b0b-48b0-9006-18724fb3be62")
    assert hash_and_encode_as_b62(id.hex) == "7clAMMtTbqlKVQPmUbqnIq"
