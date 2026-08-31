"""Quarantine canonicalization contract tests (task 3.1 DoD).

Contract (spec rule 10): `_row_hash = SHA-256` over raw field values, UTF-8,
fields joined by \\x1f (unit separator), stable null/empty representation
\\x00, never Python object repr. Dedup key (batch_ts, _row_hash); hash
persisted as a column.
"""
import hashlib

from pipeline.silverize import canonical_row_hash


def sha256_hex(data: str) -> str:
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def test_hash_is_sha256_of_unit_separator_join():
    # Exact byte contract: fields joined by \x1f, empty field as \x00.
    assert canonical_row_hash(["a", "b"]) == sha256_hex("a\x1fb")
    assert canonical_row_hash(["a", "", "b"]) == sha256_hex("a\x1f\x00\x1fb")
    assert canonical_row_hash([""]) == sha256_hex("\x00")


def test_whitespace_variants_hash_distinctly():
    base = canonical_row_hash(["A", "B"])
    assert base != canonical_row_hash([" A", "B"])  # leading space
    assert base != canonical_row_hash(["A ", "B"])  # trailing space
    assert base != canonical_row_hash(["A", "B "])  # trailing space, other field
    assert base != canonical_row_hash(["A", "B", ""])  # extra empty field


def test_hash_never_uses_python_repr():
    fields = ["A", "B", 'q"uote']
    h = canonical_row_hash(fields)
    assert h != sha256_hex(str(fields))  # ['A', 'B', 'q"uote']
    assert h != sha256_hex(repr(fields))  # ['A', 'B', 'q"uote'] + repr markers


def test_non_ascii_fields_hash_as_raw_utf8_bytes():
    # Unicode normalization is NOT applied — raw bytes only.
    assert canonical_row_hash(["Café", "東京"]) == sha256_hex("Café\x1f東京")
    # Composed vs decomposed accents stay distinct (raw byte contract).
    assert canonical_row_hash(["é"]) != canonical_row_hash(["é"])


def test_hash_is_stable_64_char_hex():
    h1 = canonical_row_hash(["x", "1", ""])
    h2 = canonical_row_hash(["x", "1", ""])
    assert h1 == h2
    assert len(h1) == 64
    assert int(h1, 16) >= 0  # valid hex
