"""Phase 7B durable preflight artifact byte attestation.

Hashes the raw, on-disk bytes of the three hash-attested Phase 7B
preflight artifacts (PROJECT.md §16) and compares them against literal,
independently-established canonical SHA-256 values. The expected values
are the SHA-256 of each file's committed Git blob, established via
`git show HEAD:<path>` outside of this test — they are not derived from
the files under test, so this test cannot pass merely by re-hashing
whatever happens to be checked out.

This is a regression guard against a real prior incident: on Windows,
`core.autocrlf=true` re-expanded `phase7b_v528_manifest.py` to CRLF in
the working tree before `.gitattributes` carried an explicit `text
eol=lf` rule for that path, silently diverging the checked-out bytes
from the canonical LF Git blob without `git status` or `git diff`
reporting anything (both compare through the clean filter). This test
hashes the file directly, no `.git` directory required, so it catches
exactly that divergence — the same divergence pytest would otherwise
silently execute against.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PREFLIGHT_DIR = REPO_ROOT / "tests" / "preflight" / "phase7b"

# Canonical Git-blob SHA-256 values, established independently via
# `git show HEAD:<path> | sha256sum` (see docs/architecture/phase7b/
# EXECUTABLE_PREFLIGHT.md). Do not derive these from the files below.
EXPECTED_SHA256 = {
    "phase7b_v528_manifest.py": (
        "b965152c02246b4741f7132bca96e71c6ec5963f6a83355371dcc5e8322f0a69"
    ),
    "test_phase7b_v528_full_integration.py": (
        "dd0bf69800554b0d48aee60ba5b465c6c2d900d5cc1a5d49dfad4c77427d78df"
    ),
    "test_phase7b_v526_preflight.py": (
        "c1ee8623a0bea1c7041788ebd7a0ac38fe17f766f170bcdcf16e54c5aee64f11"
    ),
}


def test_preflight_artifact_bytes_match_canonical_git_blob_hashes():
    mismatches = []
    for filename, expected_sha256 in EXPECTED_SHA256.items():
        path = PREFLIGHT_DIR / filename
        actual_sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual_sha256 != expected_sha256:
            mismatches.append(f"{path}: expected {expected_sha256}, got {actual_sha256}")
    assert mismatches == [], "canonical-byte mismatch:\n" + "\n".join(mismatches)
