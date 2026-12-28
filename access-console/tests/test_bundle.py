import gzip
import hashlib
import io
import json
import tarfile

import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from aml_access_console import bundle, policy


def _files(body: bytes) -> dict[str, bytes]:
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(body))) as tar:
        return {m.name: tar.extractfile(m).read() for m in tar.getmembers()}


def _signature(body: bytes) -> str:
    return json.loads(_files(body)["/.signatures.json"])["signatures"][0]


def test_the_bundle_holds_the_data_the_manifest_and_one_signature(seed, keypair):
    content = policy.from_seed(seed)
    files = _files(bundle.build(content, 7, keypair[0]).body)
    assert set(files) == {"/data.json", "/.manifest", "/.signatures.json"}
    assert json.loads(files["/data.json"]) == content.bundle_data()
    assert json.loads(files["/.manifest"]) == {"revision": "v7", "roots": ["grants", "location_grants", "denies",
                                                                           "users", "groups"]}


def test_the_signature_lists_the_canonical_sha256_of_each_file(seed, keypair):
    body = bundle.build(policy.from_seed(seed), 1, keypair[0]).body
    claims = jwt.decode(_signature(body), keypair[1], algorithms=["RS256"])
    assert claims["keyid"] == bundle.KEY_ID
    hashes = {f["name"]: f["hash"] for f in claims["files"]}
    files = _files(body)
    for name in ("data.json", ".manifest"):
        assert hashes[name] == hashlib.sha256(policy.canonical_json(json.loads(files["/" + name]))).hexdigest()


def test_a_signature_does_not_verify_with_another_key(seed, keypair):
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048).public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    body = bundle.build(policy.from_seed(seed), 1, keypair[0]).body
    with pytest.raises(jwt.InvalidSignatureError):
        jwt.decode(_signature(body), other, algorithms=["RS256"])


def test_one_version_always_gives_the_same_bytes_and_etag(seed, keypair):
    content = policy.from_seed(seed)
    first, second = bundle.build(content, 3, keypair[0]), bundle.build(content, 3, keypair[0])
    assert first.body == second.body and first.etag == second.etag


def test_a_new_version_gets_a_new_etag(seed, keypair):
    content = policy.from_seed(seed)
    assert bundle.build(content, 3, keypair[0]).etag != bundle.build(content, 4, keypair[0]).etag


def test_the_users_and_groups_of_a_snapshot_are_served_and_name_the_revision(seed, keypair):
    content = policy.from_seed(seed)
    built = bundle.build(content, 2, keypair[0], snapshot=7, users={"analyst3": "analyst3@aml.local"},
                         groups={"grp_analyst": ["analyst3"]})
    files = _files(built.body)
    data = json.loads(files["/data.json"])
    assert data["groups"] == {"grp_analyst": ["analyst3"]} and "roles" not in data
    assert json.loads(files["/.manifest"])["revision"] == "v2.m7" and built.etag.startswith('"v2.m7-')
