#!/usr/bin/env python3
"""Reproduce the v3/v4 claim comparison with both source revisions pinned."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import subprocess


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from archived_client import compile_client  # noqa: E402

BASELINE_TAG = "v3.0.0"
CANDIDATE_TAG = "v4.0.0"
CLIENT_PATH = "tools/aeron_compare/salias_ipc_compare.cpp"
BASELINE_CLIENT_SHA256 = (
    "6a23a77598c6e980f7b6625eb2471cc42a26917469dc77fc51ab9d5b767bab1e"
)
PROTOCOL = "p3-claim-api-v4-product-ab-v1"
CLIENT_ANCHORS = {
    "v3": {"claim_commit": 2, "publisher_commit": 0},
    "v4": {"claim_commit": 0, "publisher_commit": 2},
}


def digest(data):
    """Return the lowercase SHA-256 digest of bytes."""
    return hashlib.sha256(data).hexdigest()


def git_bytes(ref, path):
    """Read one exact Git object without depending on the current worktree."""
    result = subprocess.run(
        ["git", "show", f"{ref}:{path}"],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.decode("utf-8", "replace").strip())
    return result.stdout


def replace_once(text, needle, replacement, label):
    """Replace an exact anchor and fail when the pinned source shape changes."""
    count = text.count(needle)
    if count != 1:
        raise ValueError(f"expected one {label} anchor, found {count}")
    return text.replace(needle, replacement, 1)


def client_api_counts(text):
    """Count the two claim submission forms in one benchmark client."""
    return {
        "claim_commit": text.count("claim.commit(") + text.count("claim->commit("),
        "publisher_commit": text.count("publisher.commit("),
    }


def verify_client_api(text, api):
    """Reject a client that does not contain exactly the expected submission sites."""
    if api not in CLIENT_ANCHORS:
        raise ValueError(f"unknown API shape: {api}")
    actual = client_api_counts(text)
    expected = CLIENT_ANCHORS[api]
    if actual != expected:
        raise ValueError(
            f"{api} client submission sites are {actual}, expected {expected}"
        )
    return actual


def extract_client(text, api):
    """Return one client with exactly one claim API shape."""
    if api == "v3":
        verify_client_api(text, "v4")
        text = replace_once(
            text,
            "write_payload(claim.payload(), marker, send_time_ns, options.latency_sample_rate != 0);\n"
            "      publisher.commit(std::move(claim));\n",
            "write_payload(claim.payload(), marker, send_time_ns, options.latency_sample_rate != 0);\n"
            "      claim.commit();\n",
            "v3 first commit",
        )
        text = replace_once(
            text,
            "write_payload(claim.payload(), marker, send_time_ns, options.latency_sample_rate != 0);\n"
            "        publisher.commit(std::move(claim));\n",
            "write_payload(claim.payload(), marker, send_time_ns, options.latency_sample_rate != 0);\n"
            "        claim.commit();\n",
            "v3 diagnostic commit",
        )
    verify_client_api(text, api)
    return text


def build_variant(output, api):
    directory = output / api
    directory.mkdir(parents=True, exist_ok=True)
    client_source = extract_client(git_bytes(CANDIDATE_TAG, CLIENT_PATH).decode(), api)
    client = directory / "client.cpp"
    client.write_text(client_source)
    binary = directory / "client"
    tag = BASELINE_TAG if api == "v3" else CANDIDATE_TAG
    revision = compile_client(tag, client, binary)
    return {
        "api": api,
        "client": str(binary),
        "client_sha256": digest(binary.read_bytes()),
        "client_source_sha256": digest(client.read_bytes()),
        "client_source_identity": f"git:{CANDIDATE_TAG}:{CLIENT_PATH}#{api}",
        "submission_sites": client_api_counts(client_source),
        "implementation_commit": revision,
        "compiler": subprocess.check_output(["mcpp", "--version"], text=True).strip(),
    }


def build(args):
    """Build both arms and write a single manifest."""
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    source = git_bytes(BASELINE_TAG, CLIENT_PATH)
    source_sha = digest(source)
    if source_sha != BASELINE_CLIENT_SHA256:
        raise ValueError(
            f"v3.0.0 benchmark source is {source_sha}, expected {BASELINE_CLIENT_SHA256}"
        )
    template_sha = digest(git_bytes(CANDIDATE_TAG, CLIENT_PATH))
    manifest = {
        "protocol": PROTOCOL,
        "baseline": f"git:{BASELINE_TAG}",
        "client_template_identity": CLIENT_PATH,
        "client_template_tag": CANDIDATE_TAG,
        "client_template_sha256": template_sha,
        "baseline_client_source_identity": f"git:{BASELINE_TAG}:{CLIENT_PATH}",
        "baseline_client_source_sha256": source_sha,
        "client_submission_sites": CLIENT_ANCHORS,
        "arms": {
            "v3": {"client": "v3/client", "environment": []},
            "v4-sequential-fence": {
                "client": "v4/client",
                "environment": ["SALIAS_DISABLE_ASYMMETRIC_FENCE=1"],
            },
            "v4-default-fence": {"client": "v4/client", "environment": []},
        },
        "variants": {
            "v3": build_variant(output, "v3"),
            "v4": build_variant(output, "v4"),
        },
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args()


if __name__ == "__main__":
    build(parse_args())
