#!/usr/bin/env python3
"""Validate the Channel API manifest, removed-entry contracts, and docs."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
from datetime import date

try:
    import tomllib  # type: ignore[import-not-found]
except ModuleNotFoundError:  # Python < 3.11 fallback for mcpp.toml subset
    class _MiniToml:
        @staticmethod
        def loads(text: str) -> dict:
            root: dict = {}
            cur = root
            for raw in text.splitlines():
                line = raw.split("#", 1)[0].strip()
                if not line:
                    continue
                if line.startswith("[") and line.endswith("]"):
                    cur = root
                    for part in line[1:-1].strip().split("."):
                        cur = cur.setdefault(part, {})
                elif "=" in line:
                    k, v = (x.strip() for x in line.split("=", 1))
                    if v.startswith('"') and v.endswith('"'):
                        cur[k] = v[1:-1]
                    elif v.startswith("[") and v.endswith("]"):
                        cur[k] = [x.strip().strip('"') for x in v[1:-1].split(",") if x.strip()]
                    else:
                        cur[k] = v
            return root

    tomllib = _MiniToml()  # type: ignore[assignment]


ROOT = pathlib.Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "doc/api/channel-api-manifest.json"
README = ROOT / "README.md"
API_DOC = ROOT / "doc/11-L7-api.md"
MIGRATION = ROOT / "doc/migration/channel-api-convergence.md"
UMBRELLA = ROOT / "include/salias/salias.hpp"
MODULE = ROOT / "src/salias.cppm"
EXTRAS_MODULE = ROOT / "src/salias_extras.cppm"
PACKAGE = ROOT / "mcpp.toml"
REMOVED_TEST = ROOT / "tests/api/removed_api_contract_test.cpp"
CORE_IMPORT_TEST = ROOT / "checks/modules/core_import.cpp"
MCPP_IMPORT_TEST = ROOT / "checks/modules/import.cpp"
FREEZE = ROOT / "doc/api/channel-api-freeze.json"
FREEZE_STATE = "latest_ring_split"
REMOVAL_RELEASE_TAG = "v6.0.0"
FREEZE_RELEASE_TAG = "v8.0.0"

ALIASES = (
    "SubscriptionPolicy",
    "LatestMpmcChannel",
    "FifoMpscChannel",
    "FifoMpmcChannel",
    "OrderedMpscChannel",
    "OrderedMpmcChannel",
)
EXTRAS = (
    "LatestByKeyChannel",
    "LatestByKeyPublisher",
    "LatestByKeySubscriber",
    "LatestByKeyMessage",
    "PriorityPublisher",
    "PrioritySubscriber",
    "PriorityMessage",
    "PriorityWaitPolicy",
    "Ringbuffer",
)
REMOVED_PUBLIC_HEADERS = (
    "extras/extras.hpp",
    "extras/latest_by_key_channel.hpp",
    "extras/priority_channel.hpp",
    "extras/ringbuffer.hpp",
    "latest_by_key_channel.hpp",
    "priority_channel.hpp",
    "ringbuffer.hpp",
)
REMOVED_INTERNAL_HEADERS = ("detail/latest_by_key_storage.hpp",)
REMOVED_HEADERS = (*REMOVED_PUBLIC_HEADERS, *REMOVED_INTERNAL_HEADERS)
CANONICAL_EXTRAS_NAMES = tuple(f"salias::extras::{name}" for name in EXTRAS)
TOP_LEVEL_EXTRAS_NAMES = tuple(f"salias::{name}" for name in EXTRAS)
V7_REMOVED = ("FixedConfig",) + tuple(
    mode + endpoint
    for mode in ("FifoMpsc", "FifoMpmc", "OrderedMpsc", "OrderedMpmc", "LatestMpmc")
    for endpoint in ("Publisher", "Subscriber")
)
REMOVED_ALIAS_NAMES = tuple(f"salias::{name}" for name in ALIASES) + (
    *CANONICAL_EXTRAS_NAMES,
    *TOP_LEVEL_EXTRAS_NAMES,
    *(f"salias::{name}" for name in V7_REMOVED),
)
REMOVED_TYPE_EXPRESSIONS = {
    "salias::LatestMpmcChannel": "salias::LatestMpmcChannel<16384>",
    "salias::SubscriptionPolicy": "salias::SubscriptionPolicy",
    "salias::Mode::LatestMpmc": "decltype(salias::Mode::LatestMpmc)",
    "salias::FifoMpscChannel": "salias::FifoMpscChannel",
    "salias::FifoMpmcChannel": "salias::FifoMpmcChannel",
    "salias::OrderedMpscChannel": "salias::OrderedMpscChannel",
    "salias::OrderedMpmcChannel": "salias::OrderedMpmcChannel",
    "salias::extras::LatestByKeyChannel": "salias::extras::LatestByKeyChannel<std::uint64_t, std::uint64_t, 4>",
    "salias::extras::LatestByKeyPublisher": "salias::extras::LatestByKeyPublisher<std::uint64_t, std::uint64_t>",
    "salias::extras::LatestByKeySubscriber": "salias::extras::LatestByKeySubscriber<std::uint64_t, std::uint64_t, 4>",
    "salias::extras::LatestByKeyMessage": "salias::extras::LatestByKeyMessage<std::uint64_t, std::uint64_t>",
    "salias::extras::PriorityPublisher": "salias::extras::PriorityPublisher<salias::Mode::FifoMpsc, salias::Mode::FifoMpsc>",
    "salias::extras::PrioritySubscriber": "salias::extras::PrioritySubscriber<salias::Mode::FifoMpsc, salias::Mode::FifoMpsc>",
    "salias::extras::PriorityMessage": "salias::extras::PriorityMessage",
    "salias::extras::PriorityWaitPolicy": "salias::extras::PriorityWaitPolicy",
    "salias::extras::Ringbuffer": "salias::extras::Ringbuffer<int, 4>",
    "salias::LatestByKeyChannel": "salias::LatestByKeyChannel<std::uint64_t, std::uint64_t, 4>",
    "salias::LatestByKeyPublisher": "salias::LatestByKeyPublisher<std::uint64_t, std::uint64_t>",
    "salias::LatestByKeySubscriber": "salias::LatestByKeySubscriber<std::uint64_t, std::uint64_t, 4>",
    "salias::LatestByKeyMessage": "salias::LatestByKeyMessage<std::uint64_t, std::uint64_t>",
    "salias::PriorityPublisher": "salias::PriorityPublisher<salias::Mode::FifoMpsc, salias::Mode::FifoMpsc>",
    "salias::PrioritySubscriber": "salias::PrioritySubscriber<salias::Mode::FifoMpsc, salias::Mode::FifoMpsc>",
    "salias::PriorityMessage": "salias::PriorityMessage",
    "salias::PriorityWaitPolicy": "salias::PriorityWaitPolicy",
    "salias::Ringbuffer": "salias::Ringbuffer<int, 4>",
}
REMOVED_TYPE_EXPRESSIONS.update({f"salias::{name}": f"salias::{name}" for name in V7_REMOVED})
NEGATIVE_CONTRACT_TESTS = {REMOVED_TEST}
CODE_ROOTS = ("include", "src", "tests", "checks/modules", "checks/consumer", "bench", "example")
EXPECTED_COUNTS = {"core": 40, "compat": 0, "extras": 0, "removed": 36}
EXPECTED_MODULE_COUNTS = {"core": 40, "extras": 0}
FREEZE_PACKAGING_FILES = ("mcpp.toml", "build.mcpp")


def fail(message: str) -> None:
    print(f"channel API check failed: {message}", file=sys.stderr)
    raise SystemExit(1)


def read(path: pathlib.Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read {path.relative_to(ROOT)}: {error}")


def load_manifest() -> dict:
    try:
        data = json.loads(read(MANIFEST))
    except json.JSONDecodeError as error:
        fail(f"invalid manifest JSON: {error}")
    if data.get("schema_version") != 1:
        fail("manifest schema_version must be 1")
    return data


def validate_location(location: dict, label: str, require_file: bool) -> None:
    for field in ("file", "line", "declaration"):
        if field not in location:
            fail(f"{label} is missing {field}")
    if not isinstance(location["line"], int) or location["line"] < 1:
        fail(f"{label} has an invalid line number")
    if not isinstance(location["declaration"], str) or not location["declaration"]:
        fail(f"{label} has an invalid declaration")
    if not require_file:
        return
    path = ROOT / location["file"]
    if not path.is_file():
        fail(f"{label} points to missing file {location['file']}")
    lines = read(path).splitlines()
    line_number = location["line"]
    if line_number > len(lines):
        fail(f"{label} line {line_number} is outside {location['file']}")
    if location["declaration"] not in lines[line_number - 1]:
        fail(
            f"{label} declaration mismatch at "
            f"{location['file']}:{line_number}: {lines[line_number - 1]!r}"
        )


def validate_locations(symbols: list[dict]) -> None:
    for symbol in symbols:
        name = symbol["name"]
        location = symbol.get("location")
        previous_location = symbol.get("previous_location")
        if location is not None:
            validate_location(location, f"{name} location", require_file=True)
        for secondary in symbol.get("secondary_locations", []):
            validate_location(secondary, f"{name} secondary location", require_file=True)
        if previous_location is not None:
            validate_location(previous_location, f"{name} previous_location", require_file=False)
        if symbol["status"] != "removed" and location is None:
            fail(f"{name} must have a current location")
        if name in REMOVED_ALIAS_NAMES and location is not None:
            fail(f"{name} is removed but still declares a current location")
        if name in REMOVED_ALIAS_NAMES and previous_location is None:
            fail(f"{name} is removed but has no previous_location")


def validate_symbols(data: dict) -> tuple[list[dict], dict[str, dict]]:
    symbols = data.get("symbols", [])
    statuses = set(data.get("statuses", {}))
    if statuses != {"core", "compat", "extras", "removed"}:
        fail("status definitions must contain exactly core, compat, extras, removed")

    by_name: dict[str, dict] = {}
    for symbol in symbols:
        name = symbol.get("name")
        if not name or name in by_name:
            fail(f"missing or duplicate symbol name: {name!r}")
        if symbol.get("status") not in statuses:
            fail(f"{name} has invalid status {symbol.get('status')!r}")
        if not symbol.get("replacement"):
            fail(f"{name} is missing a replacement/canonical entry")
        exports = symbol.get("exports", {})
        for field in ("header", "umbrella", "module", "mcpp"):
            if not isinstance(exports.get(field), bool):
                fail(f"{name} has invalid exports.{field}")
        if symbol["status"] == "core" and not all(exports.values()):
            fail(f"{name} must be available in the header and module interfaces")
        if symbol["status"] == "removed" and any(exports.values()):
            fail(f"{name} is removed but still declares an exported surface")
        for member in symbol.get("members", []):
            if member.get("status") not in statuses:
                fail(f"{name}::{member.get('name')} has invalid status")
        by_name[name] = symbol

    counts = {status: sum(s["status"] == status for s in symbols) for status in statuses}
    if counts != EXPECTED_COUNTS:
        fail(f"manifest counts {counts} != expected {EXPECTED_COUNTS}")
    if by_name.get("salias::Channel<Mode::LatestMpmc>", {}).get("status") != "removed":
        fail("direct Channel<Mode::LatestMpmc> creation must remain removed")
    if data.get("current_api_state") != FREEZE_STATE:
        fail(f"manifest current_api_state must be {FREEZE_STATE}")
    removal_metadata = data.get("removal_metadata", {})
    if removal_metadata.get("state") != "extras_removed_released":
        fail("removal metadata must record the released v6 removal")
    if removal_metadata.get("release_tag") != REMOVAL_RELEASE_TAG:
        fail(f"removal metadata release tag must be {REMOVAL_RELEASE_TAG}")
    if removal_metadata.get("wire_protocol_changed") is not False:
        fail("removal metadata must state that the wire protocol did not change")
    if removal_metadata.get("compatibility_surface_retained") is not False:
        fail("removal metadata must state that no compatibility surface is retained")

    for name in (*CANONICAL_EXTRAS_NAMES, *TOP_LEVEL_EXTRAS_NAMES):
        symbol = by_name.get(name)
        if symbol is None or symbol["status"] != "removed":
            fail(f"extras symbol {name} must be listed as removed")
        if not symbol["replacement"].startswith(f"None; removed permanently in {REMOVAL_RELEASE_TAG}"):
            fail(f"extras symbol {name} must not advertise a replacement")

    removed_names = {symbol["name"] for symbol in symbols if symbol["status"] == "removed"}
    if set(data.get("removed_symbols", [])) != removed_names:
        fail("removed_symbols must match all symbols with removed status")

    validate_locations(symbols)
    return symbols, by_name


def validate_module_and_umbrella(data: dict, symbols: list[dict]) -> None:
    module_text = read(MODULE)
    module_exports = set(re.findall(r"using ::salias::([A-Za-z_][A-Za-z0-9_]*);", module_text))
    declared_exports = set(data.get("module_exports", []))
    if module_exports != declared_exports:
        fail(
            "module_exports do not match src/salias.cppm: "
            f"manifest-only={sorted(declared_exports - module_exports)}, "
            f"module-only={sorted(module_exports - declared_exports)}"
        )
    if len(module_exports) != EXPECTED_MODULE_COUNTS["core"]:
        fail(f"core module exports {len(module_exports)} symbols, expected {EXPECTED_MODULE_COUNTS['core']}")
    if "import salias.extras;" in module_text or "export import salias.extras;" in module_text:
        fail("core module still imports salias.extras")
    if EXTRAS_MODULE.exists():
        fail("removed extras module interface src/salias_extras.cppm still exists")
    if data.get("extras_module_exports") != []:
        fail("extras_module_exports must be empty")
    if len(data.get("extras_module_exports", [])) != EXPECTED_MODULE_COUNTS["extras"]:
        fail("extras module export count must be zero")

    for symbol in symbols:
        qualified_name = symbol["name"].removeprefix("salias::")
        base_name = qualified_name.rsplit("::", 1)[-1].split("<", 1)[0]
        if not symbol["exports"]["module"]:
            continue
        if base_name not in module_exports:
            fail(f"salias module export is missing {base_name}")

    umbrella_text = read(UMBRELLA)
    included = set(re.findall(r'(?m)^#include "salias/([^"]+\.hpp)"', umbrella_text))
    required = {
        "channel.hpp",
        "config.hpp",
        "error.hpp",
        "fixed_channel.hpp",
        "latest_channel.hpp",
        "message.hpp",
        "publisher.hpp",
        "subscriber.hpp",
    }
    if included != required:
        fail(f"unexpected umbrella header set: {sorted(included ^ required)}")


def require_absent(text: str, pattern: str, label: str) -> None:
    if re.search(pattern, text):
        fail(label)


def validate_extras_boundaries(data: dict, by_name: dict[str, dict]) -> None:
    for header in REMOVED_HEADERS:
        if (ROOT / "include/salias" / header).exists():
            fail(f"removed extras header still exists: salias/{header}")

    package = tomllib.loads(read(PACKAGE))
    public = data["install_surfaces"]
    identity = f"{package['package']['namespace']}.{package['package']['name']}"
    if public["package"] != identity or package["lib"]["path"] != public["module"]:
        fail("mcpp package or module identity mismatch")
    if package["targets"].get("salias") != {"kind": "lib"}:
        fail("salias must be an mcpp library")
    if sorted(p.name for p in UMBRELLA.parent.glob("*.hpp")) != public["headers"]:
        fail("public header list differs from the manifest")
    boundary_files = (*FREEZE_PACKAGING_FILES, "src/salias.cppm", "checks/consumer/mcpp.toml")
    forbidden_boundaries = (
        r"\bsalias_extras\b",
        r"\bsaliasExtras\b",
        r"\bimport\s+salias\.extras\b",
        r"salias/extras/",
    )
    for relative in boundary_files:
        text = read(ROOT / relative)
        for pattern in forbidden_boundaries:
            require_absent(text, pattern, f"{relative} still references removed extras boundary")

    for name in CANONICAL_EXTRAS_NAMES:
        symbol = by_name[name]
        if any(symbol["exports"].values()):
            fail(f"removed canonical extras symbol {name} still declares an export")


def validate_removed_code(by_name: dict[str, dict]) -> None:
    channel_header = read(ROOT / "include/salias/channel.hpp")
    module_text = read(MODULE)
    for alias in (*ALIASES, *V7_REMOVED):
        symbol = by_name.get(f"salias::{alias}")
        if symbol is None or symbol["status"] != "removed":
            fail(f"{alias} must be listed as removed")
        require_absent(
            channel_header,
            rf"\busing\s+{re.escape(alias)}\b",
            f"{alias} still has a channel.hpp declaration",
        )
        require_absent(module_text, rf"\b{re.escape(alias)}\b", f"salias module still exports {alias}")

    removed_test = read(REMOVED_TEST)
    for alias in (*ALIASES, *V7_REMOVED):
        symbol = by_name.get(f"salias::{alias}")
        if symbol is None or symbol["status"] != "removed":
            fail(f"top-level legacy name {alias} must be listed as removed")
    for name in (*CANONICAL_EXTRAS_NAMES, *TOP_LEVEL_EXTRAS_NAMES):
        symbol = by_name.get(name)
        if symbol is None or symbol["status"] != "removed":
            fail(f"extras legacy name {name} must be listed as removed")
    for header in REMOVED_HEADERS:
        include = f"#if __has_include(<salias/{header}>)"
        if include not in removed_test:
            fail(f"removed contract test does not lock salias/{header}")

    if not (ROOT / "tests/api/public_surface_test.cpp").is_file():
        fail("the public API compile-time contract test is missing")
    for legacy in ("channel_alias_compat_test.cpp", "extras_compat_test.cpp"):
        if (ROOT / "tests/api" / legacy).exists():
            fail(f"stale compatibility test: {legacy}")

    core_import = read(CORE_IMPORT_TEST)
    mcpp_import = read(MCPP_IMPORT_TEST)
    if "import salias;" not in core_import:
        fail("core module import test does not import salias")
    if "import salias;" not in mcpp_import:
        fail("mcpp module/header test does not import salias")
    for path in (CORE_IMPORT_TEST, MCPP_IMPORT_TEST):
        require_absent(read(path), r"\bimport\s+salias\.extras\b", f"{path.name} imports removed salias.extras")

    alias_pattern = re.compile(r"\bsalias::(" + "|".join((*ALIASES, *EXTRAS, *V7_REMOVED)) + r")\b")
    extras_namespace_pattern = re.compile(r"\bsalias::extras\b")
    header_pattern = re.compile(
        r"<salias/(" + "|".join(re.escape(header) for header in REMOVED_HEADERS) + r")>"
    )
    extras_module_pattern = re.compile(r"\bimport\s+salias\.extras\b")
    for root_name in CODE_ROOTS:
        for path in (ROOT / root_name).rglob("*"):
            if not path.is_file() or path.suffix not in {".hpp", ".cpp", ".cc", ".cxx"}:
                continue
            if path in NEGATIVE_CONTRACT_TESTS or "target" in path.parts or ".mcpp" in path.parts:
                continue
            text = read(path)
            match = alias_pattern.search(text)
            if match:
                fail(f"non-contract code still uses removed API {match.group(1)}: {path.relative_to(ROOT)}")
            if extras_namespace_pattern.search(text):
                fail(f"non-contract code still uses salias::extras: {path.relative_to(ROOT)}")
            header_match = header_pattern.search(text)
            if header_match:
                fail(f"non-contract code still includes removed header {header_match.group(1)}: {path.relative_to(ROOT)}")
            if extras_module_pattern.search(text):
                fail(f"non-contract code still imports salias.extras: {path.relative_to(ROOT)}")


def compile_must_fail(compiler: str, source: str, expected_token: str, label: str) -> None:
    command = [
        compiler,
        "-std=c++23",
        "-fsyntax-only",
        f"-I{ROOT / 'include'}",
        "-x",
        "c++",
        "-",
    ]
    try:
        result = subprocess.run(
            command,
            input=source,
            text=True,
            capture_output=True,
            cwd=ROOT,
            check=False,
        )
    except OSError as error:
        fail(f"cannot run compiler {compiler!r}: {error}")
    if result.returncode == 0:
        fail(f"removed API unexpectedly compiles: {label}")
    diagnostic = result.stdout + result.stderr
    if expected_token not in diagnostic:
        fail(f"negative compile for {label} failed for an unexpected reason: {diagnostic.strip()}")


def validate_removed_compile_contract(compiler: str) -> None:
    preamble = "#include <cstdint>\n#include <salias/salias.hpp>\n"
    positive = subprocess.run(
        [compiler, "-std=c++23", "-fsyntax-only", f"-I{UMBRELLA.parents[1]}", "-x", "c++", "-"],
        input=preamble + "using Supported = salias::Channel<salias::Mode::FifoMpsc>;", text=True,
        capture_output=True, cwd=ROOT,
    )
    if positive.returncode:
        fail(f"cannot compile the public umbrella header: {positive.stderr}")
    for label, expression in REMOVED_TYPE_EXPRESSIONS.items():
        source = preamble + f"using Removed = {expression};\nint main() {{ return 0; }}\n"
        expected_token = (
            "extras" if label.startswith("salias::extras::") else label.rsplit("::", 1)[-1].split("<", 1)[0]
        )
        compile_must_fail(compiler, source, expected_token, label)
    for header in REMOVED_HEADERS:
        source = f"#include <salias/{header}>\nint main() {{ return 0; }}\n"
        compile_must_fail(compiler, source, header, f"salias/{header}")


def validate_docs(by_name: dict[str, dict]) -> None:
    readme = read(README)
    api = read(API_DOC)
    migration = read(MIGRATION)
    for name in ("Channel<", "FixedChannel<", "LatestChannel<", "send(", "poll("):
        if name not in readme or name not in api:
            fail(f"missing documented API: {name}")
    if "mcpp build" not in readme or "mcpp test" not in readme:
        fail("missing mcpp instructions")
    for name in (*REMOVED_ALIAS_NAMES, *REMOVED_PUBLIC_HEADERS, "import salias.extras;",
                 "Channel<salias::Mode::LatestMpmc>", "try_subscriber", "offer_batch",
                 "poll<", "Config::mode", "v15", "v16", f"v{current_wire_version()}"):
        if name not in migration:
            fail(f"missing migration entry: {name}")
    for name in by_name:
        if by_name[name]["status"] == "compat":
            fail(f"unexpected compatibility export: {name}")


def validate_versions(data: dict) -> None:
    version = tomllib.loads(read(PACKAGE))["package"]["version"]
    if version != data["baseline_version"] or "v" + version != FREEZE_RELEASE_TAG:
        fail(f"mcpp, manifest and API freeze version mismatch: {version}")
    if FREEZE_RELEASE_TAG not in read(README):
        fail("README release version mismatch")
    if data["wire_protocol_version"] != current_wire_version():
        fail("manifest and channel wire versions differ")


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError as error:
        fail(f"cannot hash {path.relative_to(ROOT)}: {error}")
    return digest.hexdigest()


def freeze_paths() -> list[pathlib.Path]:
    headers = sorted((ROOT / "include/salias").rglob("*.hpp"))
    headers += sorted((ROOT / "src/common").rglob("*.hpp"))
    headers += sorted((ROOT / "src/ipc").rglob("*.hpp"))
    headers += sorted((ROOT / "src/udp").rglob("*.hpp"))
    headers += sorted((ROOT / "src/both").rglob("*.hpp"))
    files = [
        MANIFEST,
        MODULE,
        *(ROOT / relative for relative in FREEZE_PACKAGING_FILES),
        *headers,
    ]
    unique = {path.resolve() for path in files}
    return sorted(unique, key=lambda path: path.relative_to(ROOT).as_posix())


def freeze_document(data: dict, symbols: list[dict]) -> dict:
    files = [
        {
            "path": path.relative_to(ROOT).as_posix(),
            "sha256": sha256_file(path),
        }
        for path in freeze_paths()
    ]
    aggregate_input = "".join(f"{entry['sha256']}  {entry['path']}\n" for entry in files)
    counts = {status: sum(s["status"] == status for s in symbols) for status in data["statuses"]}
    return {
        "schema_version": 1,
        "api": "salias-channel",
        "state": FREEZE_STATE,
        "release_tag": FREEZE_RELEASE_TAG,
        "basis_commit": current_revision(),
        "freeze_date": date.today().isoformat(),
        "api_counts": counts,
        "module_export_counts": {
            "core": len(data["module_exports"]),
            "extras": len(data["extras_module_exports"]),
        },
        "wire_protocol_version": current_wire_version(),
        "files": files,
        "aggregate_sha256": hashlib.sha256(aggregate_input.encode("ascii")).hexdigest(),
    }


def current_wire_version() -> int:
    channel_source = read(ROOT / "src/ipc/channel.cpp")
    match = re.search(r"kNamedVersion\s*=\s*([0-9]+)", channel_source)
    if not match:
        fail("cannot read kNamedVersion from channel.cpp")
    return int(match.group(1))


def current_revision() -> str:
    result = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        fail(f"cannot read git revision: {result.stderr.strip()}")
    return result.stdout.strip()


def validate_freeze(data: dict, symbols: list[dict], write: bool) -> dict:
    expected_paths = [path.relative_to(ROOT).as_posix() for path in freeze_paths()]
    if write:
        document = freeze_document(data, symbols)
        FREEZE.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    else:
        try:
            document = json.loads(read(FREEZE))
        except json.JSONDecodeError as error:
            fail(f"invalid API freeze JSON: {error}")

    if document.get("schema_version") != 1 or document.get("api") != "salias-channel":
        fail("API freeze metadata is invalid")
    if document.get("state") != FREEZE_STATE:
        fail(f"API freeze state must be {FREEZE_STATE}")
    if document.get("release_tag") != FREEZE_RELEASE_TAG:
        fail(f"API freeze release tag must be {FREEZE_RELEASE_TAG}")
    if document.get("wire_protocol_version") != current_wire_version():
        fail("API freeze wire protocol version does not match channel.cpp")

    counts = {status: sum(s["status"] == status for s in symbols) for status in data["statuses"]}
    if document.get("api_counts") != counts:
        fail(f"API freeze counts {document.get('api_counts')} != manifest {counts}")
    module_counts = {
        "core": len(data["module_exports"]),
        "extras": len(data["extras_module_exports"]),
    }
    if document.get("module_export_counts") != module_counts:
        fail("API freeze module export counts do not match the manifest")

    entries = document.get("files", [])
    paths = [entry.get("path") for entry in entries]
    if paths != expected_paths:
        missing = sorted(set(expected_paths) - set(paths))
        extra = sorted(set(paths) - set(expected_paths))
        fail(f"API freeze file set differs: missing={missing}, extra={extra}, order_or_duplicate={paths != expected_paths}")
    for entry in entries:
        path = ROOT / entry["path"]
        if not path.is_file():
            fail(f"API freeze points to missing file {entry['path']}")
        if entry.get("sha256") != sha256_file(path):
            fail(f"API freeze hash mismatch for {entry['path']}")
    aggregate_input = "".join(f"{entry['sha256']}  {entry['path']}\n" for entry in entries)
    aggregate = hashlib.sha256(aggregate_input.encode("ascii")).hexdigest()
    if document.get("aggregate_sha256") != aggregate:
        fail("API freeze aggregate SHA-256 is invalid")
    return document


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--compiler",
        default=os.environ.get("CXX", "c++"),
        help="C++ compiler used for removed-header and removed-symbol compile checks",
    )
    parser.add_argument(
        "--write-freeze",
        action="store_true",
        help="Regenerate the reviewed API freeze candidate from the current tree",
    )
    args = parser.parse_args()

    data = load_manifest()
    symbols, by_name = validate_symbols(data)
    validate_module_and_umbrella(data, symbols)
    validate_extras_boundaries(data, by_name)
    validate_removed_code(by_name)
    validate_docs(by_name)
    validate_versions(data)
    validate_removed_compile_contract(args.compiler)
    freeze = validate_freeze(data, symbols, args.write_freeze)
    counts = {status: sum(s["status"] == status for s in symbols) for status in data["statuses"]}
    print(
        "Channel API manifest OK: "
        f"{counts['core']} core, {counts['compat']} compat, "
        f"{counts['extras']} extras, {counts['removed']} removed; "
        f"core module {len(data['module_exports'])}, "
        f"extras module {len(data['extras_module_exports'])}; "
        f"negative compile checks {len(REMOVED_TYPE_EXPRESSIONS) + len(REMOVED_HEADERS)}; "
        f"freeze {len(freeze['files'])} files, aggregate {freeze['aggregate_sha256']}"
    )


if __name__ == "__main__":
    main()
