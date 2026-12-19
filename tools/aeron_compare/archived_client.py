"""Compile a historical IPC client and the matching source snapshot with mcpp."""
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = """[package]
name = "ipc-history"
version = "0.1.0"
standard = "c++23"

[build]
sources = ["src/**/*.cpp"]
include_dirs = ["include", "src/salias/include", "src", "tools/aeron_compare"]
cxxflags = ["-DNDEBUG", "-march=native"]
ldflags = ["-pthread", "-lrt", "-ldl"]

[targets.client]
kind = "bin"
main = "client.cpp"
"""


def compile_client(tag, source, binary):
    """Use the original headers and implementation for both sides of an archived A/B."""
    if tag not in {"v3.0.0", "v4.0.0"}:
        raise ValueError(f"unregistered historical version: {tag}")
    files = subprocess.check_output(
        ["git", "archive", tag, "src/*.hpp", "src/*.cpp", "tools/aeron_compare/*.hpp"], cwd=ROOT)
    with tempfile.TemporaryDirectory(prefix="salias-history-") as temp:
        work = Path(temp)
        subprocess.run(["tar", "xf", "-", "-C", work], input=files, check=True)
        (work / "mcpp.toml").write_text(MANIFEST)
        shutil.copyfile(source, work / "client.cpp")
        command = [sys.executable, ROOT / "tools/mcpp/bin_dir.py", work, "--strict"]
        bins = Path(subprocess.check_output(command, text=True).strip())
        shutil.copy2(bins / "client", binary)
        return subprocess.check_output(["git", "rev-parse", tag + "^{commit}"],
                                       text=True, cwd=ROOT).strip()
