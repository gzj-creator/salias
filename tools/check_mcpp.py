#!/usr/bin/env python3
"""Build independent module and header consumers without using local include flags."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = """[package]
name = "salias-consumer-check"
version = "0.1.0"
standard = "c++23"

[dependencies]
salias = { path = PACKAGE_PATH }

[build]
sources = ["checks/modules/header_probe.cpp"]
include_dirs = ["."]
cxxflags = ["-Wall", "-Wextra", "-Wpedantic", "-Werror"]

[targets.consumer]
kind = "bin"
main = "checks/modules/import.cpp"

[targets.core]
kind = "bin"
main = "checks/modules/core_import.cpp"
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, default=ROOT)
    args = parser.parse_args()
    package = args.package.resolve()
    if not (package / "mcpp.toml").is_file():
        parser.error(f"missing package in {package}")
    with tempfile.TemporaryDirectory(prefix="salias-mcpp-") as directory:
        # GCC 16 rejects non-ASCII paths in INCLUDE-TRANSLATE requests. A local
        # path alias keeps both independent builds on the original package.
        if not str(package).isascii():
            alias = Path(directory) / "salias"
            alias.symlink_to(package, target_is_directory=True)
            package = alias
            print("Using an ASCII path alias for the dependency in the GCC module check.")
        for name in ("first", "nested/second"):
            app = Path(directory) / name
            shutil.copytree(ROOT / "checks/modules", app / "checks/modules")
            manifest = MANIFEST.replace("PACKAGE_PATH", json.dumps(str(package), ensure_ascii=False))
            (app / "mcpp.toml").write_text(manifest)
            command = [sys.executable, ROOT / "tools/mcpp/bin_dir.py", app, "--offline", "--strict"]
            subprocess.run(command, check=True, stdout=subprocess.DEVNULL)
            binaries = Path(subprocess.check_output([*command, "--locked"], text=True).strip())
            for target in ("core", "consumer"):
                subprocess.run([binaries / target], cwd=app, check=True, timeout=30)
    print("Two independent mcpp consumers passed, including locked rebuilds")


if __name__ == "__main__":
    main()
