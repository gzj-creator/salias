#!/usr/bin/env python3
"""Build one package and print the directory of this build's executables."""
import json
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[2]
if len(sys.argv) < 2:
    sys.exit("usage: bin_dir.py PACKAGE_DIR [mcpp build options]")
package, *options = sys.argv[1:]
result = subprocess.run(
    ["mcpp", "build", "--release", "--message-format", "json", *options],
    cwd=root / package, stdout=subprocess.PIPE, text=True,
)
if result.returncode:
    sys.exit(result.returncode)
# Read the envelope from our invocation. Other profiles may be present in target/.
build = json.loads(result.stdout.splitlines()[-1])
programs = [Path(item["path"]) for item in build["data"]["artifacts"] if item["kind"] == "bin"]
directories = {path.parent for path in programs}
if len(directories) != 1 or not all(path.is_file() for path in programs):
    sys.exit(f"Expected one directory of mcpp executables for {package}")
print(directories.pop())
