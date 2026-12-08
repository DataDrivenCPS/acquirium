"""Build a local Acquirium wheel and offline CPython 3.12 bundles.

Run with the project's environment and uv on PATH. Dependency wheels are
selected from uv.lock for each target and checked against its SHA-256
hashes before packaging. Target system runtimes are needed for smoke tests.
"""

from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen
from zipfile import ZipFile

from packaging.markers import Marker, default_environment
from packaging.tags import compatible_tags, cpython_tags, mac_platforms
from packaging.utils import parse_wheel_filename

ROOT = Path(__file__).resolve().parents[1]
PYTHON = (3, 12)
TARGETS = {
    "linux-x86_64": (
        "Linux", "x86_64", "linux", "posix",
        [f"manylinux_2_{minor}_x86_64" for minor in range(28, 4, -1)]
        + ["manylinux2014_x86_64", "manylinux2010_x86_64", "manylinux1_x86_64"],
        "Linux x86-64 with glibc 2.28 or newer",
    ),
    "windows-x86_64": (
        "Windows", "AMD64", "win32", "nt", ["win_amd64"], "Windows x86-64",
    ),
    "macos-arm64": (
        "Darwin", "arm64", "darwin", "posix", list(mac_platforms((14, 0), "arm64")),
        "Apple Silicon with macOS 14 or newer",
    ),
}

QUICKSTART = '''"""Start a local server and read one tank-temperature measurement."""

from tempfile import TemporaryDirectory

import acquirium as aq

with TemporaryDirectory(prefix="acquirium-beta-") as data_dir:
    plant = aq.init(data_dir=data_dir, exact_only=True)
    try:
        plant.register_streams([{
            "source_id": "demo",
            "stream_name": "tank-temperature",
            "property_uri": "urn:plant:tank-temperature",
            "unit": "http://qudt.org/vocab/unit/DEG_C",
            "value_kind": "numeric",
        }])
        plant.insert_timeseries(
            source_id="demo", stream_name="tank-temperature",
            rows=[("2026-10-31T12:00:00Z", 21.5)],
        )
        frame = plant.query().measurement(uri="urn:plant:tank-temperature").dataframe()
        print(frame)
        assert frame.height == 1 and frame[:, 1].item() == 21.5
    finally:
        aq.shutdown()
'''


def listed_wheels(packages, environment, platforms):
    """Select one compatible wheel per dependency, including requested extras."""
    priority = {
        tag: index for index, tag in enumerate(dict.fromkeys([
            *cpython_tags(PYTHON, ["cp312"], platforms),
            *compatible_tags(PYTHON, "cp312", platforms),
        ]))
    }
    pending = deque([{"name": "acquirium", "extra": ["mqtt"]}])
    visited = set()
    selected = {}
    while pending:
        dependency = pending.popleft()
        marker = dependency.get("marker")
        if marker and not Marker(marker).evaluate(environment):
            continue
        candidates = [
            package for package in packages[dependency["name"]]
            if dependency.get("version", package["version"]) == package["version"]
            and (
                not package.get("resolution-markers")
                or any(Marker(rule).evaluate(environment) for rule in package["resolution-markers"])
            )
        ]
        if len(candidates) != 1:
            raise ValueError(f"expected one locked package for {dependency}, got {len(candidates)}")
        package, = candidates
        name, version = package["name"], package["version"]
        extras = tuple(sorted(dependency.get("extra", [])))
        identity = (name, version, extras)
        if identity in visited:
            continue
        visited.add(identity)
        pending.extend(package.get("dependencies", []))
        for extra in extras:
            pending.extend(package.get("optional-dependencies", {}).get(extra, []))
        if name == "acquirium":
            continue
        wheels = []
        for wheel in package.get("wheels", []):
            filename = unquote(Path(urlsplit(wheel["url"]).path).name)
            _, _, _, tags = parse_wheel_filename(filename)
            ranks = [priority[tag] for tag in tags if tag in priority]
            if ranks:
                wheels.append((min(ranks), filename, wheel))
        if not wheels:
            raise ValueError(f"no locked wheel for {name}=={version} on {environment['platform_system']}")
        _, filename, wheel = min(wheels, key=lambda row: row[:2])
        chosen = (version, filename, wheel)
        if name in selected and selected[name] != chosen:
            raise ValueError(f"multiple locked versions of {name} on one target")
        selected[name] = chosen
    return selected


def fetch(item, directory):
    """Download exactly the file in the lock and refuse corrupt artifacts."""
    filename, wheel = item
    path = directory / filename
    if urlsplit(wheel["url"]).netloc != "files.pythonhosted.org":
        raise ValueError(f"unexpected wheel host for {filename}")
    for attempt in range(3):
        try:
            with urlopen(wheel["url"], timeout=45) as response, path.open("wb") as target:
                shutil.copyfileobj(response, target)
            with path.open("rb") as file:
                actual = hashlib.file_digest(file, "sha256").hexdigest()
            if "sha256:" + actual != wheel["hash"]:
                raise ValueError(f"wheel checksum mismatch for {filename}")
            return
        except OSError:
            if attempt == 2:
                raise


def install_instructions(title, version, windows):
    """Show installation commands that read only the bundled wheels."""
    python = r".\.venv\Scripts\python.exe" if windows else ".venv/bin/python"
    create = "py -3.12 -m venv .venv" if windows else "python3.12 -m venv .venv"
    return f"""# Acquirium {version} beta

This bundle is for {title}. Install 64-bit CPython 3.12 for that
platform before running these commands from the extracted directory.

```
{create}
{python} -m pip install --no-index --find-links wheels --require-hashes -r requirements.txt
{python} quickstart.py
```

Installation uses the wheels in this archive. The quickstart prints a 21.5 °C
reading and cleans up its temporary database. It uses exact matching so it
runs without downloading an embedding model.
"""


def build(output):
    """Resolve all three targets before fetching wheels or creating archives."""
    packages = defaultdict(list)
    for package in tomllib.loads((ROOT / "uv.lock").read_text())["package"]:
        packages[package["name"]].append(package)
    root_package, = packages["acquirium"]
    version = root_package["version"]
    targets = {}
    downloads = {}
    for name, (system, machine, sys_platform, os_name, platforms, title) in TARGETS.items():
        environment = dict(
            default_environment(),
            implementation_name="cpython", platform_python_implementation="CPython",
            implementation_version="3.12.11", python_version="3.12", python_full_version="3.12.11",
            platform_system=system, platform_machine=machine, sys_platform=sys_platform,
            os_name=os_name, platform_release="", platform_version="",
        )
        selected = listed_wheels(packages, environment, platforms)
        targets[name] = (title, selected)
        downloads.update({filename: wheel for _, filename, wheel in selected.values()})
        print(f"Selected {len(selected)} wheels for {name}", flush=True)

    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="acquirium-beta-wheels-") as directory:
        staging = Path(directory)
        subprocess.run(
            ["uv", "build", "--wheel", "--out-dir", str(staging)], cwd=ROOT, check=True,
        )
        application, = staging.glob("acquirium-*.whl")
        if str(parse_wheel_filename(application.name)[1]) != version:
            raise ValueError(f"built wheel does not match the locked version {version}")
        shutil.copyfile(application, output / application.name)
        with application.open("rb") as file:
            application_hash = hashlib.file_digest(file, "sha256").hexdigest()
        with ThreadPoolExecutor(max_workers=12) as pool:
            for _ in pool.map(lambda item: fetch(item, staging), downloads.items()):
                pass

        files = [application.name]
        for name, (title, selected) in targets.items():
            archive = f"acquirium-{version}-{name}-cp312.zip"
            rows = [f"acquirium[mqtt]=={version} --hash=sha256:{application_hash}"]
            with ZipFile(output / archive, "w") as bundle:
                bundle.write(application, f"wheels/{application.name}")
                for dependency, (locked_version, filename, wheel) in sorted(selected.items()):
                    rows.append(f"{dependency}=={locked_version} --hash={wheel['hash']}")
                    bundle.write(staging / filename, f"wheels/{filename}")
                bundle.writestr("requirements.txt", "\n".join(rows) + "\n")
                bundle.writestr("README.md", install_instructions(title, version, name.startswith("windows")))
                bundle.writestr("quickstart.py", QUICKSTART)
                bundle.write(ROOT / "LICENSE", "LICENSE")
            files.append(archive)

    with (output / "SHA256SUMS").open("w") as checksums:
        for filename in files:
            with (output / filename).open("rb") as file:
                checksum = hashlib.file_digest(file, "sha256").hexdigest()
            checksums.write(f"{checksum}  {filename}\n")


if __name__ == "__main__":
    build(Path(sys.argv[1]).resolve())
