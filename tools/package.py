#!/usr/bin/env python3
"""Build portable release archives for the current host and test their contents."""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "dotnet/src/OtelLite"
TESTS = ROOT / "dotnet/tests/OtelLite.Tests"
VARIANTS = ("cpp", "dotnet-jit", "dotnet-aot")


def run(*args, **env):
    subprocess.run(args, cwd=ROOT, env={**os.environ, **env}, check=True)


def host_rid():
    os_name = {"Linux": "linux", "Darwin": "osx"}.get(platform.system())
    arch = {"x86_64": "x64", "arm64": "arm64", "aarch64": "arm64"}.get(platform.machine())
    if not os_name or not arch:
        raise SystemExit("Build on a native Linux or macOS host with x64 or ARM64.")
    return f"{os_name}-{arch}"


def runtime_notices(package, rid, aot):
    # Read the exact restored pack, even if several .NET patches are installed.
    assets = json.loads((PROJECT / "obj/project.assets.json").read_text())
    flavor = "nativeaot." if aot else ""
    name = f"microsoft.netcore.app.runtime.{flavor}{rid}"
    framework = assets["project"]["frameworks"]["net10.0"]
    dependency = next(d for d in framework["downloadDependencies"] if d["name"].lower() == name)
    version = dependency["version"].strip("[]").split(",")[0]
    folders = (Path(p) / name / version for p in assets["packageFolders"])
    pack = next(p for p in folders if p.is_dir())
    for file in ("LICENSE.TXT", "THIRD-PARTY-NOTICES.TXT"):
        shutil.copyfile(pack / file, package / f"DOTNET-{file}")


def build_and_test(build):
    run("cmake", "-S", "cpp", "-B", build, "-G", "Ninja",
        "-DCMAKE_BUILD_TYPE=Release", "-DOTL_NATIVE=OFF", "-DOTL_REQUIRE_FEATURES=ON")
    run("cmake", "--build", build, "--parallel", "4")
    run("ctest", "--test-dir", build, "--output-on-failure")
    run("dotnet", "build", "dotnet/OtelLite.sln", "-c", "Release", f"-p:ComponentBuild={build}")
    for inline in ("0", "1"):
        run("dotnet", "run", "--no-build", "-c", "Release", "--project", TESTS,
            DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS=inline)


def archive_member(info):
    # Keep local build account names and separate debug symbols out of releases.
    if info.name.endswith((".dSYM", ".pdb", ".dbg")):
        return None
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def package_variant(variant, rid, build, work):
    name = f"otellite-{variant}-{rid}"
    package = work / name
    package.mkdir()
    if variant == "cpp":
        executable = "otelcol-cpp"
        shutil.copy2(build / executable, package)
    else:
        executable = "otelcol-dotnet"
        aot = variant == "dotnet-aot"
        run("dotnet", "publish", PROJECT, "-c", "Release", "-r", rid, "--self-contained", "true",
            f"-p:ComponentBuild={build}", f"-p:PublishAot={str(aot).lower()}",
            "-p:DebugType=None", "-p:DebugSymbols=false", "-o", package)
        runtime_notices(package, rid, aot)
        lib = "libotel_components.dylib" if rid.startswith("osx-") else "libotel_components.so"
        if not (package / lib).is_file():
            raise RuntimeError(f"Missing native component library in {name}")

    for file in ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES.md", "examples/local.yaml", "examples/log.json"):
        shutil.copyfile(ROOT / file, package / Path(file).name)
    shutil.copyfile(ROOT / "docs/Distribution.md", package / "README.md")
    archive = work / f"{name}.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        bundle.add(package, arcname=name, filter=archive_member)
    # Only unpack the archive created here, never a downloaded artifact.
    extracted = work / "extracted"
    shutil.unpack_archive(archive, extracted)
    return archive, extracted / name / executable


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rid", default=host_rid(), help="Expected runner identity")
    rid = parser.parse_args().rid
    if rid != host_rid():
        parser.error(f"Expected {rid}, running on {host_rid()}. Cross-compilation is unsupported.")

    root = ROOT / "artifacts"
    build = root / "build" / rid
    out = root / "release" / rid
    build_and_test(build)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        packages = [package_variant(v, rid, build, Path(tmp)) for v in VARIANTS]
        run(sys.executable, "bench/component_tests.py", "--check-examples", *(exe for _, exe in packages))
        out.mkdir(parents=True, exist_ok=True)
        lines = []
        for archive, _ in packages:
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            lines.append(f"{digest}  {archive.name}\n")
            archive.replace(out / archive.name)
        (out / f"SHA256SUMS-{rid}.txt").write_text("".join(lines))
    print(f"Verified packages in {out}")


if __name__ == "__main__":
    main()
