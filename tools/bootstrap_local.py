#!/usr/bin/env python3
"""Extract Ubuntu build dependencies locally, without sudo or package installation."""
import pathlib
import re
import subprocess

ROOT = pathlib.Path(__file__).resolve().parents[1]
PACKAGES = [
    "libgrpc++-dev", "libprotobuf-dev", "protobuf-compiler", "protobuf-compiler-grpc",
    "libopencv-core-dev", "libopencv-imgproc-dev", "libopencv-imgcodecs-dev",
    "nlohmann-json3-dev", "prometheus-cpp-dev", "libgtest-dev",
    "libcares2", "libre2-10", "libabsl20220623t64",
]


def main():
    deps = ROOT / ".deps"
    archives = deps / "archives"
    prefix = deps / "root"
    archives.mkdir(parents=True, exist_ok=True)
    prefix.mkdir(parents=True, exist_ok=True)
    plan = subprocess.check_output(
        ["apt-get", "--simulate", "install", "--no-install-recommends", *PACKAGES], text=True
    )
    selected = dict(re.findall(r"^Inst (\S+) \((\S+)", plan, re.MULTILINE))
    # Also extract requested packages already installed, so development headers are local.
    for package in PACKAGES:
        if package not in selected:
            policy = subprocess.check_output(["apt-cache", "policy", package], text=True)
            selected[package] = re.search(r"Candidate: (\S+)", policy).group(1)
    subprocess.run(
        ["apt-get", "download", *[f"{name}={version}" for name, version in selected.items()]],
        cwd=archives, check=True,
    )
    for archive in sorted(archives.glob("*.deb")):
        package = subprocess.check_output(["dpkg-deb", "--field", str(archive), "Package"], text=True).strip()
        version = subprocess.check_output(["dpkg-deb", "--field", str(archive), "Version"], text=True).strip()
        if selected.get(package) != version:
            continue
        subprocess.run(["dpkg-deb", "--extract", str(archive), str(prefix)], check=True)
    (deps / "package-versions.txt").write_text(
        "".join(f"{name}={version}\n" for name, version in sorted(selected.items()))
    )
    print(f"Dependencies extracted to {prefix}")


if __name__ == "__main__":
    main()
