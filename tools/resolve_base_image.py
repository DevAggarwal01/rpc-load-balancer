#!/usr/bin/env python3
"""Read public registry metadata; print immutable Ubuntu image references for review."""
import json
import hashlib
import urllib.request


def main():
    token_url = "https://auth.docker.io/token?service=registry.docker.io&scope=repository:library/ubuntu:pull"
    with urllib.request.urlopen(token_url, timeout=30) as response:
        token = json.load(response)["token"]
    request = urllib.request.Request("https://registry-1.docker.io/v2/library/ubuntu/manifests/24.04", headers={
        "Authorization": "Bearer " + token,
        "Accept": "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json",
    })
    with urllib.request.urlopen(request, timeout=30) as response:
        digest = response.headers["Docker-Content-Digest"]
        manifest = json.load(response)
    amd64 = next(item["digest"] for item in manifest["manifests"] if item.get("platform") == {"architecture": "amd64", "os": "linux"})
    print(json.dumps({"image": "ubuntu:24.04@" + digest, "linux_amd64_manifest": amd64}, indent=2))
    for scheme in ("http", "https"):
        url = f"{scheme}://snapshot.ubuntu.com/ubuntu/20261206T000000Z/dists/noble/InRelease"
        with urllib.request.urlopen(url, timeout=30) as response:
            print("snapshot_release_available:", scheme, response.status, "final_url:", response.url)
    url = "https://snapshot.ubuntu.com/ubuntu/20261206T000000Z/pool/main/c/ca-certificates/ca-certificates_20261130ubuntu0.24.04.1_all.deb"
    with urllib.request.urlopen(url, timeout=30) as response:
        checksum = hashlib.sha256(response.read()).hexdigest()
    if checksum != "6feae1120bdccd6ed2c8895b965f83868e6d9bbe02ea95a37c1546ac86608364":
        raise RuntimeError("snapshot certificate package checksum mismatch")
    print("bootstrap_certificates_sha256:", checksum)


if __name__ == "__main__":
    main()
