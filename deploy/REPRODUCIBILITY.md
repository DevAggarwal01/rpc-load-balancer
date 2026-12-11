# Reproducing the build

The Dockerfile pins the Ubuntu 24.04 multi-platform image index to `sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391`. Its Linux amd64 manifest is `sha256:b7521181b30c566b297c6b60a0a59124213353c05552c67c76285ffef2866486`. These were resolved from Docker's public registry on December 6, 2026; `tools/resolve_base_image.py` is a read-only helper for reviewing a future update.

All build and runtime packages come from the fixed Ubuntu archive snapshot `20261206T000000Z`, configured in `ubuntu.sources`. This pins transitive packages and compilers as well as the explicitly versioned primary libraries. Package signatures are verified using Ubuntu's archive keyring. HTTPS trust is bootstrapped from the snapshot's certificate package with a committed SHA-256 checksum, verified by BuildKit before extraction. TLS and package signature verification remain enabled. The snapshot's Release metadata and the certificate package checksum were checked before recording this configuration.

The snapshot's expiration check is disabled intentionally because archived Release metadata will age. Package signature verification remains enabled. Snapshot retention is controlled by Ubuntu, so long-term archival would additionally require mirroring the referenced packages and image layers. See the [Ubuntu Snapshot Service documentation](https://snapshot.ubuntu.com/).

The image records the installed package versions in `/app/build/dependency-versions.txt`. Container resource limits and published ports are recorded in `compose.yaml`. To build and run:

```bash
docker compose -f deploy/compose.yaml up --build -d
```

The source tree is copied into the image and tests run during the build. A source fingerprint, compiler version, host information, configuration, workload seeds, and locally extracted dependency versions are saved with every benchmark campaign. Local host builds use their installed or extracted libraries; they are reproducible from their recorded versions but are not claimed to be byte-identical to the container build.

Python chart dependencies can be installed from `bench/requirements-lock.txt` in a virtual environment. The container instead uses the snapshot's packaged Matplotlib and records that environment through its package list. Statistical summaries use Python's standard library.

Compose configuration can be validated without daemon access using `docker compose -f deploy/compose.yaml config --quiet`. Actual image execution requires access to a Docker daemon. A successful configuration check alone is not an image-build or runtime test.
