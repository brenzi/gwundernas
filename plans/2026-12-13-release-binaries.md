# Release binaries

Problem: trying gwundernas requires a Rust toolchain or Docker.

Decisions:
- A published GitHub release gets one archive per target, built by the workflow `release.yml`, with a SHA-256 file each.
- Targets: `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, built on Ubuntu 22.04 runners for glibc 2.35 and later, and `aarch64-apple-darwin`.
- Archive: `gwundernas-<tag>-<target>.tar.gz` with the binary, `README.md`, `LICENSE` and `gwundernas.example.toml`.
- The release tag must be `v` followed by the version in `Cargo.toml`; otherwise the workflow fails before building.
- A pull request that changes `release.yml` builds and packages every target without uploading.
