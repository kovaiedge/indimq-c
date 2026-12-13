# Releasing indimq-c

Versions follow [SemVer](https://semver.org/). Releases are cut from `main` by pushing a signed tag `vX.Y.Z`;
the [release workflow](.github/workflows/release.yml) does the rest. A tag with a suffix (`v0.3.0-rc.1`) makes a
pre-release.

1. Branch: `git switch -c chore/release-vX.Y.Z`.
2. Set the version: `project(indimq-c VERSION X.Y.Z ...)` in `CMakeLists.txt`.
3. In `CHANGELOG.md`, rename `[Unreleased]` to `[X.Y.Z] - YYYY-MM-DD` and add a new empty `[Unreleased]` above it.
4. Commit and open a PR titled `chore(release): vX.Y.Z`:
   `git commit -sam "chore(release): vX.Y.Z" && git push -u origin HEAD`.
5. When it is merged: `git switch main && git pull && git tag -s vX.Y.Z -m "indimq-c vX.Y.Z" && git push origin vX.Y.Z`
   (`-a` instead of `-s` if you do not sign tags).
6. Watch the release workflow. It checks that the tag matches the version, then makes a source archive, builds and installs the library for Linux x86_64 and aarch64 and macOS arm64 into tarballs (headers, static and shared library, CMake package), and creates a GitHub release with SHA256SUMS, cosign signatures and build provenance.

indimq-cpp downloads indimq-c by tag (`INDIMQ_C_GIT_TAG`). After an indimq-c release, open a PR in indimq-cpp that bumps the tag.

## One-time setup

- **Branch protection** on `main`; label `skip-changelog`.

