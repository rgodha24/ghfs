# Releasing ghfs

1. Update the version in `blood/package.blood`, `blood/main.blood`,
   `blood/cli.blood` and `nix/blood.nix`. Write `release/vX.Y.Z.md` with
   migration notes and installation instructions.
2. Follow the [developer guide](../blood/README.md). Run `make check check-mount`
   on Linux and Apple Silicon macOS, plus `sh release/test-installer.sh`.
3. Push the release commit to `main`. Wait for the [build workflow](../.github/workflows/release.yml)
   to test all platforms and assemble the release bundle. Check the archives,
   installer and checksums before tagging that same commit.
4. Push a signed `vX.Y.Z` tag. The workflow builds native binaries with the pinned
   Blood toolchain and publishes a GitHub release after all three jobs pass.
   Verify the published `sha256.sum` and the installer in a scratch directory.
5. Run `bash release/publish-tap.sh` from the tagged checkout. This needs
   GitHub CLI access to `rgodha24/homebrew-tap`. It checks the latest release,
   formula and archive digests before updating the existing formula. A second
   run with the same formula makes no commit.

For a single-platform packaging check, leave the pinned Blood compiler on
`PATH` so the archive includes the matching upstream license files. Run
`python3 release/package.py archive x86_64-unknown-linux-gnu` on the matching
host after building. The other
targets are `aarch64-unknown-linux-gnu` and `aarch64-apple-darwin`.
Place exactly these three archives in `dist/` and run
`python3 release/package.py assemble` to generate the remaining assets.
The source archive contains the files committed at `HEAD`.
