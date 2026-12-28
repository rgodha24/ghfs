#!/usr/bin/env bash
# Provision a disposable Ubuntu workbench or an isolated Apple Silicon checkout.
# The pinned release includes a native compiler and its matching standard library.
set -euo pipefail
root=${GHFS_BLOOD_TOOLCHAIN:-/tmp/ghfs-blood-toolchain}
case "$(uname -sm)" in
    "Linux x86_64") platform=linux-x86_64; sha=f2189452575967f00d754e8a9c67dc6a915f9d8e8110b65514dcf52547e20b7b ;;
    "Linux aarch64") platform=linux-arm64; sha=2a40114ff137097ea3910351f8859762712af567d5d4387ccf92ed15071da468 ;;
    "Darwin arm64") platform=macos-arm64; sha=c25990eff1787df0a1be04a66173f5f46c32d0c9c90766ec3b28a70d6f17d5c4 ;;
    *) echo "Blood 0.0.22 has no release for this platform" >&2; exit 1 ;;
esac
if [[ $platform == linux-* ]]; then
    if ! command -v clang >/dev/null || ! command -v make >/dev/null ||
            ! pkg-config --exists 'fuse3 >= 3.12' 'sqlite3 >= 3.35' libcurl; then
        sudo apt-get update -qq
        sudo env DEBIAN_FRONTEND=noninteractive apt-get install -qq -y clang make pkg-config fuse3 \
            libfuse3-dev libsqlite3-dev libcurl4-openssl-dev ca-certificates curl python3
    fi
else
    export BLOOD_CC=${BLOOD_CC:-/usr/bin/clang}
    xcrun --find clang >/dev/null
fi
if [[ ! -x "$root/blood" ]]; then
    temp=$(mktemp -d)
    trap 'rm -rf "$temp"' EXIT
    curl --retry 3 -fsSL "https://github.com/anomalyco/blood/releases/download/v0.0.22/blood-0.0.22-$platform.tar.gz" -o "$temp/blood.tar.gz"
    if [[ $platform == linux-* ]]; then
        echo "$sha  $temp/blood.tar.gz" | sha256sum -c -
    else
        echo "$sha  $temp/blood.tar.gz" | shasum -a 256 -c -
    fi
    mkdir -p "$root"
    tar xf "$temp/blood.tar.gz" -C "$root"
    rm -rf "$temp"
    trap - EXIT
fi
export PATH="$root:/usr/bin:$PATH"
blood --version
if (( $# )); then exec "$@"; fi
