#!/usr/bin/env bash
set -euo pipefail
# Invoke only through tesser exec on this worktree's own workbench.
if ! command -v nix >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nix-bin pkg-config fuse3 libfuse3-dev git curl ca-certificates
fi
# Ubuntu's nix-bin defaults to daemon mode. A local user-owned store works
# without managing another daemon on the disposable workbench.
if [[ ! -w /nix ]]; then
  sudo mkdir -p /nix
  sudo chown -R "$(id -un):$(id -gn)" /nix
fi
export NIX_REMOTE=local
export NIX_CONFIG=$'experimental-features = nix-command flakes\nbuild-users-group =\nsandbox = false'
# Tesser syncs new worktree files without transferring the local Git index.
# Nix's Git source filter would otherwise hide an uncommitted package.
if ! git ls-files --error-unmatch nix/blood.nix nix/releases.nix Makefile >/dev/null 2>&1; then
  shell_source=$(mktemp -d)
  trap 'rm -rf "$shell_source"' EXIT
  tar --exclude=.blood --exclude=__pycache__ --exclude=blood/ghfs -cf - \
    blood nix flake.nix flake.lock Makefile LICENSE | tar -C "$shell_source" -xf -
  nix develop "path:$shell_source" -c "$@"
  exit
fi
exec nix develop -c "$@"
