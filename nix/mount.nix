{
  pkgs,
  package,
  ghPackage,
}:
if ghPackage == null
then "${package}/bin/ghfs"
else
  # Read the service user's login once, before starting the foreground
  # process. The token never enters a derivation, unit, plist or argument.
  pkgs.writeShellScript "ghfs-mount" ''
    set -o pipefail
    if [[ -z ''${GH_TOKEN:-} && -z ''${GITHUB_TOKEN:-} && -z ''${GHFS_API_URL:-} ]]; then
      if token=$(
        GH_PROMPT_DISABLED=1 GH_NO_UPDATE_NOTIFIER=1 \
          ${pkgs.coreutils}/bin/timeout -k 1s 5s ${ghPackage}/bin/gh auth token --hostname github.com \
          </dev/null 2>/dev/null | ${pkgs.coreutils}/bin/head -c 16385
      ) && [[ ''${#token} -le 16384 && $token =~ ^[-a-zA-Z0-9._~+/]+=*$ ]]; then
        export GH_TOKEN="$token"
      fi
    fi
    exec ${package}/bin/ghfs "$@"
  ''
