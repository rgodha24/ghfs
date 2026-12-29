{pkgs}: let
  token = "gho_synthetic_test_credential";
  fakeGh = pkgs.writeShellScriptBin "gh" ''
    printf '%s\n' "$#" "$@" >> "$calls"
    [[ $GH_PROMPT_DISABLED == 1 && $GH_NO_UPDATE_NOTIFIER == 1 ]] || exit 1
    echo "private diagnostic ${token}" >&2
    case "$reply" in
      valid) echo ${token} ;;
      failed) echo ${token}; exit 1 ;;
      empty) echo ;;
      multiline) printf '%s\n' ${token} another-line ;;
      oversized) printf '%020000d\n' 0 ;;
      timeout) exec ${pkgs.coreutils}/bin/sleep 15 ;;
    esac
  '';
  fakeGhfs = pkgs.writeShellScriptBin "ghfs" ''
    set -eu
    [[ $# == 2 && $1 == mount && $2 == 'mount with spaces' ]]
    [[ ''${GH_TOKEN-} == "$expected_token" ]]
    [[ ''${GITHUB_TOKEN-} == "$expected_github" ]]
    echo mounted
  '';
  launch = ghPackage:
    import ./mount.nix {
      inherit pkgs;
      package = fakeGhfs;
      inherit ghPackage;
    };
in
  pkgs.runCommand "ghfs-mount-auth" {launcher = launch fakeGh;} ''
    unset GH_TOKEN GITHUB_TOKEN GHFS_API_URL
    export calls="$PWD/calls"
    : > skipped
    printf '%s\n' 4 auth token --hostname github.com > once
    echo mounted > expected

    check_mount() {
      echo "Testing $1 helper response, lookup $2"
      : > "$calls"
      reply="$1" expected_token="$3" expected_github="''${GITHUB_TOKEN-}" \
        "$launcher" mount 'mount with spaces' > actual 2>&1
      cmp "$2" "$calls"
      # Neither stream may include the helper's credential or diagnostics.
      cmp expected actual
    }

    check_mount valid once ${token}
    GH_TOKEN= GITHUB_TOKEN= GHFS_API_URL= check_mount valid once ${token}
    GH_TOKEN=first check_mount valid skipped first
    GITHUB_TOKEN=second check_mount valid skipped ""
    GH_TOKEN= GITHUB_TOKEN=second check_mount valid skipped ""
    GH_TOKEN=first GITHUB_TOKEN=second check_mount valid skipped first
    GHFS_API_URL=https://example.invalid check_mount valid skipped ""
    launcher=${launch null} check_mount valid skipped ""
    for mode in failed empty multiline oversized; do
      check_mount "$mode" once ""
    done
    SECONDS=0
    check_mount timeout once ""
    (( SECONDS < 12 ))
    touch "$out"
  ''
