#!/bin/sh
# Exercise a piped installer without giving it a network client or a real home.
set -eu
template=$(dirname "$0")/ghfs-installer.sh.in
root=$(mktemp -d "${TMPDIR:-/tmp}/ghfs-installer-test.XXXXXXXX")
trap 'rm -rf "$root"' 0
trap 'exit 1' HUP INT TERM
unset GHFS_INSTALL_DIR TAR_OPTIONS
HOME="$root/home with spaces"
tools="$root/offline tools"
mkdir -p "$tools" "$HOME"
export HOME root system machine target scenario
scenario=normal
for tool in chmod cp mkdir mktemp mv rm tar; do
    ln -s "$(command -v "$tool")" "$tools/$tool"
done
if command -v xz >/dev/null; then ln -s "$(command -v xz)" "$tools/xz"; fi
cat > "$tools/uname" <<'SH'
#!/bin/sh
case "$1" in
    -s) echo "$system" ;;
    -m) echo "$machine" ;;
    *) exit 2 ;;
esac
SH
cat > "$tools/curl" <<'SH'
#!/bin/sh
set -eu
echo request >> "$root/requests"
[ "$1" = -q ]
while [ "$#" -gt 1 ]; do
    case "$1" in
        --proto|--proto-redir) [ "$2" = '=https' ]; shift ;;
        --output) out=$2; shift ;;
        --retry) shift ;;
        -q|--tlsv1.2|-fsSL) ;;
        *) exit 2 ;;
    esac
    shift
done
[ "$1" = "https://github.com/rgodha24/ghfs/releases/download/v0.3.0/ghfs-$target.tar.xz" ]
cp "$root/$target.tar.xz" "$out"
if [ "$scenario" = interrupted ]; then exit 18; fi
SH
chmod +x "$tools/uname" "$tools/curl"

make_archive() {
    mkdir -p "$root/ghfs-$1"
    echo 'this must stay in the archive' > "$root/ghfs-$1/README"
    cat > "$root/ghfs-$1/ghfs" <<'SH'
#!/bin/sh
[ "$*" = --version ] || exit 2
echo executed >> "$root/executions"
case "$scenario" in
    old) echo 'ghfs 0.2.2' ;;
    broken) echo 'ghfs 0.3.0 (Blood)'; exit 127 ;;
    *) echo 'ghfs 0.3.0 (Blood)' ;;
esac
SH
    tar -cJf "$root/$1.tar.xz" -C "$root" "ghfs-$1"
    if command -v sha256sum >/dev/null; then
        hash=$(sha256sum < "$root/$1.tar.xz")
    else
        hash=$(shasum -a 256 < "$root/$1.tar.xz")
    fi
    printf '%s\n' "${hash%% *}"
}

linux_x86=$(make_archive x86_64-unknown-linux-gnu)
linux_arm=$(make_archive aarch64-unknown-linux-gnu)
mac_arm=$(make_archive aarch64-apple-darwin)
run_installer() {
    : > "$root/requests"
    : > "$root/executions"
    sed -e 's/@VERSION@/0.3.0/g' \
        -e "s/@SHA_X86_64_LINUX@/$linux_x86/g" -e "s/@SHA_AARCH64_LINUX@/$linux_arm/g" \
        -e "s/@SHA_AARCH64_MACOS@/$mac_arm/g" \
        "$template" | PATH="$tools" /bin/sh
}

check_directory() {
    [ "$(cd "$bin" && find . -print)" = "$(printf '.\n./ghfs')" ]
}

install_ok() {
    system=$1 machine=$2 target=$3
    bin=${GHFS_INSTALL_DIR:-$HOME/.local/bin}
    run_installer
    [ "$(cat "$root/requests")" = request ]
    [ "$(cat "$root/executions")" = executed ]
    [ "$("$bin/ghfs" --version)" = 'ghfs 0.3.0 (Blood)' ]
    check_directory
}

install_fails() {
    if run_installer > "$root/error" 2>&1; then
        echo "unexpected installer success for $1" >&2
        exit 1
    fi
    grep -Fq "$1" "$root/error" || { cat "$root/error" >&2; exit 1; }
    cmp "$root/previous" "$bin/ghfs"
    [ ! -x "$bin/ghfs" ]
    check_directory
}

if command -v sha256sum >/dev/null; then
    ln -s "$(command -v sha256sum)" "$tools/sha256sum"
else
    ln -s "$(command -v shasum)" "$tools/shasum"
fi
install_ok Linux x86_64 x86_64-unknown-linux-gnu
export GHFS_INSTALL_DIR="$root/custom bin"
install_ok Linux aarch64 aarch64-unknown-linux-gnu
if command -v shasum >/dev/null; then
    rm -f "$tools/sha256sum"
    ln -sf "$(command -v shasum)" "$tools/shasum"
fi
install_ok Darwin arm64 aarch64-apple-darwin

echo 'previous installation' > "$root/previous"
rm "$bin/ghfs"
cp "$root/previous" "$bin/ghfs"
scenario=interrupted
install_fails 'could not download'
[ ! -s "$root/executions" ]
scenario=broken
install_fails 'cannot run ghfs'
scenario=old
install_fails 'unexpected ghfs version'
scenario=normal
mac_arm=$linux_arm
install_fails 'SHA-256 mismatch'
[ ! -s "$root/executions" ]
cp "$root/aarch64-unknown-linux-gnu.tar.xz" "$root/aarch64-apple-darwin.tar.xz"
install_fails 'could not extract ghfs'
[ ! -s "$root/executions" ]
machine=x86_64
install_fails 'unsupported platform Darwin x86_64'
[ ! -s "$root/requests" ]
system=FreeBSD
install_fails 'unsupported platform'
[ ! -s "$root/requests" ]
system=Linux
rm -f "$tools/sha256sum" "$tools/shasum"
install_fails 'install sha256sum or shasum'
[ ! -s "$root/requests" ]
echo 'Offline installer checks passed.'
