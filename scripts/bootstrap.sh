#!/bin/sh
# Install the pinned toolchain inside this checkout. No sudo or Homebrew changes.
set -eu
umask 077
cd "$(dirname "$0")/.."
test "$(uname -s)-$(uname -m)" = Darwin-arm64 || {
    echo 'Use Blood 0.0.28 on PATH on other platforms.' >&2
    exit 1
}
mkdir -p .local
if test -e .local/bin; then
    .local/bin/blood --version | grep '^blood 0\.0\.28 '
    exit
fi
stage=$(mktemp -d "$PWD/.local/bootstrap.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
archive=blood-0.0.28-macos-arm64.tar.gz
digest=67037f4b13d6e8eacfd9f320dac2a02f9f6fe393263bed06d02ba281db2d9ee1
curl --proto '=https' --proto-redir '=https' -fsSL --retry 2 \
    "https://github.com/anomalyco/blood/releases/download/v0.0.28/$archive" -o "$stage/$archive"
(cd "$stage" && printf '%s  %s\n' "$digest" "$archive" | shasum -a 256 -c -)
mkdir "$stage/bin"
tar -xzf "$stage/$archive" -C "$stage/bin"
"$stage/bin/blood" --version | grep '^blood 0\.0\.28 '
mv "$stage/bin" .local/bin
