#!/usr/bin/env bash
# Prints the directory that holds the dictionaries of the analyzers `japanese` (ipadic) and `korean`
# (ko-dic), and downloads those that are not there yet: the zip files of the release of exactly the
# `lindera` version in Cargo.lock, checked against the SHA-256 below. The tests call it.
#
#   scripts/dictionary.sh [ipadic|ko-dic]...      both without an argument
#
#   DICTIONARIES      where to put them (default: target/dictionaries)
#   DICTIONARY_BASE   where the releases are (default: those of lindera on GitHub)
#
# It may run several times at once: each unpacks into a folder of its own and renames it, so nobody
# sees half a dictionary. After a change of the lindera version, add its checksums here.
# Works with the bash 3.2 and BSD tools of macOS (crates/rations/tests/shell_portability.rs).
set -euo pipefail
cd "$(dirname "$0")/.."

version="$(awk '$0 == "name = \"lindera\"" { getline; gsub(/version = |"/, ""); print }' Cargo.lock)"
top="${DICTIONARIES:-${CARGO_TARGET_DIR:-target}/dictionaries}"
base="${DICTIONARY_BASE:-https://github.com/lindera/lindera/releases/download}"

checksum() { # version/name
  case "$1" in
    7.4.2/ipadic) echo 351e03fb1b03381e61c44166dfb1b6b496c016a69d8c261b2cfe19d3a30b6446 ;;
    7.4.2/ko-dic) echo cbcedd1a3422e7361fabcd260a595b6633ff463fa2ba9f6b95b49448395c7a6f ;;
    *) echo "dictionary: no checksum for the $1 of lindera; add it to scripts/dictionary.sh" >&2; return 1 ;;
  esac
}

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

if [ $# -eq 0 ]; then set -- ipadic ko-dic; fi
mkdir -p "$top/$version"
top="$(cd "$top/$version" && pwd)"
own=""
trap 'if [ -n "$own" ]; then rm -rf "$own"; fi' EXIT
for name in "$@"; do
  expected="$(checksum "$version/$name")"
  folder="lindera-$name"
  if [ -d "$top/$folder" ]; then continue; fi
  own="$(mktemp -d "$top/.unpack.XXXXXX")"
  zip="$folder-$version.zip"
  echo "dictionary: downloading $zip" >&2
  curl -fsSL --retry 3 -o "$own/$zip" "$base/v$version/$zip"
  found="$(sha256 "$own/$zip")"
  if [ "$found" != "$expected" ]; then
    echo "dictionary: $zip has the SHA-256 $found, not $expected" >&2
    exit 1
  fi
  mkdir "$own/unpacked"
  unzip -q "$own/$zip" -d "$own/unpacked"
  # Kept for the tests of this script. First, so that who sees the folder sees it too.
  mv "$own/$zip" "$top/$zip"
  # Another run may have been faster: `mv` does not replace a folder that has files.
  mv "$own/unpacked/$folder" "$top/" 2>/dev/null || [ -d "$top/$folder" ]
  rm -rf "$own"
  own=""
done
echo "$top"
