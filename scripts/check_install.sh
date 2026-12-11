#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Install the library to a temporary prefix and build/run an EXTERNAL project against it with
# find_package(spsc). Also checks that:
#   * the expected files are installed (headers, targets, config, version, license);
#   * a consumer asking for an incompatible major version is rejected;
#   * the library does NOT force -Wall/-Wextra/-Wpedantic onto its users.
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
prefix="$tmp/prefix"

cmake -S . -B "$tmp/build" -DCMAKE_INSTALL_PREFIX="$prefix" >/dev/null
cmake --build "$tmp/build" -j >/dev/null
cmake --install "$tmp/build" >/dev/null

fail=0
need() { if [[ -e "$prefix/$1" ]]; then echo "  installed: $1"; else echo "  MISSING:   $1"; fail=1; fi; }
echo "== installed files =="
need include/spsc/spsc_queue.hpp
need include/spsc/byte_ring.hpp
need include/spsc/mpmc_queue.hpp
need include/spsc/mpsc_fanin.hpp
need include/spsc/blocking_spsc.hpp
need include/spsc/shm.hpp
libdir="$(cd "$prefix" && find . -type d -path '*cmake/spsc' | head -1)"
need "${libdir#./}/spscConfig.cmake"
need "${libdir#./}/spscConfigVersion.cmake"
need "${libdir#./}/spscTargets.cmake"
need share/doc/spsc/LICENSE

echo "== consumer project against the installed package =="
cmake -S examples/consumer -B "$tmp/consumer" -DCMAKE_PREFIX_PATH="$prefix" >/dev/null
cmake --build "$tmp/consumer" >/dev/null
"$tmp/consumer/consumer"
if grep -Eq -- '-Wall|-Wextra|-Wpedantic' "$tmp/consumer/CMakeFiles/consumer.dir/flags.make"; then
  echo "  FAIL: the library forces warning flags on its consumers"; fail=1
else
  echo "  ok: no warning flags forced on the consumer"
fi

echo "== version compatibility =="
mkdir "$tmp/badver"
printf 'cmake_minimum_required(VERSION 3.16)\nproject(bad LANGUAGES CXX)\nfind_package(spsc 99 REQUIRED)\n' > "$tmp/badver/CMakeLists.txt"
if cmake -S "$tmp/badver" -B "$tmp/badver/b" -DCMAKE_PREFIX_PATH="$prefix" >/dev/null 2>&1; then
  echo "  FAIL: find_package(spsc 99) should have been rejected"; fail=1
else
  echo "  ok: find_package(spsc 99) rejected (installed version is 0.x)"
fi
echo; [[ $fail -eq 0 ]] && echo "install checks: all passed" || echo "install checks: FAILED"
[[ $fail -eq 0 ]]
