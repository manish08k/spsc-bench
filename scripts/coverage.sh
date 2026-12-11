#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Line and branch coverage of the header-only library (include/spsc/*.hpp), measured while running the
# unit tests, the differential model test and the shared-memory tests.
#
#   scripts/coverage.sh                        # per-file table (with the uncovered line numbers) + HTML
#   MIN_LINE_COVERAGE=90 scripts/coverage.sh   # exit 1 if line coverage of the library is below 90 %
#
# Needs g++ (gcov) and gcovr (`pip install gcovr`). HTML report: build-coverage/html/index.html
# Notes:
#  * -O0 --coverage -fprofile-update=atomic: exact counters even with several threads;
#  * the fork()ed child of the shm tests leaves via _exit(), which skips the gcov flush, so lines only that
#    child would run are attributed to the identical in-process shm-backed tests instead;
#  * branch coverage on heavily templated code is noisy (exception edges are excluded); trust lines first.
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
dir="${COVERAGE_DIR:-build-coverage}"
if ! command -v gcovr >/dev/null 2>&1; then
  echo "gcovr not found: pip install gcovr"; exit 2
fi

cmake -S . -B "$dir" -DCMAKE_BUILD_TYPE=Debug -DSPSC_NATIVE=OFF \
      -DCMAKE_CXX_FLAGS="--coverage -O0 -fprofile-update=atomic" >/dev/null
cmake --build "$dir" -j --target spsc_tests spsc_diff_tests spsc_shm_tests >/dev/null
find "$dir" -name '*.gcda' -delete          # start from zero
( cd "$dir" && ctest -R 'spsc_tests|spsc_diff_tests|spsc_shm_tests' --output-on-failure )

echo
mkdir -p "$dir/html"
# --merge-lines: a header line shared by many template instantiations counts ONCE (covered if any instantiation ran it);
# without it a 270-line header is reported as 1700 "lines" and the percentages are skewed.
# CMake's compiler-detection objects live under CMakeFiles/<version>/CompilerId*: exclude them from the search
common=(-r . --filter 'include/spsc/' --exclude-throw-branches --exclude-unreachable-branches
        --exclude-directories '.*/CompilerIdCXX.*' --object-directory "$dir"
        --merge-lines --merge-mode-functions merge-use-line-max)
gcovr "${common[@]}" --html-details "$dir/html/index.html" >/dev/null
echo "== lines (the 'Missing' column lists uncovered line numbers) =="
gcovr "${common[@]}" --print-summary
if [[ -n "${MIN_LINE_COVERAGE:-}" ]]; then
  if gcovr "${common[@]}" --fail-under-line "$MIN_LINE_COVERAGE" >/dev/null; then
    echo "line coverage >= ${MIN_LINE_COVERAGE}%: ok"
  else
    echo "line coverage BELOW ${MIN_LINE_COVERAGE}%"; exit 1
  fi
fi
echo "HTML report: $dir/html/index.html"
