# SPDX-License-Identifier: MIT
cmake_minimum_required(VERSION 3.16)
project(spsc VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)   # pthread_setaffinity_np needs _GNU_SOURCE (g++ defines it)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)  # -O3 -DNDEBUG; never benchmark a Debug build
endif()

option(SPSC_NATIVE "Compile with -march=native" ON)
option(SPSC_TSAN   "Build tests with ThreadSanitizer" OFF)
option(SPSC_ASAN   "Build tests AND benchmark with AddressSanitizer + UBSan (UB is fatal)" OFF)
option(SPSC_FUZZ   "Also build the libFuzzer target spsc_fuzz (needs clang)" OFF)
option(SPSC_FETCH_MOODYCAMEL "Download moodycamel::ConcurrentQueue (network) for the MPMC comparison" OFF)

if(SPSC_ASAN AND SPSC_TSAN)
  message(FATAL_ERROR "SPSC_ASAN and SPSC_TSAN are mutually exclusive (separate builds)")
endif()

# ASan+UBSan for a target. -UNDEBUG keeps assert() alive in Release (the invariants are worth checking);
# -fno-sanitize-recover makes the first undefined behaviour fatal instead of a scrolled-past warning.
function(spsc_asan target keep_ndebug)
  if(SPSC_ASAN)
    target_compile_options(${target} PRIVATE -fsanitize=address,undefined -fno-sanitize-recover=undefined
                                              -fno-omit-frame-pointer -g)
    if(NOT keep_ndebug)
      target_compile_options(${target} PRIVATE -O1 -UNDEBUG)
    endif()
    target_link_options(${target} PRIVATE -fsanitize=address,undefined)
  endif()
endfunction()

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
find_package(Threads REQUIRED)
find_package(Boost QUIET)   # header-only; optional (bench falls back via __has_include)

# ---- the library: header-only, exported as spsc::spsc (see the install rules at the end)
add_library(spsc INTERFACE)
add_library(spsc::spsc ALIAS spsc)
target_include_directories(spsc INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_compile_features(spsc INTERFACE cxx_std_17)
target_link_libraries(spsc INTERFACE Threads::Threads)

# ---- OUR targets: the library plus strict warnings. Kept separate so that consumers of the installed
# library are never forced to adopt -Wall -Wextra -Wpedantic.
add_library(spsc_dev INTERFACE)
target_link_libraries(spsc_dev INTERFACE spsc)
target_compile_options(spsc_dev INTERFACE -Wall -Wextra -Wpedantic)
# GCC on ARM prints an informational ABI note when a std::pair is passed/returned; harmless.
target_compile_options(spsc_dev INTERFACE $<$<CXX_COMPILER_ID:GNU>:-Wno-psabi>)

# ---- benchmark
add_executable(spsc_bench bench/bench.cpp)
target_link_libraries(spsc_bench PRIVATE spsc_dev Threads::Threads)
spsc_asan(spsc_bench TRUE)   # keep NDEBUG: the benchmark banner and numbers assume an optimised build
if(Boost_FOUND)
  target_include_directories(spsc_bench PRIVATE ${Boost_INCLUDE_DIRS})
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_link_libraries(spsc_bench PRIVATE rt)   # shm_open on old glibc
endif()
if(SPSC_NATIVE AND NOT APPLE)
  target_compile_options(spsc_bench PRIVATE -march=native)
endif()

if(SPSC_FETCH_MOODYCAMEL)
  include(FetchContent)
  FetchContent_Declare(concurrentqueue
    GIT_REPOSITORY https://github.com/cameron314/concurrentqueue.git
    GIT_TAG v1.0.4
    GIT_SHALLOW TRUE)
  FetchContent_MakeAvailable(concurrentqueue)
  target_include_directories(spsc_bench PRIVATE ${concurrentqueue_SOURCE_DIR})
endif()

# ---- tests
enable_testing()
add_executable(spsc_tests tests/test_spsc.cpp)
target_link_libraries(spsc_tests PRIVATE spsc_dev Threads::Threads)
spsc_asan(spsc_tests FALSE)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_link_libraries(spsc_tests PRIVATE rt)   # shm_open on old glibc
endif()
if(SPSC_TSAN)
  target_compile_options(spsc_tests PRIVATE -fsanitize=thread -O1 -g)
  target_link_options(spsc_tests PRIVATE -fsanitize=thread)
endif()
if(SPSC_TSAN)
  set(SPSC_STRESS_N 200000)   # TSan is ~10x slower
else()
  set(SPSC_STRESS_N 2000000)
endif()
add_test(NAME spsc_tests COMMAND spsc_tests ${SPSC_STRESS_N})

# ---- example application: asynchronous logger built on ByteRing (examples/async_logger.hpp)
add_executable(spsc_logger_demo examples/logger_demo.cpp)
target_include_directories(spsc_logger_demo PRIVATE examples)
target_link_libraries(spsc_logger_demo PRIVATE spsc_dev)
spsc_asan(spsc_logger_demo TRUE)

add_executable(spsc_logger_tests tests/test_logger.cpp)
target_include_directories(spsc_logger_tests PRIVATE examples)
target_link_libraries(spsc_logger_tests PRIVATE spsc_dev)
spsc_asan(spsc_logger_tests FALSE)
if(SPSC_TSAN)
  target_compile_options(spsc_logger_tests PRIVATE -fsanitize=thread -O1 -g)
  target_link_options(spsc_logger_tests PRIVATE -fsanitize=thread)
endif()
add_test(NAME spsc_logger_tests COMMAND spsc_logger_tests)
set_tests_properties(spsc_logger_tests PROPERTIES TIMEOUT 600)

# Differential test: every queue vs a std::deque model on random op scripts (also replays crash files).
add_executable(spsc_diff_tests tests/fuzz_queues.cpp)
target_link_libraries(spsc_diff_tests PRIVATE spsc_dev)
spsc_asan(spsc_diff_tests FALSE)
add_test(NAME spsc_diff_tests COMMAND spsc_diff_tests --iters 3000)
set_tests_properties(spsc_diff_tests PROPERTIES TIMEOUT 600)

# Coverage-guided fuzzing of the same checker:  cmake -DSPSC_FUZZ=ON -DCMAKE_CXX_COMPILER=clang++ ...
#   ./build/spsc_fuzz tests/fuzz_corpus -max_total_time=60
if(SPSC_FUZZ)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "SPSC_FUZZ needs clang (libFuzzer)")
  endif()
  add_executable(spsc_fuzz tests/fuzz_queues.cpp)
  target_compile_definitions(spsc_fuzz PRIVATE SPSC_LIBFUZZER)
  target_link_libraries(spsc_fuzz PRIVATE spsc_dev)
  target_compile_options(spsc_fuzz PRIVATE -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=undefined -O1 -g -UNDEBUG)
  target_link_options(spsc_fuzz PRIVATE -fsanitize=fuzzer,address,undefined)
endif()

add_executable(spsc_harness_tests tests/test_harness.cpp)
target_include_directories(spsc_harness_tests PRIVATE bench)
target_link_libraries(spsc_harness_tests PRIVATE spsc_dev Threads::Threads)
spsc_asan(spsc_harness_tests FALSE)
add_test(NAME spsc_harness_tests COMMAND spsc_harness_tests)

add_executable(spsc_shm_tests tests/test_shm.cpp)
target_link_libraries(spsc_shm_tests PRIVATE spsc_dev Threads::Threads)
spsc_asan(spsc_shm_tests FALSE)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_link_libraries(spsc_shm_tests PRIVATE rt)   # shm_open on old glibc
endif()
if(SPSC_TSAN)
  target_compile_options(spsc_shm_tests PRIVATE -fsanitize=thread -O1 -g)
  target_link_options(spsc_shm_tests PRIVATE -fsanitize=thread)
endif()
add_test(NAME spsc_shm_tests COMMAND spsc_shm_tests ${SPSC_STRESS_N})
set_tests_properties(spsc_shm_tests PROPERTIES TIMEOUT 600)
set_tests_properties(spsc_tests PROPERTIES TIMEOUT 900)
# Plumbing/correctness smoke test of every benchmark mode with tiny sizes (--force: works on
# 1-CPU CI boxes; the numbers are meaningless, the built-in ORDER/VERIFY checks are the point).
add_test(NAME bench_smoke COMMAND spsc_bench --force --items 30000 --reps 1 --pp-iters 2000
         --ow-msgs 2000 --gap-ns 3000 --idle-msgs 30 --idle-gap-us 1000)
set_tests_properties(bench_smoke PROPERTIES TIMEOUT 600 FAIL_REGULAR_EXPRESSION "FAILED")

# ---- install + package config: find_package(spsc) -> spsc::spsc
install(TARGETS spsc EXPORT spscTargets)
install(DIRECTORY include/spsc DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT spscTargets NAMESPACE spsc:: DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/spsc)
configure_package_config_file(cmake/spscConfig.cmake.in ${CMAKE_CURRENT_BINARY_DIR}/spscConfig.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/spsc)
write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/spscConfigVersion.cmake
  VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion ARCH_INDEPENDENT)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/spscConfig.cmake ${CMAKE_CURRENT_BINARY_DIR}/spscConfigVersion.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/spsc)
install(FILES LICENSE DESTINATION ${CMAKE_INSTALL_DOCDIR})
