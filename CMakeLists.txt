cmake_minimum_required(VERSION 3.16)
project(spsc_bench LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)   # pthread_setaffinity_np needs _GNU_SOURCE (g++ defines it)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)  # -O3 -DNDEBUG; never benchmark a Debug build
endif()

option(SPSC_NATIVE "Compile with -march=native" ON)
option(SPSC_TSAN   "Build tests with ThreadSanitizer" OFF)

find_package(Threads REQUIRED)
find_package(Boost QUIET)   # header-only; optional (bench falls back via __has_include)

add_library(spsc INTERFACE)
target_include_directories(spsc INTERFACE include)
target_compile_options(spsc INTERFACE -Wall -Wextra -Wpedantic)

# ---- benchmark
add_executable(spsc_bench bench/bench.cpp)
target_link_libraries(spsc_bench PRIVATE spsc Threads::Threads)
if(Boost_FOUND)
  target_include_directories(spsc_bench PRIVATE ${Boost_INCLUDE_DIRS})
endif()
if(SPSC_NATIVE)
  target_compile_options(spsc_bench PRIVATE -march=native)
endif()

# ---- tests
enable_testing()
add_executable(spsc_tests tests/test_spsc.cpp)
target_link_libraries(spsc_tests PRIVATE spsc Threads::Threads)
if(SPSC_TSAN)
  target_compile_options(spsc_tests PRIVATE -fsanitize=thread -O1 -g)
  target_link_options(spsc_tests PRIVATE -fsanitize=thread)
endif()
add_test(NAME spsc_tests COMMAND spsc_tests)
