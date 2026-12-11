# SPDX-License-Identifier: MIT
# A tiny external project that uses the INSTALLED library: proves find_package(spsc) works and that the
# library does not force warning flags on its users (see scripts/check_install.sh).
cmake_minimum_required(VERSION 3.16)
project(spsc_consumer LANGUAGES CXX)
find_package(spsc 0.1 REQUIRED)
add_executable(consumer main.cpp)
target_link_libraries(consumer PRIVATE spsc::spsc)
