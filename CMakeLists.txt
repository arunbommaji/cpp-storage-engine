cmake_minimum_required(VERSION 3.16)
project(kvstore CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")
add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)

include_directories(include)

add_library(kvstore_lib
  src/storage_engine.cpp
  src/wal.cpp
  src/lru_cache.cpp
  src/record.cpp
)
target_link_libraries(kvstore_lib PUBLIC Threads::Threads)

add_executable(kvstore_cli src/main_cli.cpp)
target_link_libraries(kvstore_cli PRIVATE kvstore_lib)

add_executable(kvstore_bench bench/bench_main.cpp)
target_link_libraries(kvstore_bench PRIVATE kvstore_lib)

add_executable(kvstore_tests tests/test_engine.cpp)
target_link_libraries(kvstore_tests PRIVATE kvstore_lib)

enable_testing()
add_test(NAME kvstore_tests COMMAND kvstore_tests)
