cmake_minimum_required(VERSION 3.10)
project(zeta_db C CXX)

# Default to Release when no build type is specified (keeps -O3 out of Debug builds)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
    set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS Debug Release RelWithDebInfo MinSizeRel)
endif()

# Use C11 and C++14
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(BUILD_TESTING "Build the test suites (requires downloading Google Test)" ON)

# Compiler flags
add_compile_options(-Wall -Wextra)
if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang")
    set(CMAKE_C_FLAGS_RELEASE "-O3")
    set(CMAKE_CXX_FLAGS_RELEASE "-O3")
endif()

# Enable CTest
enable_testing()
include(GoogleTest)

# Include the headers directory
include_directories(include third_party/cJSON)

# Define the source files
set(SOURCES
    src/engine.c
    src/wal.c
    third_party/cJSON/cJSON.c
    src/main.c
)

# Link function helper to cleanly add threads, jemalloc, and ucontext to targets
function(target_link_allocator TARGET_NAME)
    target_link_libraries(${TARGET_NAME} PRIVATE Threads::Threads)
    if(GC_RUNTIME_LIB)
        target_link_libraries(${TARGET_NAME} PRIVATE ${GC_RUNTIME_LIB})
    endif()
    if(JEMALLOC_LIB)
        target_link_libraries(${TARGET_NAME} PRIVATE ${JEMALLOC_LIB})
    endif()
    if(UCONTEXT_LIB)
        target_link_libraries(${TARGET_NAME} PRIVATE ${UCONTEXT_LIB})
    endif()
endfunction()

# Create the executable
add_executable(${PROJECT_NAME} ${SOURCES})

# Link necessary libraries (POSIX threads for WAL and Engine)
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# Find jemalloc allocator for thread-aware, fragmentation-resistant allocations
find_library(JEMALLOC_LIB NAMES jemalloc PATHS /usr/lib/x86_64-linux-gnu /usr/local/lib /usr/lib)
if(NOT JEMALLOC_LIB)
    if(EXISTS "/usr/lib/x86_64-linux-gnu/libjemalloc.so.2")
        set(JEMALLOC_LIB "/usr/lib/x86_64-linux-gnu/libjemalloc.so.2")
    elseif(EXISTS "/usr/lib/libjemalloc.so.2")
        set(JEMALLOC_LIB "/usr/lib/libjemalloc.so.2")
    endif()
endif()

if(JEMALLOC_LIB)
    message(STATUS "Found jemalloc: ${JEMALLOC_LIB}")
else()
    message(WARNING "jemalloc not found! Falling back to standard system allocator.")
endif()

find_library(UCONTEXT_LIB NAMES ucontext PATHS /usr/lib /usr/local/lib)
if(UCONTEXT_LIB)
    message(STATUS "Found libucontext: ${UCONTEXT_LIB}")
endif()

# Optional: custom GC runtime library (override path with -DGC_RUNTIME_LIB=/path/to/lib)
set(GC_RUNTIME_LIB "" CACHE FILEPATH "Optional gc_runtime library to link")
if(NOT GC_RUNTIME_LIB)
    find_library(GC_RUNTIME_LIB_FOUND NAMES gc_runtime)
    if(GC_RUNTIME_LIB_FOUND)
        set(GC_RUNTIME_LIB ${GC_RUNTIME_LIB_FOUND})
    endif()
    unset(GC_RUNTIME_LIB_FOUND CACHE)
endif()

target_link_allocator(${PROJECT_NAME})

# Add these flags for debugging memory errors (ASan + UBSan)
option(ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
if(ENABLE_SANITIZERS)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address -fsanitize=undefined -fno-omit-frame-pointer")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=address -fsanitize=undefined -fno-omit-frame-pointer")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address -fsanitize=undefined")
endif()

if(BUILD_TESTING)
    # Fetch Google Test
    include(FetchContent)
    FetchContent_Declare(
      googletest
      URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip
    )
    # googletest's own build must not force-shared CRT etc.; keep defaults
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)

    # Engine + WAL sources shared by all engine-level tests
    set(ENGINE_TEST_SOURCES src/engine.c src/wal.c)

    # Test target
    add_executable(test_db ${ENGINE_TEST_SOURCES} tests/test_db.cpp)
    target_link_allocator(test_db)
    target_link_libraries(test_db PRIVATE gtest gtest_main)
    gtest_discover_tests(test_db)

    # Custom standalone concurrency test
    add_executable(run_concurrency_test ${ENGINE_TEST_SOURCES} tests/run_concurrency_test.cpp)
    target_link_allocator(run_concurrency_test)
    target_link_libraries(run_concurrency_test PRIVATE gtest gtest_main)
    gtest_discover_tests(run_concurrency_test)

    # Concurrency & Race Condition Stress Tests
    add_executable(test_concurrency_stress ${ENGINE_TEST_SOURCES} tests/test_concurrency_stress.cpp)
    target_link_allocator(test_concurrency_stress)
    target_link_libraries(test_concurrency_stress PRIVATE gtest gtest_main)
    gtest_discover_tests(test_concurrency_stress)

    # ACID Stress & Isolation test
    add_executable(acid_stress_test ${ENGINE_TEST_SOURCES} tests/acid_stress_test.cpp)
    target_link_allocator(acid_stress_test)
    target_link_libraries(acid_stress_test PRIVATE gtest gtest_main)
    gtest_discover_tests(acid_stress_test)

    # Crash Safety & WAL Recovery Tests
    add_executable(test_crash_safety ${ENGINE_TEST_SOURCES} tests/test_crash_safety.cpp)
    target_link_allocator(test_crash_safety)
    target_link_libraries(test_crash_safety PRIVATE gtest gtest_main)
    gtest_discover_tests(test_crash_safety)

    # OCC concurrency test
    add_executable(test_occ ${ENGINE_TEST_SOURCES} tests/test_occ.cpp)
    target_link_allocator(test_occ)
    target_link_libraries(test_occ PRIVATE gtest gtest_main)
    gtest_discover_tests(test_occ)

    # Standalone CRUD & Recovery tests
    add_executable(test_crud ${ENGINE_TEST_SOURCES} tests/test_crud.cpp)
    target_link_allocator(test_crud)
    target_link_libraries(test_crud PRIVATE gtest gtest_main)
    gtest_discover_tests(test_crud)

    # Key availability check benchmark
    add_executable(test_key_benchmark ${ENGINE_TEST_SOURCES} tests/test_key_benchmark.cpp)
    target_link_allocator(test_key_benchmark)
    target_link_libraries(test_key_benchmark PRIVATE gtest gtest_main)
    gtest_discover_tests(test_key_benchmark)

    # HTTP API Integration tests
    add_executable(test_http_api tests/test_http_api.cpp)
    target_link_libraries(test_http_api PRIVATE gtest gtest_main)
    gtest_discover_tests(test_http_api)

    # HTTP API Overflow tests
    add_executable(test_overflows tests/test_overflows.cpp)
    target_link_libraries(test_overflows PRIVATE gtest gtest_main)
    gtest_discover_tests(test_overflows)
endif()

# Bulk Loader Utility
add_executable(bulk_loader bulk_loader.c)
target_link_libraries(bulk_loader PRIVATE Threads::Threads)

# HTTP API Benchmarker
add_executable(http_benchmark http_benchmark.c)
target_link_libraries(http_benchmark PRIVATE Threads::Threads)
