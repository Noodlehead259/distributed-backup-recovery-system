cmake_minimum_required(VERSION 3.20)
project(distributed_backup_recovery_system VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra -Wpedantic)
elseif(MSVC)
    add_compile_options(/W4)
endif()

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

add_library(dbrs_common STATIC
    src/common/chunk.cpp
    src/common/config.cpp
    src/common/hash.cpp
    src/common/thread_pool.cpp
)
target_include_directories(dbrs_common PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(dbrs_common PUBLIC OpenSSL::Crypto Threads::Threads)

add_library(dbrs_storage_core STATIC
    src/storage/chunk_store.cpp
)
target_link_libraries(dbrs_storage_core PUBLIC dbrs_common)

add_executable(backup_client
    src/client/main.cpp
)
target_link_libraries(backup_client PRIVATE dbrs_common)

include(CTest)
if(BUILD_TESTING)
    find_package(GTest REQUIRED)
    include(GoogleTest)

    add_executable(unit_tests
        tests/unit/chunk_store_test.cpp
        tests/unit/chunk_test.cpp
        tests/unit/config_test.cpp
        tests/unit/hash_test.cpp
        tests/unit/thread_pool_test.cpp
    )
    target_link_libraries(unit_tests PRIVATE dbrs_common dbrs_storage_core GTest::gtest_main)
    add_test(NAME unit_tests COMMAND unit_tests)
endif()
