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
find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG QUIET)

if(gRPC_FOUND)
    set(DBRS_GRPC_TARGET gRPC::grpc++)
    set(DBRS_GRPC_PLUGIN $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
    if(TARGET protobuf::libprotobuf)
        set(DBRS_PROTOBUF_TARGET protobuf::libprotobuf)
    else()
        set(DBRS_PROTOBUF_TARGET ${Protobuf_LIBRARIES})
    endif()
    if(TARGET protobuf::protoc)
        set(DBRS_PROTOC $<TARGET_FILE:protobuf::protoc>)
    else()
        find_program(DBRS_PROTOC protoc REQUIRED)
    endif()
else()
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(GRPC REQUIRED IMPORTED_TARGET grpc++ protobuf)
    find_program(DBRS_PROTOC protoc REQUIRED)
    find_program(DBRS_GRPC_PLUGIN grpc_cpp_plugin REQUIRED)
    set(DBRS_GRPC_TARGET PkgConfig::GRPC)
    set(DBRS_PROTOBUF_TARGET ${Protobuf_LIBRARIES})
endif()

find_package(RocksDB CONFIG QUIET)
if(RocksDB_FOUND)
    if(TARGET RocksDB::rocksdb)
        set(DBRS_ROCKSDB_TARGET RocksDB::rocksdb)
    elseif(TARGET RocksDB::rocksdb-shared)
        set(DBRS_ROCKSDB_TARGET RocksDB::rocksdb-shared)
    endif()
endif()
if(NOT DEFINED DBRS_ROCKSDB_TARGET)
    find_path(ROCKSDB_INCLUDE_DIR rocksdb/db.h REQUIRED)
    find_library(ROCKSDB_LIBRARY rocksdb REQUIRED)
    add_library(dbrs_rocksdb_imported INTERFACE)
    target_include_directories(dbrs_rocksdb_imported INTERFACE "${ROCKSDB_INCLUDE_DIR}")
    target_link_libraries(dbrs_rocksdb_imported INTERFACE "${ROCKSDB_LIBRARY}")
    set(DBRS_ROCKSDB_TARGET dbrs_rocksdb_imported)
endif()

set(DBRS_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${DBRS_GENERATED_DIR}")

function(dbrs_generate_proto PROTO_NAME)
    set(PROTO_FILE "${CMAKE_CURRENT_SOURCE_DIR}/proto/${PROTO_NAME}.proto")
    set(PB_SRC "${DBRS_GENERATED_DIR}/${PROTO_NAME}.pb.cc")
    set(PB_HDR "${DBRS_GENERATED_DIR}/${PROTO_NAME}.pb.h")
    set(GRPC_SRC "${DBRS_GENERATED_DIR}/${PROTO_NAME}.grpc.pb.cc")
    set(GRPC_HDR "${DBRS_GENERATED_DIR}/${PROTO_NAME}.grpc.pb.h")

    add_custom_command(
        OUTPUT "${PB_SRC}" "${PB_HDR}" "${GRPC_SRC}" "${GRPC_HDR}"
        COMMAND ${DBRS_PROTOC}
            --grpc_out=${DBRS_GENERATED_DIR}
            --cpp_out=${DBRS_GENERATED_DIR}
            -I ${CMAKE_CURRENT_SOURCE_DIR}/proto
            --plugin=protoc-gen-grpc=${DBRS_GRPC_PLUGIN}
            ${PROTO_FILE}
        DEPENDS "${PROTO_FILE}"
        COMMENT "Generating protobuf and gRPC sources for ${PROTO_NAME}.proto"
        VERBATIM
    )

    set(${PROTO_NAME}_GENERATED_SRCS "${PB_SRC}" "${GRPC_SRC}" PARENT_SCOPE)
    set(${PROTO_NAME}_GENERATED_HDRS "${PB_HDR}" "${GRPC_HDR}" PARENT_SCOPE)
endfunction()

dbrs_generate_proto(storage)
dbrs_generate_proto(metadata)
dbrs_generate_proto(coordinator)

add_library(dbrs_common STATIC
    src/common/chunk.cpp
    src/common/config.cpp
    src/common/grpc_utils.cpp
    src/common/hash.cpp
    src/common/thread_pool.cpp
)
target_include_directories(dbrs_common PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(dbrs_common PUBLIC
    OpenSSL::Crypto
    Threads::Threads
    ${DBRS_GRPC_TARGET}
    ${DBRS_PROTOBUF_TARGET}
)

add_library(dbrs_proto STATIC
    ${storage_GENERATED_SRCS}
    ${metadata_GENERATED_SRCS}
    ${coordinator_GENERATED_SRCS}
)
target_include_directories(dbrs_proto PUBLIC "${DBRS_GENERATED_DIR}")
target_link_libraries(dbrs_proto PUBLIC ${DBRS_GRPC_TARGET} ${DBRS_PROTOBUF_TARGET})
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(dbrs_proto PRIVATE -w)
endif()

add_library(dbrs_storage STATIC
    src/storage/chunk_store.cpp
    src/storage/storage_client.cpp
    src/storage/storage_service.cpp
)
target_include_directories(dbrs_storage PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(dbrs_storage PUBLIC dbrs_common dbrs_proto)

add_library(dbrs_coordinator STATIC
    src/coordinator/coordinator_service.cpp
    src/coordinator/health_monitor.cpp
    src/coordinator/metadata_store.cpp
    src/coordinator/node_manager.cpp
    src/coordinator/placement.cpp
    src/coordinator/repair_manager.cpp
)
target_include_directories(dbrs_coordinator PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(dbrs_coordinator PUBLIC
    dbrs_common
    dbrs_proto
    dbrs_storage
    ${DBRS_ROCKSDB_TARGET}
)

add_executable(storage_node
    src/storage/main.cpp
)
target_link_libraries(storage_node PRIVATE dbrs_storage)

add_executable(coordinator
    src/coordinator/main.cpp
)
target_link_libraries(coordinator PRIVATE dbrs_coordinator)

add_library(dbrs_client STATIC
    src/client/client.cpp
)
target_include_directories(dbrs_client PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(dbrs_client PUBLIC dbrs_common dbrs_proto)

add_executable(backup_client
    src/client/main.cpp
)
target_link_libraries(backup_client PRIVATE dbrs_client)

include(CTest)
if(BUILD_TESTING)
    find_package(GTest REQUIRED)

    add_executable(unit_tests
        tests/unit/chunk_store_test.cpp
        tests/unit/chunk_test.cpp
        tests/unit/config_test.cpp
        tests/unit/hash_test.cpp
        tests/unit/metadata_store_test.cpp
        tests/unit/placement_test.cpp
        tests/unit/thread_pool_test.cpp
    )
    target_link_libraries(unit_tests PRIVATE
        dbrs_common
        dbrs_storage
        dbrs_coordinator
        GTest::gtest_main
    )
    add_test(NAME unit_tests COMMAND unit_tests)

    add_executable(integration_tests
        tests/integration/backup_restore_test.cpp
        tests/integration/coordinator_placement_test.cpp
        tests/integration/health_repair_test.cpp
        tests/integration/storage_grpc_test.cpp
    )
    target_link_libraries(integration_tests PRIVATE
        dbrs_common
        dbrs_storage
        dbrs_coordinator
        dbrs_client
        GTest::gtest_main
    )
    add_test(NAME integration_tests COMMAND integration_tests)
endif()
