cmake_minimum_required(VERSION 3.30...4.0 FATAL_ERROR)

project(
  loki
  DESCRIPTION "Grafana Loki integration plugin for Tenzir"
  LANGUAGES CXX)

include(CTest)

find_package(Tenzir REQUIRED)
find_package(Arrow REQUIRED CONFIG)
find_package(protobuf CONFIG)
if (NOT protobuf_FOUND)
  find_package(Protobuf MODULE REQUIRED)
endif ()

add_library(loki-proto STATIC
            "${CMAKE_CURRENT_SOURCE_DIR}/proto/loki/push.proto")
if (NOT TENZIR_ENABLE_STATIC_EXECUTABLE)
  set_property(TARGET loki-proto PROPERTY POSITION_INDEPENDENT_CODE ON)
endif ()
target_compile_features(loki-proto PRIVATE cxx_std_20)
target_link_libraries(loki-proto PUBLIC protobuf::libprotobuf)
dependency_summary("protobuf" protobuf::libprotobuf "Dependencies")

set(PROTO_BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}")
tenzirprotobufgenerate(
  TARGET
  loki-proto
  OUT_VAR
  PROTO_GENERATED_FILES
  IMPORT_DIRS
  "${CMAKE_CURRENT_SOURCE_DIR}/proto"
  PROTOC_OUT_DIR
  "${PROTO_BINARY_DIR}")
set_source_files_properties(${PROTO_GENERATED_FILES}
                            PROPERTIES SKIP_UNITY_BUILD_INCLUSION on)
target_include_directories(loki-proto
                           PUBLIC "$<BUILD_INTERFACE:${PROTO_BINARY_DIR}>")

TenzirRegisterPlugin(
  TARGET loki
  ENTRYPOINT src/plugin.cpp
  SOURCES GLOB "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp"
  INCLUDE_DIRECTORIES include
  BUILTINS GLOB "${CMAKE_CURRENT_SOURCE_DIR}/builtins/*.cpp"
  TEST_SOURCES GLOB "${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp")

target_link_libraries(loki PRIVATE loki-proto)
if (TARGET loki-test)
  target_link_libraries(loki-test PRIVATE loki-proto)
endif ()

if (ARROW_S3)
  target_compile_definitions(loki PUBLIC TENZIR_LOKI_S3)
  if (ARROW_VERSION VERSION_GREATER_EQUAL "26.0.0")
    find_package(ArrowS3 REQUIRED CONFIG)
    if (BUILD_SHARED_LIBS)
      target_link_libraries(loki PUBLIC ArrowS3::arrow_s3_shared)
    else ()
      target_link_libraries(loki PUBLIC ArrowS3::arrow_s3_static)
    endif ()
  endif ()
endif ()

if (ARROW_GCS)
  target_compile_definitions(loki PUBLIC TENZIR_LOKI_GCS)
endif ()

if (ARROW_AZURE)
  find_package(azure-storage-blobs-cpp QUIET CONFIG)
  if (azure-storage-blobs-cpp_FOUND)
    target_compile_definitions(loki PUBLIC TENZIR_LOKI_AZURE)
    target_link_libraries(loki PUBLIC Azure::azure-storage-blobs)
  endif ()
endif ()
