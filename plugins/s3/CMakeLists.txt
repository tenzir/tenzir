cmake_minimum_required(VERSION 3.30...4.0 FATAL_ERROR)

project(
  s3
  DESCRIPTION "S3 plugin for Tenzir"
  LANGUAGES CXX)

include(CTest)

find_package(Tenzir REQUIRED)
if (NOT TENZIR_ENABLE_STORAGE_S3)
  message(
    WARNING
      "Disabling S3 plugin because tenzir::storage_s3 is not enabled in this build."
  )
  return()
endif ()

TenzirRegisterPlugin(
  TARGET s3
  ENTRYPOINT src/plugin.cpp
  INCLUDE_DIRECTORIES include
  BUILTINS GLOB "${CMAKE_CURRENT_SOURCE_DIR}/builtins/*.cpp")

target_link_libraries(s3 PUBLIC tenzir::storage_operators tenzir::storage_s3)
