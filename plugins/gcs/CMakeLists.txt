cmake_minimum_required(VERSION 3.30...4.0 FATAL_ERROR)

project(
  gcs
  DESCRIPTION "GCS plugin for Tenzir"
  LANGUAGES CXX)

include(CTest)

find_package(Tenzir REQUIRED)
if (NOT TENZIR_ENABLE_STORAGE_GCS)
  message(
    WARNING
      "Disabling gcs plugin because tenzir::storage_gcs is not enabled in this build."
  )
  return()
endif ()

TenzirRegisterPlugin(
  TARGET gcs
  ENTRYPOINT src/plugin.cpp
  INCLUDE_DIRECTORIES include
  BUILTINS GLOB "${CMAKE_CURRENT_SOURCE_DIR}/builtins/*.cpp")

target_link_libraries(gcs PUBLIC tenzir::storage_operators tenzir::storage_gcs)
