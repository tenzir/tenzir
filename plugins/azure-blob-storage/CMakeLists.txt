cmake_minimum_required(VERSION 3.30...4.0 FATAL_ERROR)

project(
  azure-blob-storage
  DESCRIPTION "Azure Blob Storage plugin for Tenzir"
  LANGUAGES CXX)

include(CTest)

find_package(Tenzir REQUIRED)
if (NOT TENZIR_ENABLE_STORAGE_AZURE)
  message(
    WARNING
      "Disabling Azure Blob Storage plugin because tenzir::storage_azure is not enabled in this build."
  )
  return()
endif ()

TenzirRegisterPlugin(
  TARGET azure-blob-storage
  ENTRYPOINT src/plugin.cpp
  INCLUDE_DIRECTORIES include
  BUILTINS GLOB "${CMAKE_CURRENT_SOURCE_DIR}/builtins/*.cpp")

target_link_libraries(azure-blob-storage PUBLIC tenzir::storage_operators
                                                tenzir::storage_azure)
