cmake_minimum_required(VERSION 3.30...4.0 FATAL_ERROR)

project(
  kafka
  DESCRIPTION "kafka plugin for Tenzir"
  LANGUAGES CXX)

include(CTest)

find_package(
  AWSSDK
  COMPONENTS core identity-management
  REQUIRED CONFIG)
find_package(Tenzir REQUIRED)

TenzirRegisterPlugin(
  TARGET kafka
  ENTRYPOINT src/plugin.cpp
  SOURCES GLOB "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp"
  BUILTINS GLOB "${CMAKE_CURRENT_SOURCE_DIR}/builtins/*.cpp"
  TEST_SOURCES GLOB "${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp"
  INCLUDE_DIRECTORIES include)

find_package(RdKafka QUIET)
if (NOT RdKafka_FOUND)
  list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
  find_package(RdKafka QUIET REQUIRED)
  list(POP_BACK CMAKE_MODULE_PATH)
endif ()

if (TENZIR_ENABLE_STATIC_EXECUTABLE)
  # The imported target omits the private dependencies of static Cyrus SASL.
  set_property(
    TARGET RdKafka::rdkafka
    APPEND
    PROPERTY INTERFACE_LINK_LIBRARIES "db")
  if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(kafka_gssapi QUIET mit-krb5-gssapi)
    if (kafka_gssapi_FOUND)
      target_link_libraries(RdKafka::rdkafka
                            INTERFACE ${kafka_gssapi_STATIC_LIBRARIES})
    endif ()
  endif ()
endif ()

dependency_summary("rdkafka" RdKafka::rdkafka++ "Dependencies")
target_link_libraries(kafka PUBLIC RdKafka::rdkafka++)

if (TARGET RdKafka::rdkafka)
  target_link_libraries(kafka PUBLIC RdKafka::rdkafka)
else ()
  get_target_property(_rdkafka_pp_location RdKafka::rdkafka++ IMPORTED_LOCATION)
  get_filename_component(_rdkafka_pp_dir "${_rdkafka_pp_location}" DIRECTORY)
  find_library(
    RDKAFKA_C_LIBRARY
    NAMES rdkafka
    HINTS "${_rdkafka_pp_dir}")
  if (NOT RDKAFKA_C_LIBRARY)
    message(
      FATAL_ERROR "Unable to locate librdkafka C library for kafka plugin")
  endif ()
  target_link_libraries(kafka PUBLIC "${RDKAFKA_C_LIBRARY}")
endif ()

target_link_libraries(kafka PUBLIC ${AWSSDK_LINK_LIBRARIES})
