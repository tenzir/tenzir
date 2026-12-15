# -- bundled dependencies ------------------------------------------------------

# TODO: Tenzir bundles robin-map in its aux directory, because we need at least
# 0.6.2, which is not widely available on package managers. We should
# investigate switching to a different map, e.g., from folly or abseil.

option(TENZIR_ENABLE_BUNDLED_ROBIN_MAP "Always use the bundled tsl-robin-map"
       "${TENZIR_ENABLE_BUNDLED_DEPENDENCIES}")
if (NOT TENZIR_ENABLE_BUNDLED_ROBIN_MAP)
  find_package(tsl-robin-map QUIET)
  if (tsl-robin-map_FOUND)
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(tsl-robin-map REQUIRED)")
    dependency_summary("robin-map" tsl::robin_map "Dependencies")
  endif ()
endif ()
if (NOT tsl-robin-map_FOUND)
  if (NOT TENZIR_ENABLE_BUNDLED_ROBIN_MAP)
    message(
      STATUS
        "Cannot find installed tsl-robin-map; falling back to bundled version")
  endif ()
  if (DEFINED CMAKE_WARN_DEPRECATED)
    set(_tenzir_prev_warn_deprecated "${CMAKE_WARN_DEPRECATED}")
  endif ()
  set(CMAKE_WARN_DEPRECATED
      OFF
      CACHE BOOL "" FORCE)
  add_subdirectory(aux/robin-map)
  if (DEFINED _tenzir_prev_warn_deprecated)
    set(CMAKE_WARN_DEPRECATED
        "${_tenzir_prev_warn_deprecated}"
        CACHE BOOL "" FORCE)
  else ()
    unset(CMAKE_WARN_DEPRECATED CACHE)
  endif ()
  unset(_tenzir_prev_warn_deprecated)
  dependency_summary("robin-map" "${CMAKE_CURRENT_SOURCE_DIR}/aux/robin-map"
                     "Dependencies")
  export(
    EXPORT tsl-robin-mapTargets
    FILE tsl-robin-mapTargets.cmake
    NAMESPACE tsl::)
  add_custom_command(
    OUTPUT "${CMAKE_BINARY_DIR}/tsl-robin-mapTargets.cmake"
    COMMAND
      ${CMAKE_COMMAND} -E create_symlink
      "${CMAKE_CURRENT_BINARY_DIR}/tsl-robin-mapTargets.cmake"
      "${CMAKE_BINARY_DIR}/tsl-robin-mapTargets.cmake"
    DEPENDS "${CMAKE_CURRENT_BINARY_DIR}/tsl-robin-mapTargets.cmake"
    COMMENT "Linking tsl-robin-map targets")
  add_custom_target(tsl-robin-map-targets-link
                    DEPENDS "${CMAKE_BINARY_DIR}/tsl-robin-mapTargets.cmake")
  install(
    EXPORT tsl-robin-mapTargets
    DESTINATION "${TENZIR_INSTALL_CMAKEDIR}/tenzir"
    NAMESPACE tsl::
    COMPONENT Development)
  string(APPEND TENZIR_EXTRA_TARGETS_FILES
         "\ninclude(\"\${CMAKE_CURRENT_LIST_DIR}/tsl-robin-mapTargets.cmake\")")
  add_dependencies(robin_map tsl-robin-map-targets-link)
  TenzirSystemizeTarget(robin_map)
endif ()

# -- flatbuffers ---------------------------------------------------------------

file(GLOB flatbuffers_schemas CONFIGURE_DEPENDS
     "${CMAKE_CURRENT_SOURCE_DIR}/fbs/*.fbs")

list(SORT flatbuffers_schemas)

TenzirCompileFlatBuffers(
  TARGET libtenzir-fbs
  SCHEMAS ${flatbuffers_schemas}
  INCLUDE_DIRECTORY "tenzir/fbs/")

# -- arrow ---------------------------------------------------------------------

find_package(Arrow REQUIRED CONFIG)
if (Arrow_VERSION_MAJOR LESS 24)
  message(
    FATAL_ERROR
      "Tenzir requires at least Arrow version 24.0, but found ${ARROW_VERSION}")
endif ()
mark_as_advanced(
  BROTLI_COMMON_LIBRARY
  BROTLI_DEC_LIBRARY
  BROTLI_ENC_LIBRARY
  LZ4_LIB
  Snappy_INCLUDE_DIR
  Snappy_LIB
  ZSTD_LIB)
string(
  APPEND
  TENZIR_FIND_DEPENDENCY_LIST
  "\nfind_package(Arrow REQUIRED CONFIG)"
  "\nmark_as_advanced("
  "\n BROTLI_COMMON_LIBRARY"
  "\n BROTLI_DEC_LIBRARY"
  "\n BROTLI_ENC_LIBRARY"
  "\n LZ4_LIB"
  "\n Snappy_INCLUDE_DIR"
  "\n Snappy_LIB"
  "\n ZSTD_LIB)")
if (BUILD_SHARED_LIBS)
  set(ARROW_LIBRARY Arrow::arrow_shared)
else ()
  set(ARROW_LIBRARY Arrow::arrow_static)
  # TODO: Missing dependency upstream. Check if still needed when updating
  # Arrow.
  target_link_libraries(
    Arrow::arrow_static
    INTERFACE Azure::azure-identity Azure::azure-storage-blobs
              Azure::azure-storage-files-datalake)
endif ()
if (ARROW_VERSION VERSION_GREATER_EQUAL "21.0.0")
  find_package(ArrowCompute REQUIRED CONFIG)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_package(ArrowCompute REQUIRED CONFIG)")
  if (BUILD_SHARED_LIBS)
    set(ARROW_COMPUTE_LIBRARY ArrowCompute::arrow_compute_shared)
  else ()
    set(ARROW_COMPUTE_LIBRARY ArrowCompute::arrow_compute_static)
  endif ()
endif ()

# -- native cloud storage SDKs (decoupled from Arrow FS) -----------------------

set(TENZIR_ENABLE_STORAGE_S3 OFF)
set(TENZIR_ENABLE_AWS_CREDENTIALS OFF)
set(_tenzir_aws_libraries "")
if (ARROW_S3)
  find_package(
    AWSSDK
    COMPONENTS s3 sts identity-management
    REQUIRED CONFIG)
  # Unconditionally, not just for a static build: tenzir/aws_credentials.hpp is
  # a public header that includes <aws/core/auth/AWSCredentialsProvider.h>, and
  # AWSSDK_LINK_LIBRARIES holds target names rather than paths. Without this,
  # consumers of a shared build get neither the include directories they need to
  # compile nor targets those names resolve to, and see a missing aws/ header or
  # a bare `-laws-cpp-sdk-s3` instead.
  string(
    APPEND
    TENZIR_FIND_DEPENDENCY_LIST
    "\nfind_package(AWSSDK COMPONENTS s3 sts identity-management REQUIRED CONFIG)"
  )
  dependency_summary("AWS SDK S3" ${AWSSDK_CORE_HEADER_FILE} "Dependencies")
  set(_tenzir_aws_libraries ${AWSSDK_LINK_LIBRARIES})
  set(TENZIR_ENABLE_AWS_CREDENTIALS ON)
  set(TENZIR_ENABLE_STORAGE_S3 ON)
else ()
  # AWSSDKConfig.cmake performs REQUIRED lookups even for a QUIET probe.
  # Discover the components individually: native S3 needs only core and S3,
  # whereas libtenzir's existing credential helpers also need STS and IAM.
  find_package(aws-cpp-sdk-core QUIET CONFIG)
  if (TARGET aws-cpp-sdk-core)
    find_package(aws-cpp-sdk-cognito-identity QUIET CONFIG)
    find_package(aws-cpp-sdk-sts QUIET CONFIG)
    find_package(aws-cpp-sdk-identity-management QUIET CONFIG)
    if (TARGET aws-cpp-sdk-cognito-identity
        AND TARGET aws-cpp-sdk-sts
        AND TARGET aws-cpp-sdk-identity-management)
      set(_tenzir_aws_libraries
          aws-cpp-sdk-identity-management aws-cpp-sdk-cognito-identity
          aws-cpp-sdk-sts aws-cpp-sdk-core)
      set(TENZIR_ENABLE_AWS_CREDENTIALS ON)
      foreach (_component IN ITEMS core cognito-identity sts
                                   identity-management)
        string(APPEND TENZIR_FIND_DEPENDENCY_LIST
               "\nfind_package(aws-cpp-sdk-${_component} REQUIRED CONFIG)")
      endforeach ()
    endif ()
    find_package(aws-cpp-sdk-s3 QUIET CONFIG)
    if (TARGET aws-cpp-sdk-s3)
      set(TENZIR_ENABLE_STORAGE_S3 ON)
      if (NOT BUILD_SHARED_LIBS)
        string(APPEND TENZIR_FIND_DEPENDENCY_LIST
               "\nfind_package(aws-cpp-sdk-s3 REQUIRED CONFIG)")
      endif ()
      dependency_summary("AWS SDK S3" aws-cpp-sdk-s3 "Dependencies")
    endif ()
  endif ()
endif ()

set(TENZIR_ENABLE_STORAGE_GCS OFF)
find_package(google_cloud_cpp_storage QUIET CONFIG)
if (google_cloud_cpp_storage_FOUND AND TARGET google-cloud-cpp::storage)
  set(TENZIR_ENABLE_STORAGE_GCS ON)
  if (NOT BUILD_SHARED_LIBS)
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(google_cloud_cpp_storage REQUIRED CONFIG)")
  endif ()
  dependency_summary("Google Cloud Storage" google-cloud-cpp::storage
                     "Dependencies")
endif ()

set(TENZIR_ENABLE_STORAGE_AZURE OFF)
if (ARROW_AZURE)
  find_package(azure-storage-blobs-cpp CONFIG REQUIRED)
  find_package(azure-identity-cpp CONFIG REQUIRED)
else ()
  find_package(azure-storage-blobs-cpp CONFIG QUIET)
  find_package(azure-identity-cpp CONFIG QUIET)
endif ()
if (azure-storage-blobs-cpp_FOUND AND azure-identity-cpp_FOUND)
  set(TENZIR_ENABLE_STORAGE_AZURE ON)
  if (NOT BUILD_SHARED_LIBS)
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(azure-storage-blobs-cpp CONFIG REQUIRED)")
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(azure-identity-cpp CONFIG REQUIRED)")
  endif ()
  dependency_summary("Azure Storage Blobs" Azure::azure-storage-blobs
                     "Dependencies")
  dependency_summary("Azure Identity" Azure::azure-identity "Dependencies")
endif ()

# -- boost ---------------------------------------------------------------------

find_package(
  Boost REQUIRED
  COMPONENTS headers
             filesystem
             url
             context
             program_options
             regex
             thread)

# -- re2 -----------------------------------------------------------------------

find_package(re2 REQUIRED)
provide_find_module(re2)

# -- ICU (Unicode case folding) ------------------------------------------------

find_package(
  ICU
  COMPONENTS uc data
  REQUIRED)

# -- reproc --------------------------------------------------------------------

find_package(reproc++ REQUIRED)

# -- libmaxminddb --------------------------------------------------------------

find_package(libmaxminddb REQUIRED)
provide_find_module(libmaxminddb)

# -- c-ares --------------------------------------------------------------------

find_package(c-ares REQUIRED)
provide_find_module(c-ares)

# -- expat (XML parsing) -------------------------------------------------------
# Use MODULE mode to avoid broken CMake config in static Nix builds

find_package(EXPAT REQUIRED MODULE)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\nfind_package(EXPAT REQUIRED MODULE)")
dependency_summary("expat" EXPAT::EXPAT "Dependencies")

# -- protobuf (OTLP receiver) --------------------------------------------------

find_package(protobuf CONFIG)
if (NOT protobuf_FOUND)
  find_package(Protobuf MODULE REQUIRED)
endif ()
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(protobuf CONFIG)"
       "\nif (NOT protobuf_FOUND)" "\n  find_package(Protobuf MODULE REQUIRED)"
       "\nendif ()")
dependency_summary("protobuf" protobuf::libprotobuf "Dependencies")

# -- gRPC (OTLP receiver) ------------------------------------------------------

find_package(gRPC 1.51 REQUIRED CONFIG)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\nfind_package(gRPC 1.51 REQUIRED CONFIG)")
dependency_summary("gRPC" gRPC::grpc++ "Dependencies")

# -- jemalloc ------------------------------------------------------------------

set(TENZIR_ALLOCATOR_NEEDS_JEMALLOC OFF)
if (TENZIR_ALLOCATOR STREQUAL "jemalloc" OR TENZIR_ALLOCATOR STREQUAL "runtime")
  set(TENZIR_ALLOCATOR_NEEDS_JEMALLOC ON)
endif ()

if (TENZIR_ALLOCATOR_NEEDS_JEMALLOC)
  find_package(jemalloc REQUIRED)
  provide_find_module(jemalloc)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(jemalloc REQUIRED)")
  dependency_summary("jemalloc" jemalloc::jemalloc_ "Dependencies")
endif ()

# -- mimalloc ------------------------------------------------------------------

set(TENZIR_ALLOCATOR_NEEDS_MIMALLOC OFF)
if (TENZIR_ALLOCATOR STREQUAL "mimalloc" OR TENZIR_ALLOCATOR STREQUAL "runtime")
  set(TENZIR_ALLOCATOR_NEEDS_MIMALLOC ON)
endif ()

if (TENZIR_ALLOCATOR_NEEDS_MIMALLOC)
  find_package(mimalloc REQUIRED CONFIG)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_package(mimalloc REQUIRED CONFIG)")
  dependency_summary("mimalloc" mimalloc "Dependencies")
endif ()

# -- libsystemd ----------------------------------------------------------------

option(TENZIR_ENABLE_JOURNALD_LOGGING
       "Build with support for native journald log output" OFF)

# -- log level -----------------------------------------------------------------

# Choose a deafult log level based on build type.
if (CMAKE_BUILD_TYPE STREQUAL Release)
  set(TENZIR_LOG_LEVEL_DEFAULT "DEBUG")
elseif (CMAKE_BUILD_TYPE STREQUAL MinSizeRel)
  set(TENZIR_LOG_LEVEL_DEFAULT "DEBUG")
elseif (CMAKE_BUILD_TYPE STREQUAL RelWithDebInfo)
  set(TENZIR_LOG_LEVEL_DEFAULT "DEBUG")
else ()
  set(TENZIR_LOG_LEVEL_DEFAULT "TRACE")
endif ()

# Make sure log level is defined and all-uppercase.
set(TENZIR_LOG_LEVEL_DOC "maximum log level available at runtime")
if (NOT TENZIR_LOG_LEVEL)
  set(TENZIR_LOG_LEVEL
      "${TENZIR_LOG_LEVEL_DEFAULT}"
      CACHE STRING "${TENZIR_LOG_LEVEL_DOC}")
elseif (NOT TENZIR_LOG_LEVEL STREQUAL "$CACHE{TENZIR_LOG_LEVEL}")
  # Override cached variable when re-running CMake.
  string(TOUPPER "${TENZIR_LOG_LEVEL}" TENZIR_LOG_LEVEL)
  set(TENZIR_LOG_LEVEL
      "${TENZIR_LOG_LEVEL}"
      CACHE STRING "${TENZIR_LOG_LEVEL_DOC}" FORCE)
endif ()

# Raise an error for invalid log levels.
set(validLogLevels
    QUIET
    ERROR
    WARNING
    INFO
    VERBOSE
    DEBUG
    TRACE)
list(FIND validLogLevels "${TENZIR_LOG_LEVEL}" logLevelIndex)
if (logLevelIndex LESS 0)
  message(FATAL_ERROR "Invalid log level: \"${TENZIR_LOG_LEVEL}\"")
endif ()

# -- libtenzir -------------------------------------------------------------------

# The builtins. These special plugins are essentially part of the libtenzir
# library, but always loaded when linking against the libtenzir_builtins library.
file(GLOB_RECURSE libtenzir_builtins_sources CONFIGURE_DEPENDS
     "${CMAKE_CURRENT_SOURCE_DIR}/builtins/*.cpp")
# A direct child of a builtin category registers a plugin. Nested sources are
# support translation units owned by the direct child matching their directory.
foreach (source IN LISTS libtenzir_builtins_sources)
  file(RELATIVE_PATH relative_source "${CMAKE_CURRENT_SOURCE_DIR}/builtins"
       "${source}")
  if (relative_source MATCHES "^([^/]+)/([^/]+)/")
    set(owner
        "${CMAKE_CURRENT_SOURCE_DIR}/builtins/${CMAKE_MATCH_1}/${CMAKE_MATCH_2}.cpp"
    )
    if (NOT EXISTS "${owner}")
      message(FATAL_ERROR "builtin support source ${source} has no owner")
    endif ()
  else ()
    file(READ "${source}" lines)
    if (NOT "${lines}" MATCHES "\n *TENZIR_REGISTER_PLUGIN *\\(.+\\) *[\n$]")
      message(FATAL_ERROR "builtin ${source} does not register as a plugin")
    endif ()
  endif ()
endforeach ()

# Embed the declarative Sigma OCSF mapping catalog. Each YAML document under
# builtins/operators/sigma/catalog/ becomes one embedded string in a
# generated translation unit that the sigma builtin parses at startup.
file(GLOB_RECURSE libtenzir_sigma_catalog_documents CONFIGURE_DEPENDS
     "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/sigma/catalog/*.yaml")
list(SORT libtenzir_sigma_catalog_documents)
set(libtenzir_sigma_catalog_output
    "${CMAKE_CURRENT_BINARY_DIR}/sigma_catalog_data.cpp")
add_custom_command(
  OUTPUT "${libtenzir_sigma_catalog_output}"
  COMMAND
    "${CMAKE_COMMAND}"
    "-DINPUT_DIR=${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/sigma/catalog"
    "-DOUTPUT=${libtenzir_sigma_catalog_output}" -P
    "${CMAKE_CURRENT_SOURCE_DIR}/../cmake/TenzirEmbedSigmaCatalog.cmake"
  DEPENDS ${libtenzir_sigma_catalog_documents}
          "${CMAKE_CURRENT_SOURCE_DIR}/../cmake/TenzirEmbedSigmaCatalog.cmake"
  COMMENT "Embedding the Sigma OCSF mapping catalog")
list(APPEND libtenzir_builtins_sources "${libtenzir_sigma_catalog_output}")

file(GLOB_RECURSE libtenzir_sources CONFIGURE_DEPENDS
     "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp"
     "${CMAKE_CURRENT_SOURCE_DIR}/include/tenzir/*.hpp")
# Storage core, provider, and operator-adapter libraries are built as separate
# targets below.
list(FILTER libtenzir_sources EXCLUDE REGEX "/src/storage(_operators)?/")
if (NOT _tenzir_aws_libraries)
  list(FILTER libtenzir_sources EXCLUDE REGEX
       "/src/(amazon|aws_credentials)[.]cpp$")
endif ()

# The shared platform client/profiler sources and their unit tests are picked
# up by the source globs, including when the deployment project is absent.
add_library(libtenzir ${libtenzir_sources})
TenzirTargetEnableTooling(libtenzir)
add_library(tenzir::libtenzir ALIAS libtenzir)

# A handful of plugins are part of libtenzir itself rather than of the builtins
# archive, because the library's own code depends on them. Enabling the builtin
# flavor of TENZIR_REGISTER_PLUGIN lets them register like any other builtin.
target_compile_definitions(libtenzir PRIVATE TENZIR_ENABLE_BUILTINS)

find_package(opentelemetry-cpp CONFIG REQUIRED COMPONENTS exporters_otlp_grpc)
string(
  APPEND
  TENZIR_FIND_DEPENDENCY_LIST
  "\nfind_package(opentelemetry-cpp CONFIG REQUIRED COMPONENTS exporters_otlp_grpc)"
)
add_library(libtenzir_builtins STATIC ${libtenzir_builtins_sources})
# Debian's OpenTelemetry SDK exports the protobuf libraries but omits their
# generated headers. Generate headers from the same system proto definitions.
find_path(otlp_proto_headers opentelemetry/proto/common/v1/common.pb.h)
if (NOT otlp_proto_headers)
  find_path(otlp_proto_root opentelemetry/proto/common/v1/common.proto REQUIRED)
  set(otlp_proto_files
      common/v1/common.proto
      resource/v1/resource.proto
      logs/v1/logs.proto
      trace/v1/trace.proto
      metrics/v1/metrics.proto
      collector/logs/v1/logs_service.proto
      collector/trace/v1/trace_service.proto
      collector/metrics/v1/metrics_service.proto)
  list(TRANSFORM otlp_proto_files
       PREPEND "${otlp_proto_root}/opentelemetry/proto/")
  set(otlp_grpc_proto_files
      "${otlp_proto_root}/opentelemetry/proto/collector/logs/v1/logs_service.proto"
      "${otlp_proto_root}/opentelemetry/proto/collector/trace/v1/trace_service.proto"
      "${otlp_proto_root}/opentelemetry/proto/collector/metrics/v1/metrics_service.proto"
  )
  set(otlp_proto_binary_dir "${CMAKE_CURRENT_BINARY_DIR}/otlp-proto")
  tenzirprotobufgenerate(
    PROTOS
    ${otlp_proto_files}
    OUT_VAR
    otlp_proto_generated_files
    IMPORT_DIRS
    "${otlp_proto_root}"
    PROTOC_OUT_DIR
    "${otlp_proto_binary_dir}")
  if (TENZIR_GRPC_CPP_PLUGIN)
    set(otlp_grpc_plugin "${TENZIR_GRPC_CPP_PLUGIN}")
  else ()
    if (NOT TARGET gRPC::grpc_cpp_plugin)
      find_program(grpc_cpp_plugin grpc_cpp_plugin REQUIRED)
      add_executable(gRPC::grpc_cpp_plugin IMPORTED)
      set_target_properties(gRPC::grpc_cpp_plugin
                            PROPERTIES IMPORTED_LOCATION "${grpc_cpp_plugin}")
    endif ()
    set(otlp_grpc_plugin "$<TARGET_FILE:gRPC::grpc_cpp_plugin>")
  endif ()
  tenzirprotobufgenerate(
    PROTOS
    ${otlp_grpc_proto_files}
    OUT_VAR
    otlp_grpc_generated_files
    LANGUAGE
    grpc
    GENERATE_EXTENSIONS
    .grpc.pb.h
    .grpc.pb.cc
    PLUGIN
    "protoc-gen-grpc=${otlp_grpc_plugin}"
    IMPORT_DIRS
    "${otlp_proto_root}"
    PROTOC_OUT_DIR
    "${otlp_proto_binary_dir}")
  add_custom_target(otlp-proto-headers DEPENDS ${otlp_proto_generated_files}
                                               ${otlp_grpc_generated_files})
  add_dependencies(libtenzir_builtins otlp-proto-headers)
  target_include_directories(libtenzir_builtins
                             PRIVATE "${otlp_proto_binary_dir}")
endif ()
set_property(
  SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/sort.cpp"
         "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/sort/sort.cpp"
         "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/sort/legacy.cpp"
  APPEND
  PROPERTY INCLUDE_DIRECTORIES
           "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/sort/include")
set_property(
  SOURCE
    "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/from_mysql.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/from_mysql/pushdown.cpp"
  APPEND
  PROPERTY INCLUDE_DIRECTORIES
           "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/from_mysql/include")
set_property(
  SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/join.cpp"
         "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/join/common.cpp"
         "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/join/finite.cpp"
         "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/join/refresh.cpp"
         "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/join/streaming.cpp"
  APPEND
  PROPERTY INCLUDE_DIRECTORIES
           "${CMAKE_CURRENT_SOURCE_DIR}/builtins/operators/join/include")
TenzirTargetEnableTooling(libtenzir_builtins)
target_compile_definitions(libtenzir_builtins PRIVATE TENZIR_ENABLE_BUILTINS)
set_property(
  SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/builtins/functions/sort.cpp"
  APPEND
  PROPERTY COMPILE_DEFINITIONS "TENZIR_BUILTIN_DEPENDENCY=sort")
set_target_properties(libtenzir_builtins PROPERTIES OUTPUT_NAME tenzir_builtins)
add_library(tenzir::libtenzir_builtins ALIAS libtenzir_builtins)

target_link_libraries(
  libtenzir
  PRIVATE libtenzir_internal
  PUBLIC gRPC::grpc++)
target_link_libraries(
  libtenzir_builtins
  PRIVATE libtenzir libtenzir_internal protobuf::libprotobuf gRPC::grpc++
          opentelemetry-cpp::proto opentelemetry-cpp::proto_grpc)

# Set the libtenzir SOVERSION to '<256 * (major + 7) + minor>.<patch>' to
# indicate that libtenzir is considered to have an unstable API and ABI. The +7
# is a remnant of Tenzir using CalVer before 2022, with the last CalVer release
# having the SOVERSION 2022.12, and it enforces that v1.0.0 has a larger
# SOVERSION than the last CalVer release.
math(EXPR TENZIR_SOVERSION_MAJOR
     "256 * (${Tenzir_VERSION_MAJOR} + 7) + ${Tenzir_VERSION_MINOR}")
set(TENZIR_SOVERSION_MINOR "${Tenzir_VERSION_PATCH}")
set_target_properties(
  libtenzir
  PROPERTIES SOVERSION "${TENZIR_SOVERSION_MAJOR}.${TENZIR_SOVERSION_MINOR}"
             OUTPUT_NAME tenzir)

target_include_directories(
  libtenzir
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/include>
         $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
         $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

# Make dlopen and dlclose available if we're building a shared library.
if (BUILD_SHARED_LIBS)
  target_link_libraries(libtenzir PUBLIC ${CMAKE_DL_LIBS})
endif ()

# Link against CAF, ignoring deprecation warnings for now.
target_link_libraries(libtenzir PUBLIC CAF::core CAF::io CAF::net CAF::openssl)
target_compile_definitions(libtenzir PUBLIC CAF_SUPPRESS_DEPRECATION_WARNINGS)

# Link against libtenzir-fbs.
target_link_libraries(libtenzir PUBLIC libtenzir-fbs)

# Link against OpenSSL
target_link_libraries(libtenzir PUBLIC OpenSSL::SSL)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(OpenSSL REQUIRED)")
dependency_summary("OpenSSL" OpenSSL::SSL "Dependencies")

# Link against yaml-cpp.
find_package(yaml-cpp 0.6.2 REQUIRED)
# We need to resolve this in find_packge(Tenzir) for because the
# libtenzir_builtins target needs to be installed for plugins.
# See the comment above `install(TARGETS` for details.
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\nfind_package(yaml-cpp 0.6.2 REQUIRED)")
if (yaml-cpp_VERSION VERSION_GREATER_EQUAL 0.8)
  target_link_libraries(libtenzir PRIVATE yaml-cpp::yaml-cpp)
  target_link_libraries(libtenzir_builtins PRIVATE yaml-cpp::yaml-cpp)
  dependency_summary("yaml-cpp" yaml-cpp::yaml-cpp "Dependencies")
else ()
  target_link_libraries(libtenzir PRIVATE yaml-cpp)
  target_link_libraries(libtenzir_builtins PRIVATE yaml-cpp)
  dependency_summary("yaml-cpp" yaml-cpp "Dependencies")
endif ()

# Link against c-ares. The core async DNS utilities live in libtenzir, while
# the legacy dns_lookup builtin still uses c-ares directly.
target_link_libraries(libtenzir PRIVATE c-ares::cares)
target_link_libraries(libtenzir_builtins PRIVATE c-ares::cares)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(c-ares REQUIRED)")
dependency_summary("c-ares" c-ares::cares "Dependencies")

# Link against expat.
target_link_libraries(libtenzir_builtins PRIVATE EXPAT::EXPAT)

# Link against jemalloc.
if (TENZIR_ALLOCATOR_NEEDS_JEMALLOC)
  target_link_libraries(libtenzir PUBLIC jemalloc::jemalloc_)
endif ()

# Link against mimalloc.
if (TENZIR_ALLOCATOR_NEEDS_MIMALLOC)
  target_link_libraries(libtenzir PUBLIC mimalloc)
endif ()

# Link against xxHash.
target_compile_definitions(
  libtenzir
  PUBLIC # Allow null pointer input when hashing data of length greater 0.
         # TODO: Remove this when requiring xxHash >= 0.8.1.
         XXH_ACCEPT_NULL_INPUT_POINTER=1)
find_package(xxhash MODULE REQUIRED)
provide_find_module(xxhash)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(xxhash REQUIRED)")
target_link_libraries(libtenzir PUBLIC xxhash::xxhash_header_only)
dependency_summary("xxHash" xxhash::xxhash_header_only "Dependencies")

# Link against libsystemd.
if (TENZIR_ENABLE_JOURNALD_LOGGING)
  find_package(systemd REQUIRED)
  target_link_libraries(libtenzir PRIVATE systemd::systemd)
  dependency_summary("libsystemd" systemd::systemd "Dependencies")
endif ()

# Link against curl.
# The FindCURL module from CMake doesn't expose the link dependencies of libcurl.a
# correctly, so we use pkg-config instead.
pkg_check_modules(PC_CURL REQUIRED IMPORTED_TARGET libcurl)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\npkg_check_modules(PC_CURL REQUIRED QUIET IMPORTED_TARGET libcurl)")
target_link_libraries(libtenzir PUBLIC PkgConfig::PC_CURL)
# The static curl library we use on macOS depends on SystemConfiguration, but
# that dependency is missing from the pkg-config file, so we insert it here as a
# work around.
if (CMAKE_SYSTEM_NAME STREQUAL "Darwin" AND PC_CURL_CFLAGS MATCHES
                                            ".*CURL_STATICLIB.*")
  find_library(SystemConfiguration SystemConfiguration REQUIRED)
  mark_as_advanced(SystemConfiguration)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_library(SystemConfiguration SystemConfiguration REQUIRED)")
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nmark_as_advanced(SystemConfiguration)")
  target_link_libraries(libtenzir PUBLIC ${SystemConfiguration})
endif ()
dependency_summary("CURL" PkgConfig::PC_CURL "Dependencies")

# Link against fmt.
find_package(fmt 10.0.0 REQUIRED)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(fmt 10.0.0 REQUIRED)")
target_link_libraries(libtenzir PUBLIC fmt::fmt)
dependency_summary("fmt" fmt::fmt "Dependencies")

target_compile_definitions(libtenzir PUBLIC SPDLOG_FMT_EXTERNAL)
find_package(spdlog 1.5.0 REQUIRED)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\nfind_package(spdlog 1.5.0 REQUIRED)")
target_link_libraries(libtenzir PUBLIC spdlog::spdlog)
dependency_summary("spdlog" spdlog::spdlog "Dependencies")

# Link against simdjson
option(TENZIR_ENABLE_BUNDLED_SIMDJSON "Use the simdjson submodule"
       "${TENZIR_ENABLE_BUNDLED_DEPENDENCIES}")

unset(_tenzir_bundled_simdjson)
if (NOT TENZIR_ENABLE_BUNDLED_SIMDJSON)
  find_package(simdjson QUIET)
  if (simdjson_FOUND AND simdjson_VERSION VERSION_LESS 4.0)
    message(FATAL_ERROR "simdjson >= 4.0 required; found ${simdjson_VERSION}")
  endif ()
  dependency_summary("simdjson" simdjson::simdjson "Dependencies")
endif ()
if (NOT simdjson_FOUND)
  if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/aux/simdjson/CMakeLists.txt")
    message(
      FATAL_ERROR
        "simdjson library not found. Initialize the libtenzir/aux/simdjson submodule"
    )
  endif ()
  # This parallelizes lookahead for structure validation in one additional
  # thread, which is generally a good thing to have.
  set(SIMDJSON_ENABLE_THREADS
      ON
      CACHE BOOL "")
  set(SIMDJSON_GOOGLE_BENCHMARKS
      OFF
      CACHE BOOL "")
  set(SIMDJSON_COMPETITION
      OFF
      CACHE BOOL "")
  set(SIMDJSON_ALLOW_DOWNLOADS
      OFF
      CACHE BOOL "")
  set(SIMDJSON_ENABLE_FUZZING
      OFF
      CACHE BOOL "")
  set(SIMDJSON_ENABLE_DEVELOPER_MODE
      OFF
      CACHE BOOL "")
  set(SIMDJSON_SINGLEHEADER
      ON
      CACHE BOOL "")
  add_subdirectory(aux/simdjson)
  export(
    EXPORT simdjsonTargets
    FILE simdjsonTargets.cmake
    NAMESPACE simdjson::)
  set(_tenzir_bundled_simdjson "simdjson")
  add_custom_command(
    OUTPUT "${CMAKE_BINARY_DIR}/simdjsonTargets.cmake"
    COMMAND
      "${CMAKE_COMMAND}" -E create_symlink
      "${CMAKE_CURRENT_BINARY_DIR}/simdjsonTargets.cmake"
      "${CMAKE_BINARY_DIR}/simdjsonTargets.cmake"
    DEPENDS "${CMAKE_CURRENT_BINARY_DIR}/simdjsonTargets.cmake"
    COMMENT "Linking simdjson targets")
  add_custom_target(simdjson-targets-link
                    DEPENDS "${CMAKE_BINARY_DIR}/simdjsonTargets.cmake")
  TenzirSystemizeTarget(simdjson)
  add_dependencies(simdjson simdjson-targets-link)
  dependency_summary("simdjson" "${CMAKE_CURRENT_SOURCE_DIR}/aux/simdjson"
                     "Dependencies")
  # Ensure bundled simdjson includes come before system includes to avoid
  # conflicts with system-installed simdjson headers.
  target_include_directories(
    libtenzir SYSTEM BEFORE
    PUBLIC "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/aux/simdjson/include>"
  )
endif ()
target_link_libraries(libtenzir PUBLIC simdjson::simdjson)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(simdjson REQUIRED)")

# Link against robin-map.
target_link_libraries(libtenzir PUBLIC tsl::robin_map)
# This is broken for the bundled robin-map, so we special-case it above.
# dependency_summary("robin-map" tsl::robin_map "Dependencies")

# Link against libmaxminddb.
target_link_libraries(libtenzir PUBLIC maxminddb::maxminddb)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(libmaxminddb)")
dependency_summary("libmaxminddb" maxminddb::maxminddb "Dependencies")

# Link against Apache Arrow.
target_link_libraries(libtenzir PUBLIC ${ARROW_LIBRARY}
                                       ${ARROW_COMPUTE_LIBRARY})
dependency_summary("Apache Arrow" ${ARROW_LIBRARY} "Dependencies")

# The public credential helpers require the SDK. With a partial SDK, the
# process-wide lazy SDK guard still needs core even if the helpers are absent.
if (_tenzir_aws_libraries)
  target_link_libraries(libtenzir PUBLIC ${_tenzir_aws_libraries})
elseif (TARGET aws-cpp-sdk-core)
  target_link_libraries(libtenzir PRIVATE aws-cpp-sdk-core)
  if (NOT BUILD_SHARED_LIBS)
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(aws-cpp-sdk-core REQUIRED CONFIG)")
  endif ()
else ()
  target_compile_definitions(libtenzir PRIVATE TENZIR_NO_AWS_SDK)
endif ()
if (ARROW_S3 AND ARROW_VERSION VERSION_GREATER_EQUAL "26.0.0")
  find_package(ArrowS3 REQUIRED CONFIG)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_package(ArrowS3 REQUIRED CONFIG)")
  if (BUILD_SHARED_LIBS)
    target_link_libraries(libtenzir PUBLIC ArrowS3::arrow_s3_shared)
  else ()
    target_link_libraries(libtenzir PUBLIC ArrowS3::arrow_s3_static)
  endif ()
endif ()

# Link against Azure SDK (for direct Azure blob deletion without directory markers).
if (ARROW_AZURE)
  target_link_libraries(libtenzir PRIVATE Azure::azure-storage-blobs
                                          Azure::azure-identity)
endif ()

# Link against Boost.
target_link_libraries(
  libtenzir
  PUBLIC Boost::headers
         Boost::filesystem
         Boost::url
         Boost::context
         Boost::program_options
         Boost::regex
         Boost::thread)
string(
  APPEND
  TENZIR_FIND_DEPENDENCY_LIST
  "\nfind_package(Boost REQUIRED COMPONENTS headers filesystem url context program_options regex thread)"
)
dependency_summary("Boost" Boost::headers "Dependencies")

# Link against re2.
target_link_libraries(libtenzir PUBLIC re2::re2)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(re2 REQUIRED)")
dependency_summary("re2" re2::re2 "Dependencies")

# Link against Abseil's time zone support, which `TimeZone` wraps. Abseil is
# already a dependency of re2.
find_package(absl CONFIG REQUIRED)
target_link_libraries(libtenzir PRIVATE absl::time)
# A time zone database to prefer over the system one where it exists, such as
# the tzdata of a Nix build. It also serves Nix sandboxes and container images
# without a system database.
set(TENZIR_ZONEINFO_DIR
    ""
    CACHE PATH "Preferred time zone database directory")
if (TENZIR_ZONEINFO_DIR)
  set_property(
    SOURCE src/time_zone.cpp
    APPEND
    PROPERTY COMPILE_DEFINITIONS
             "TENZIR_ZONEINFO_DIR=\"${TENZIR_ZONEINFO_DIR}\"")
endif ()
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\nfind_package(absl CONFIG REQUIRED)")

# Link against ICU for Unicode case folding. The `data` component carries
# ICU's data symbols (`icudt*_dat`) that `libicuuc.a` references, which the
# static link requires.
target_link_libraries(libtenzir PRIVATE ICU::uc ICU::data)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST
       "\nfind_package(ICU COMPONENTS uc data REQUIRED)")
dependency_summary("ICU" ICU::uc "Dependencies")

# Link against folly.
if (TENZIR_ENABLE_BUNDLED_FACEBOOK_LIBS)
  # Use BUILD_LOCAL_INTERFACE to keep the bundled Facebook libs visible in the
  # local build tree but invisible in export()/install(EXPORT), avoiding a
  # cascade of internal targets leaking into the TenzirTargets export set.
  target_link_libraries(libtenzir PUBLIC $<BUILD_LOCAL_INTERFACE:Folly::folly>)
else ()
  target_link_libraries(libtenzir PUBLIC Folly::folly)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_package(glog CONFIG REQUIRED)")
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(folly REQUIRED)")
endif ()
# Ensure Folly's own headers are preferred over system includes to avoid
# ABI/constructor mismatches from mixed folly installations.
get_target_property(_tenzir_folly_include_dirs Folly::folly
                    INTERFACE_INCLUDE_DIRECTORIES)
if (_tenzir_folly_include_dirs)
  target_include_directories(libtenzir BEFORE
                             PRIVATE ${_tenzir_folly_include_dirs})
  target_include_directories(libtenzir_builtins BEFORE
                             PRIVATE ${_tenzir_folly_include_dirs})
endif ()
if (NOT TARGET proxygen::proxygen_coro_client)
  message(FATAL_ERROR "No supported proxygen target found")
endif ()
set(_tenzir_proxygen_target proxygen::proxygen_coro_client)
if (TARGET proxygen::proxygen_coro_server)
  set(_tenzir_proxygen_server_target proxygen::proxygen_coro_server)
endif ()
# Ensure bundled Facebook library headers win over Homebrew headers. The
# bundled target comes from add_subdirectory(... SYSTEM), so letting its usage
# requirements propagate directly places some include roots after
# /opt/homebrew/include in Clang's effective search order. Add the vendored
# roots explicitly so they remain the effective first match.
if (TENZIR_ENABLE_BUNDLED_FACEBOOK_LIBS)
  target_include_directories(
    libtenzir BEFORE
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/proxygen"
            "${CMAKE_CURRENT_BINARY_DIR}/aux/facebook/proxygen/generated"
            "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/mvfst"
            "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/wangle"
            "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/fizz"
            "${CMAKE_CURRENT_BINARY_DIR}/aux/facebook/fizz/fizz/generated")
  target_include_directories(
    libtenzir_builtins BEFORE
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/proxygen"
            "${CMAKE_CURRENT_BINARY_DIR}/aux/facebook/proxygen/generated"
            "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/mvfst"
            "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/wangle"
            "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/fizz"
            "${CMAKE_CURRENT_BINARY_DIR}/aux/facebook/fizz/fizz/generated")
endif ()
# proxygen_utils_trace references symbols from proxygen_utils_trace_event_types
# without declaring the dependency. Naming that archive on a consumer's own link
# line does not fix it: the linker scans archives once, in order, and reaches
# the one that defines the symbols before the one that references them, so it
# extracts nothing and the reference stays undefined. Declare the missing edge
# on the target instead, which is what lets CMake order the two correctly for
# every consumer. The bundled build has un-namespaced targets, an installed
# proxygen the namespaced ones.
if (TARGET proxygen_utils_trace)
  set(_tenzir_proxygen_trace_target proxygen_utils_trace)
  set(_tenzir_proxygen_trace_types_target proxygen_utils_trace_event_types)
elseif (TARGET proxygen::proxygen_utils_trace)
  set(_tenzir_proxygen_trace_target proxygen::proxygen_utils_trace)
  set(_tenzir_proxygen_trace_types_target
      proxygen::proxygen_utils_trace_event_types)
else ()
  message(FATAL_ERROR "No supported proxygen trace target found")
endif ()
if (NOT TARGET ${_tenzir_proxygen_trace_types_target})
  message(FATAL_ERROR "No supported proxygen trace event types target found")
endif ()
set_property(
  TARGET ${_tenzir_proxygen_trace_target}
  APPEND
  PROPERTY INTERFACE_LINK_LIBRARIES ${_tenzir_proxygen_trace_types_target})
target_link_libraries(libtenzir PRIVATE ${_tenzir_proxygen_target})
if (_tenzir_proxygen_server_target)
  target_link_libraries(libtenzir PRIVATE ${_tenzir_proxygen_server_target})
endif ()
# For the bundled case libtenzir_builtins is a static library whose private
# deps would normally propagate into the export set. BUILD_LOCAL_INTERFACE
# prevents that.
if (TENZIR_ENABLE_BUNDLED_FACEBOOK_LIBS)
  target_link_libraries(
    libtenzir_builtins
    PRIVATE $<BUILD_LOCAL_INTERFACE:${_tenzir_proxygen_target}>)
  if (_tenzir_proxygen_server_target)
    target_link_libraries(
      libtenzir_builtins
      PRIVATE $<BUILD_LOCAL_INTERFACE:${_tenzir_proxygen_server_target}>)
  endif ()
else ()
  # System proxygen is a shared package, so its targets do leak into the export
  # set as `$<LINK_ONLY:...>`. Declare the dependency so that consumers of the
  # installed package can recreate those imported targets.
  target_link_libraries(libtenzir_builtins PRIVATE ${_tenzir_proxygen_target})
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_package(proxygen REQUIRED CONFIG)")
  if (_tenzir_proxygen_server_target)
    target_link_libraries(libtenzir_builtins
                          PRIVATE ${_tenzir_proxygen_server_target})
  endif ()
endif ()
if (TENZIR_ENABLE_BUNDLED_FACEBOOK_LIBS)
  foreach (_tenzir_proxygen_usage_target IN
           ITEMS ${_tenzir_proxygen_target} ${_tenzir_proxygen_server_target})
    get_target_property(_tenzir_proxygen_aliased_target
                        ${_tenzir_proxygen_usage_target} ALIASED_TARGET)
    if (_tenzir_proxygen_aliased_target)
      set(_tenzir_proxygen_usage_target ${_tenzir_proxygen_aliased_target})
    endif ()
    target_include_directories(
      ${_tenzir_proxygen_usage_target} BEFORE
      INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/proxygen"
                "${CMAKE_CURRENT_BINARY_DIR}/aux/facebook/proxygen/generated"
                "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/mvfst"
                "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/wangle"
                "${CMAKE_CURRENT_SOURCE_DIR}/aux/facebook/fizz"
                "${CMAKE_CURRENT_BINARY_DIR}/aux/facebook/fizz/fizz/generated")
  endforeach ()
  unset(_tenzir_proxygen_usage_target)
  unset(_tenzir_proxygen_aliased_target)
endif ()
# gflags is a transitive dependency of glog (used by folly). We must re-export
# find_package(gflags) so that plugins can resolve the gflags_shared cmake
# target that appears in the exported transitive link libraries.
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(gflags QUIET)")

# Link against reproc.
target_link_libraries(libtenzir PUBLIC reproc++)
string(APPEND TENZIR_FIND_DEPENDENCY_LIST "\nfind_package(reproc++ REQUIRED)")
dependency_summary("reproc++" reproc++ "Dependencies")

unset(_tenzir_bundled_pfs)
if (${CMAKE_SYSTEM_NAME} STREQUAL "Linux")
  option(TENZIR_ENABLE_BUNDLED_PFS "Use the pfs submodule"
         "${TENZIR_ENABLE_BUNDLED_DEPENDENCIES}")
  if (NOT TENZIR_ENABLE_BUNDLED_PFS)
    find_package(pfs CONFIG)
  endif ()
  if (NOT pfs_FOUND)
    if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/aux/pfs/CMakeLists.txt")
      message(FATAL_ERROR "pfs library not found, either use -Dpfs_DIR=... or"
                          " initialize the libtenzir/aux/pfs submodule")
    endif ()
    add_subdirectory(aux/pfs)
    export(
      EXPORT pfsTargets
      FILE pfs-config.cmake
      NAMESPACE pfs::)
    set(_tenzir_bundled_pfs "pfs")
    dependency_summary("pfs" "${CMAKE_CURRENT_SOURCE_DIR}/aux/pfs"
                       "Dependencies")
  else ()
    dependency_summary("pfs" pfs "Dependencies")
  endif ()
  target_link_libraries(libtenzir PRIVATE pfs)
endif ()

find_package(libbacktrace)
if (TARGET libbacktrace::libbacktrace)
  target_link_libraries(libtenzir PRIVATE libbacktrace::libbacktrace)
endif ()

if (LINUX)
  find_package(Boost COMPONENTS stacktrace_backtrace)
  # Use a compiled stacktrace_backtrace if available, otherwise use header only
  # mode.
  if (TARGET Boost::stacktrace_backtrace)
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(Boost REQUIRED COMPONENTS stacktrace_backtrace)")
    set(TENZIR_USE_BOOST_STACKTRACE_LINK 1)
    set(TENZIR_USE_BOOST_STACKTRACE_BACKTRACE 0)
    target_link_libraries(libtenzir PUBLIC Boost::stacktrace_backtrace)
  else ()
    find_package(libbacktrace REQUIRED)
    string(APPEND TENZIR_FIND_DEPENDENCY_LIST
           "\nfind_package(libbacktrace REQUIRED)")
    # libbacktrace has no CMake config, so consumers of the installed package
    # need our find module to resolve the dependency declared above.
    provide_find_module(libbacktrace)
    set(TENZIR_USE_BOOST_STACKTRACE_LINK 0)
    set(TENZIR_USE_BOOST_STACKTRACE_BACKTRACE 1)
    target_link_libraries(libtenzir PUBLIC libbacktrace::libbacktrace)
  endif ()
else ()
  find_package(Boost COMPONENTS stacktrace_basic)
  string(APPEND TENZIR_FIND_DEPENDENCY_LIST
         "\nfind_package(Boost REQUIRED COMPONENTS stacktrace_basic)")
  set(TENZIR_USE_BOOST_STACKTRACE_LINK 1)
  set(TENZIR_USE_BOOST_STACKTRACE_BACKTRACE 0)
  target_link_libraries(libtenzir PUBLIC Boost::stacktrace_basic)
endif ()

if (NOT APPLE)
  target_link_libraries(libtenzir PRIVATE atomic)
  target_link_libraries(libtenzir_builtins PRIVATE atomic)
endif ()

# Configure options-dependent code files.
if (TENZIR_ENABLE_RELOCATABLE_INSTALLATIONS)
  configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/src/detail/installdirs_relocatable.cpp.in"
    "${CMAKE_CURRENT_BINARY_DIR}/src/detail/installdirs.cpp" @ONLY)
else ()
  configure_file("${CMAKE_CURRENT_SOURCE_DIR}/src/detail/installdirs.cpp.in"
                 "${CMAKE_CURRENT_BINARY_DIR}/src/detail/installdirs.cpp" @ONLY)
endif ()

configure_file("${CMAKE_CURRENT_SOURCE_DIR}/include/tenzir/config.hpp.in"
               "${CMAKE_CURRENT_BINARY_DIR}/include/tenzir/config.hpp")

configure_file(
  "${CMAKE_CURRENT_SOURCE_DIR}/include/tenzir/allocator_config.hpp.in"
  "${CMAKE_CURRENT_BINARY_DIR}/include/tenzir/allocator_config.hpp")

if (CMAKE_BUILD_TYPE)
  set(TENZIR_BUILD_TYPE "${CMAKE_BUILD_TYPE}")
elseif (CMAKE_CONFIGURATION_TYPES)
  list(JOIN CMAKE_CONFIGURATION_TYPES " " TENZIR_BUILD_TYPE)
  string(PREPEND TENZIR_BUILD_TYPE "Multi-Config: ")
else ()
  message(FATAL_ERROR "Failed to detect build or configuration types")
endif ()

if (DEFINED TENZIR_VERSION_BUILD_METADATA_BACKUP)
  set(set_tenzir_version_build_metadata
      "set(TENZIR_VERSION_BUILD_METADATA \"${TENZIR_VERSION_BUILD_METADATA_BACKUP}\")"
  )
endif ()
if (DEFINED TENZIR_VERSION_SUFFIX)
  set(set_tenzir_version_suffix
      "set(TENZIR_VERSION_SUFFIX \"${TENZIR_VERSION_SUFFIX}\")")
endif ()
# A tag passed in stays; one computed from the sources is computed again on
# every build, since editing them does not configure again.
if (DEFINED TENZIR_SOURCE_TAG_BACKUP)
  set(set_tenzir_source_tag
      "set(TENZIR_SOURCE_TAG \"${TENZIR_SOURCE_TAG_BACKUP}\")")
endif ()

file(
  WRITE "${CMAKE_CURRENT_BINARY_DIR}/update-config.cmake"
  "\
  get_filename_component(CMAKE_MODULE_PATH
    \"${CMAKE_CURRENT_SOURCE_DIR}/../cmake\" ABSOLUTE)
  ${set_tenzir_version_build_metadata}
  ${set_tenzir_version_suffix}
  ${set_tenzir_source_tag}
  set(Tenzir_VERSION_MAJOR \"${Tenzir_VERSION_MAJOR}\")
  set(Tenzir_VERSION_MINOR \"${Tenzir_VERSION_MINOR}\")
  set(Tenzir_VERSION_PATCH \"${Tenzir_VERSION_PATCH}\")
  set(TENZIR_BUILD_TYPE \"${TENZIR_BUILD_TYPE}\")
  set(TENZIR_ENABLE_ASSERTIONS \"${TENZIR_ENABLE_ASSERTIONS}\")
  set(TENZIR_ENABLE_ASAN \"${TENZIR_ENABLE_ASAN}\")
  set(TENZIR_ENABLE_UBSAN \"${TENZIR_ENABLE_UBSAN}\")
  include(TenzirVersion)
  configure_file(\"${CMAKE_CURRENT_SOURCE_DIR}/src/config.cpp.in\"
                 \"${CMAKE_CURRENT_BINARY_DIR}/src/config.cpp\")")

unset(set_tenzir_version_build_metadata)
unset(set_tenzir_version_suffix)
unset(set_tenzir_source_tag)

# Re-run the version generation script on every build so git-derived build
# metadata, including the dirty suffix, and the source tag stay current. The configure_file() in
# update-config.cmake only updates config.cpp when the contents actually change.
add_custom_target(
  libtenzir_update_config
  BYPRODUCTS "${CMAKE_CURRENT_BINARY_DIR}/src/config.cpp"
  COMMAND ${CMAKE_COMMAND} -P "${CMAKE_CURRENT_BINARY_DIR}/update-config.cmake"
  DEPENDS "${CMAKE_CURRENT_BINARY_DIR}/update-config.cmake"
          "${CMAKE_CURRENT_SOURCE_DIR}/src/config.cpp.in"
          "${CMAKE_CURRENT_SOURCE_DIR}/../cmake/TenzirVersion.cmake"
          "${CMAKE_CURRENT_SOURCE_DIR}/../version.json")

target_sources(
  libtenzir
  PRIVATE "${CMAKE_CURRENT_BINARY_DIR}/include/tenzir/config.hpp"
          "${CMAKE_CURRENT_BINARY_DIR}/include/tenzir/allocator_config.hpp"
          "${CMAKE_CURRENT_BINARY_DIR}/src/config.cpp"
          "${CMAKE_CURRENT_BINARY_DIR}/src/detail/installdirs.cpp")
add_dependencies(libtenzir libtenzir_update_config)

tenzirconfigurepchreuse(
  libtenzir
  BINARY_DIR
  "${CMAKE_CURRENT_BINARY_DIR}"
  DONOR_TARGET
  libtenzir__pch
  SOURCE_TARGET
  libtenzir)
tenzirconfigurepchreuse(
  libtenzir_builtins
  BINARY_DIR
  "${CMAKE_CURRENT_BINARY_DIR}"
  DONOR_TARGET
  libtenzir_builtins__pch
  SOURCE_TARGET
  libtenzir_builtins)

# TODO: Should we move the bundled schemas to libtenzir?
if (TARGET tenzir-schema)
  add_dependencies(libtenzir tenzir-schema)
endif ()

# Runtime dependencies for the python operator.
if (TARGET tenzir-python-wheel)
  add_dependencies(libtenzir tenzir-python-wheel)
endif ()

# -- tenzir::storage -----------------------------------------------------------

add_library(
  libtenzir_storage
  src/storage/async_object_store.cpp
  src/storage/error.cpp
  src/storage/http.cpp
  src/storage/memory.cpp
  src/storage/object_store.cpp
  src/storage/retry.cpp
  src/storage/types.cpp)
TenzirTargetEnableTooling(libtenzir_storage)
set_target_properties(
  libtenzir_storage
  PROPERTIES SOVERSION "${TENZIR_SOVERSION_MAJOR}.${TENZIR_SOVERSION_MINOR}"
             OUTPUT_NAME tenzir_storage
             EXPORT_NAME storage)
add_library(tenzir::storage ALIAS libtenzir_storage)
target_link_libraries(
  libtenzir_storage
  PUBLIC libtenzir
  PRIVATE libtenzir_internal)
set(_tenzir_storage_targets libtenzir_storage)

add_library(
  libtenzir_storage_operators
  src/storage_operators/object_store_operator.cpp
  src/storage_operators/storage_auth.cpp
  src/storage_operators/storage_diagnostics.cpp
  src/storage_operators/storage_uri.cpp)
TenzirTargetEnableTooling(libtenzir_storage_operators)
set_target_properties(
  libtenzir_storage_operators
  PROPERTIES SOVERSION "${TENZIR_SOVERSION_MAJOR}.${TENZIR_SOVERSION_MINOR}"
             OUTPUT_NAME tenzir_storage_operators
             EXPORT_NAME storage_operators)
add_library(tenzir::storage_operators ALIAS libtenzir_storage_operators)
target_link_libraries(
  libtenzir_storage_operators
  PUBLIC libtenzir_storage
  PRIVATE libtenzir_internal)
target_compile_definitions(
  libtenzir_storage_operators
  PRIVATE
    "TENZIR_ENABLE_AWS_CREDENTIALS=$<BOOL:${TENZIR_ENABLE_AWS_CREDENTIALS}>")
target_link_libraries(libtenzir_builtins PUBLIC libtenzir_storage_operators)
list(APPEND _tenzir_storage_targets libtenzir_storage_operators)

if (TENZIR_ENABLE_STORAGE_S3)
  add_library(libtenzir_storage_s3 src/storage/s3.cpp)
  TenzirTargetEnableTooling(libtenzir_storage_s3)
  set_target_properties(
    libtenzir_storage_s3
    PROPERTIES SOVERSION "${TENZIR_SOVERSION_MAJOR}.${TENZIR_SOVERSION_MINOR}"
               OUTPUT_NAME tenzir_storage_s3
               EXPORT_NAME storage_s3)
  add_library(tenzir::storage_s3 ALIAS libtenzir_storage_s3)
  # Shared AWS SDK targets do not propagate core to direct consumers.
  if (TARGET aws-cpp-sdk-s3 AND TARGET aws-cpp-sdk-core)
    set(_tenzir_storage_s3_sdk aws-cpp-sdk-s3 aws-cpp-sdk-core)
  elseif (TARGET AWS::aws-cpp-sdk-s3 AND TARGET AWS::aws-cpp-sdk-core)
    set(_tenzir_storage_s3_sdk AWS::aws-cpp-sdk-s3 AWS::aws-cpp-sdk-core)
  else ()
    set(_tenzir_storage_s3_sdk ${AWSSDK_LINK_LIBRARIES})
  endif ()
  target_link_libraries(
    libtenzir_storage_s3
    PUBLIC libtenzir_storage
    PRIVATE libtenzir_internal ${_tenzir_storage_s3_sdk})
  unset(_tenzir_storage_s3_sdk)
  list(APPEND _tenzir_storage_targets libtenzir_storage_s3)
endif ()

if (TENZIR_ENABLE_STORAGE_GCS)
  add_library(libtenzir_storage_gcs src/storage/gcs.cpp)
  TenzirTargetEnableTooling(libtenzir_storage_gcs)
  set_target_properties(
    libtenzir_storage_gcs
    PROPERTIES SOVERSION "${TENZIR_SOVERSION_MAJOR}.${TENZIR_SOVERSION_MINOR}"
               OUTPUT_NAME tenzir_storage_gcs
               EXPORT_NAME storage_gcs)
  add_library(tenzir::storage_gcs ALIAS libtenzir_storage_gcs)
  target_link_libraries(
    libtenzir_storage_gcs
    PUBLIC libtenzir_storage
    PRIVATE libtenzir_internal google-cloud-cpp::storage)
  list(APPEND _tenzir_storage_targets libtenzir_storage_gcs)
endif ()

if (TENZIR_ENABLE_STORAGE_AZURE)
  add_library(libtenzir_storage_azure src/storage/azure.cpp)
  TenzirTargetEnableTooling(libtenzir_storage_azure)
  set_target_properties(
    libtenzir_storage_azure
    PROPERTIES SOVERSION "${TENZIR_SOVERSION_MAJOR}.${TENZIR_SOVERSION_MINOR}"
               OUTPUT_NAME tenzir_storage_azure
               EXPORT_NAME storage_azure)
  add_library(tenzir::storage_azure ALIAS libtenzir_storage_azure)
  target_link_libraries(
    libtenzir_storage_azure
    PUBLIC libtenzir_storage
    PRIVATE libtenzir_internal Azure::azure-storage-blobs Azure::azure-identity)
  list(APPEND _tenzir_storage_targets libtenzir_storage_azure)
endif ()

if (_tenzir_folly_include_dirs)
  foreach (_tenzir_storage_target IN LISTS _tenzir_storage_targets)
    target_include_directories(${_tenzir_storage_target} BEFORE
                               PRIVATE ${_tenzir_folly_include_dirs})
  endforeach ()
  unset(_tenzir_storage_target)
endif ()

# Install libtenzir in PREFIX/lib and headers in PREFIX/include/tenzir. We also
# install the static libtenzir_builtins archive for development targets because
# the plugin unit test binaries need to be able to link against it.
install(
  TARGETS libtenzir libtenzir_builtins ${_tenzir_storage_targets}
          ${_tenzir_bundled_simdjson} ${_tenzir_bundled_pfs}
          ${_tenzir_bundled_facebook}
  EXPORT TenzirTargets
  ARCHIVE DESTINATION "${TENZIR_INSTALL_ARCHIVEDIR}" COMPONENT Development
  LIBRARY DESTINATION "${CMAKE_INSTALL_LIBDIR}" COMPONENT Runtime
  RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}" COMPONENT Runtime)

install(
  DIRECTORY include/tenzir
  COMPONENT Development
  DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
  FILES_MATCHING
  PATTERN "*.hpp")

# Install generated config headers.
install(
  DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/include/tenzir"
  COMPONENT Development
  DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
  FILES_MATCHING
  PATTERN "*.hpp")

add_subdirectory(test)

set(TENZIR_FIND_DEPENDENCY_LIST
    "${TENZIR_FIND_DEPENDENCY_LIST}"
    PARENT_SCOPE)
set(TENZIR_EXTRA_TARGETS_FILES
    "${TENZIR_EXTRA_TARGETS_FILES}"
    PARENT_SCOPE)
set(TENZIR_ENABLE_AWS_CREDENTIALS
    "${TENZIR_ENABLE_AWS_CREDENTIALS}"
    PARENT_SCOPE)
set(TENZIR_ENABLE_STORAGE_S3
    "${TENZIR_ENABLE_STORAGE_S3}"
    PARENT_SCOPE)
set(TENZIR_ENABLE_STORAGE_GCS
    "${TENZIR_ENABLE_STORAGE_GCS}"
    PARENT_SCOPE)
set(TENZIR_ENABLE_STORAGE_AZURE
    "${TENZIR_ENABLE_STORAGE_AZURE}"
    PARENT_SCOPE)
