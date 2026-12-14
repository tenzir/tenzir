# shell.nix puts the engine dependencies under one immutable Nix store path.
# After an update, find_package and find_library still prefer cached paths to
# the new CMAKE_PREFIX_PATH as long as the old prefix hasn't been collected.
function (tenzir_refresh_nix_dependency_paths)
  file(TO_CMAKE_PATH "$ENV{CMAKE_PREFIX_PATH}" prefixes)
  set(pattern "^(/nix/store/[a-z0-9]+-deps-prefix)")
  list(FILTER prefixes INCLUDE REGEX "${pattern}$")
  if (NOT prefixes)
    return()
  endif ()
  # A Folly/Proxygen update can change the required headers without changing
  # any CMake files. Reconfigure before building against the new API.
  set_property(
    DIRECTORY
    APPEND
    PROPERTY CMAKE_CONFIGURE_DEPENDS
             "${CMAKE_CURRENT_SOURCE_DIR}/nix/facebook-network-stack.nix")
  get_cmake_property(entries CACHE_VARIABLES)
  foreach (entry IN LISTS entries)
    if (NOT "$CACHE{${entry}}" MATCHES "${pattern}/")
      continue()
    endif ()
    if (CMAKE_MATCH_1 IN_LIST prefixes)
      continue()
    endif ()
    get_property(
      type
      CACHE "${entry}"
      PROPERTY TYPE)
    if (type STREQUAL "PATH" OR type STREQUAL "FILEPATH")
      unset("${entry}" CACHE)
    endif ()
  endforeach ()
endfunction ()

tenzir_refresh_nix_dependency_paths()
