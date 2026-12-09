# -- packaging -----------------------------------------------------------------

# We enforce that package trees are in the same location as install trees. This
# allows us to reuse artifacts with installation related substitutions in
# packages. This has the drawback that we can't use package specific prefixes.
if (NOT DEFINED CPACK_PACKAGING_INSTALL_PREFIX)
  set(CPACK_PACKAGING_INSTALL_PREFIX "${CMAKE_INSTALL_PREFIX}")
else ()
  if (NOT CPACK_PACKAGING_INSTALL_PREFIX STREQUAL CMAKE_INSTALL_PREFIX)
    message(WARNING "Mismatches between ${CPACK_PACKAGING_INSTALL_PREFIX} and \
        ${CMAKE_INSTALL_PREFIX} are known to produce broken packages")
  endif ()
endif ()

# Tenzir replaces Tenzir, and that mechanism binds stronger than the package
# version, so we currently don't need EPOCHs. We still keep this setting in a
# commented out state here because it is ordering sensitive and having it
# simplifies a re-addition if it becomes necessary in the future.
#set(CPACK_DEBIAN_PACKAGE_EPOCH "1")

# Capitalized for display purposes; file names are handled separately.
set(CPACK_PACKAGE_NAME "Tenzir")
set(CPACK_PACKAGE_VENDOR "Tenzir")
set(CPACK_PACKAGE_CONTACT "engineering@tenzir.com")
string(REGEX REPLACE "^v" "" CPACK_PACKAGE_VERSION "${TENZIR_VERSION}")
if (NOT DEFINED CPACK_PACKAGE_FILE_NAME)
  # CPACK_SYSTEM_NAME is empty when this is evaluated.
  string(TOLOWER "${TENZIR_EDITION_NAME}" _edition_name_lower)
  string(TOLOWER "${CMAKE_SYSTEM_NAME}" _system_name_lower)
  set(CPACK_PACKAGE_FILE_NAME
      "${_edition_name_lower}-${TENZIR_VERSION}-${CMAKE_SYSTEM_PROCESSOR}-${_system_name_lower}"
  )
  unset(_system_name_lower)
  if (TENZIR_PACKAGE_FILE_NAME_SUFFIX)
    string(APPEND CPACK_PACKAGE_FILE_NAME "-${TENZIR_PACKAGE_FILE_NAME_SUFFIX}")
  endif ()
  if (NOT DEFINED CPACK_DEBIAN_FILE_NAME)
    # Debian package names carry the architecture as dpkg spells it, e.g.,
    # amd64 instead of x86_64. Fall back to i386 like CPack does.
    find_program(TENZIR_DPKG_EXECUTABLE dpkg)
    set(_debian_package_architecture i386)
    if (TENZIR_DPKG_EXECUTABLE)
      execute_process(
        COMMAND "${TENZIR_DPKG_EXECUTABLE}" --print-architecture
        OUTPUT_VARIABLE _debian_package_architecture
        OUTPUT_STRIP_TRAILING_WHITESPACE)
    else ()
      message(STATUS "TenzirPackage: dpkg not found, assuming i386")
    endif ()
    set(CPACK_DEBIAN_FILE_NAME
        "${_edition_name_lower}_${CPACK_PACKAGE_VERSION}_${_debian_package_architecture}.deb"
    )
    unset(_debian_package_architecture)
    unset(_debian_package_version)
    unset(_edition_name_lower)
  endif ()
endif ()

# Put packages into a dedicated package sub directory inside the build
# directory so we can find them a little easier.
set(CPACK_PACKAGE_DIRECTORY "package")
set(CPACK_VERBATIM_VARIABLES ON)

# productbuild requires HTML files for welcome, readme, and license.
if (APPLE)
  set(CPACK_PRODUCTBUILD_IDENTIFIER "com.tenzir.tenzir")
  set(CPACK_RESOURCE_FILE_WELCOME
      "${CMAKE_CURRENT_SOURCE_DIR}/scripts/macOS/installer/welcome.html")
  # Only packages before v7 install `tenzir-node`.
  if (TENZIR_INSTALL_NODE)
    set(TENZIR_INSTALLER_GETTING_STARTED
        "<li>Run pipelines with the <code>tenzir</code> command</li>
    <li>Start a node with <code>tenzir-node</code></li>")
  else ()
    set(TENZIR_INSTALLER_GETTING_STARTED
        "<li>Run pipelines with <code>tenzir run</code></li>")
    # Only packages with the bundled platform CLI support `tenzir auth login`.
    if (TENZIR_PLATFORM_CLI_PATH)
      string(APPEND TENZIR_INSTALLER_GETTING_STARTED
             "\n    <li>Sign in to <a href=\"https://platform.tenzir.com\">"
             "platform.tenzir.com</a> with <code>tenzir auth login</code></li>")
    endif ()
  endif ()
  configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/scripts/macOS/installer/readme.html.in"
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/macOS/installer/readme.html" @ONLY)
  set(CPACK_RESOURCE_FILE_README
      "${CMAKE_CURRENT_BINARY_DIR}/scripts/macOS/installer/readme.html")
  if (_tenzir_has_proprietary)
    set(CPACK_RESOURCE_FILE_LICENSE
        "${CMAKE_CURRENT_SOURCE_DIR}/scripts/macOS/installer/license.html")
  else ()
    set(CPACK_RESOURCE_FILE_LICENSE
        "${CMAKE_CURRENT_SOURCE_DIR}/scripts/macOS/installer/license-apache.html"
    )
  endif ()
else ()
  if (_tenzir_has_proprietary)
    set(CPACK_RESOURCE_FILE_LICENSE
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/LICENSE-PROPRIETARY")
    set(CPACK_RPM_PACKAGE_LICENSE "Apache-2.0 AND Proprietary")
  else ()
    set(CPACK_RESOURCE_FILE_LICENSE "${CMAKE_CURRENT_SOURCE_DIR}/LICENSE")
    set(CPACK_RPM_PACKAGE_LICENSE "Apache-2.0")
  endif ()
  set(CPACK_RESOURCE_FILE_README "${CMAKE_CURRENT_SOURCE_DIR}/README.md")
endif ()
set(CPACK_INSTALLED_DIRECTORIES "/var/lib/tenzir" "/var/log/tenzir")

set(CPACK_DEBIAN_PACKAGE_RELEASE "1")
set(CPACK_DEBIAN_PACKAGE_RECOMMENDS "ca-certificates")
set(CPACK_DEBIAN_PACKAGE_DEPENDS "python3-venv, tzdata")

set(CPACK_DEBIAN_COMPRESSION_TYPE "gzip")
set(CPACK_DEBIAN_PACKAGE_SECTION "contrib/database")
# The maintainer scripts manage `tenzir-node.service` only for the versions that
# install it.
foreach (script debian/postinst debian/postrm debian/prerm rpm/postinstall
                rpm/preuninstall rpm/postuninstall)
  configure_file("${CMAKE_CURRENT_SOURCE_DIR}/scripts/${script}.in"
                 "${CMAKE_CURRENT_BINARY_DIR}/scripts/${script}" @ONLY)
endforeach ()

set(CPACK_DEBIAN_PACKAGE_CONTROL_EXTRA
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/debian/postinst"
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/debian/postrm"
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/debian/prerm")
set(CPACK_DEBIAN_PACKAGE_DEBUG ON)

set(CPACK_RPM_PRE_INSTALL_SCRIPT_FILE
    "${CMAKE_CURRENT_SOURCE_DIR}/scripts/rpm/preinstall")
set(CPACK_RPM_POST_INSTALL_SCRIPT_FILE
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/rpm/postinstall")
set(CPACK_RPM_PRE_UNINSTALL_SCRIPT_FILE
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/rpm/preuninstall")
set(CPACK_RPM_POST_UNINSTALL_SCRIPT_FILE
    "${CMAKE_CURRENT_BINARY_DIR}/scripts/rpm/postuninstall")
set(CPACK_RPM_PACKAGE_REQUIRES_PRE "shadow-utils")

# For the static binary builds it doesn't make much sense to install development
# utilities, so we never do so.
if (TENZIR_ENABLE_STATIC_EXECUTABLE)
  get_cmake_property(CPACK_COMPONENTS_ALL COMPONENTS)
  list(REMOVE_ITEM CPACK_COMPONENTS_ALL "Development" "Unspecified")
endif ()

# Create only a single package with all enabled install components rather than
# creating one package per install component that duplicates files because
# dependent packages are included in the installation for some CPack generators.
# We should reconsider this in the future when we want to offer separate runtime
# and development Debian packages.
set(CPACK_COMPONENTS_GROUPING ALL_COMPONENTS_IN_ONE)

# Enable the component-based packages for the Generators we user.
# https://cmake.org/cmake/help/latest/module/CPackComponent.html#variable:CPACK_%3CGENNAME%3E_COMPONENT_INSTALL
set(CPACK_ARCHIVE_COMPONENT_INSTALL ON)
set(CPACK_DEB_COMPONENT_INSTALL ON)
set(CPACK_PRODUCTBUILD_COMPONENT_INSTALL ON)
set(CPACK_RPM_COMPONENT_INSTALL ON)

# Set up CPack as configured above. Note that the calls to cpack_add_component
# must come _after_ the CPack include, while the variables must be set _before_
# the include.
include(CPack)

# Define the grouping for packages based on the install components. For bundled
# dependencies in submodules the install component may be Unspecified, which we
# add as a disabled and hidden dependency of the enabled Development component.
cpack_add_component(
  Runtime
  DISPLAY_NAME "Runtime"
  DESCRIPTION "Runtime files for Tenzir"
  REQUIRED)
# Keep this component available for bundled dependencies that may install files
# without assigning an explicit component.
cpack_add_component(
  Unspecified
  DISPLAY_NAME "Unspecified"
  HIDDEN)
cpack_add_component(
  Development
  DISPLAY_NAME "Development"
  DESCRIPTION "Development files for Tenzir"
  DEPENDS Unspecified Runtime)
