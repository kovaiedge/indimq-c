cmake_minimum_required(VERSION 3.16)
project(indimq-c VERSION 0.1.0 LANGUAGES C)

option(INDIMQ_WITH_OPENSSL "TLS (mqtts://) with OpenSSL" ON)
option(INDIMQ_WITH_POSIX "POSIX platform layer (sockets, pthreads); turn off when porting" ON)
option(INDIMQ_BUILD_TESTS "Build the tests" ${PROJECT_IS_TOP_LEVEL})
option(INDIMQ_BUILD_EXAMPLES "Build the examples" ${PROJECT_IS_TOP_LEVEL})
option(INDIMQ_WERROR "Treat warnings as errors" OFF)

if(NOT CMAKE_C_STANDARD)
  set(CMAKE_C_STANDARD 11)
endif()
set(CMAKE_C_STANDARD_REQUIRED ON)

set(INDIMQ_SOURCES src/codec.c src/endpoint.c src/client.c src/sparkplug.c src/mqttsn.c)
if(INDIMQ_WITH_POSIX)
  list(APPEND INDIMQ_SOURCES src/platform_posix.c)
endif()

add_library(indimq ${INDIMQ_SOURCES})
add_library(indimq::indimq ALIAS indimq)
target_include_directories(indimq PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:include>)
set_target_properties(indimq PROPERTIES VERSION ${PROJECT_VERSION} SOVERSION 0 C_VISIBILITY_PRESET default)

if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(indimq PRIVATE -Wall -Wextra -Wshadow -Wstrict-prototypes -Wconversion -Wno-sign-conversion)
  if(INDIMQ_WERROR)
    target_compile_options(indimq PRIVATE -Werror)
  endif()
endif()

if(INDIMQ_WITH_POSIX)
  find_package(Threads REQUIRED)
  target_link_libraries(indimq PUBLIC Threads::Threads)
endif()
if(INDIMQ_WITH_OPENSSL)
  find_package(OpenSSL REQUIRED)
  target_link_libraries(indimq PRIVATE OpenSSL::SSL OpenSSL::Crypto)
  target_compile_definitions(indimq PRIVATE INDIMQ_WITH_OPENSSL)
endif()

if(INDIMQ_BUILD_TESTS)
  enable_testing()
  add_executable(test_codec tests/test_codec.c)
  target_link_libraries(test_codec PRIVATE indimq)
  add_test(NAME codec COMMAND test_codec)
  add_executable(test_client tests/test_client.c)
  target_link_libraries(test_client PRIVATE indimq)
  add_test(NAME client COMMAND test_client)
  set_tests_properties(client PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 300)
endif()

if(INDIMQ_BUILD_EXAMPLES)
  foreach(ex pubsub request sparkplug_node mqttsn_sensor)
    add_executable(example_${ex} examples/${ex}.c)
    target_link_libraries(example_${ex} PRIVATE indimq)
  endforeach()
endif()

include(GNUInstallDirs)
install(TARGETS indimq EXPORT indimqTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
  LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT indimqTargets NAMESPACE indimq:: DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/indimq-c)
include(CMakePackageConfigHelpers)
configure_package_config_file(cmake/indimq-c-config.cmake.in ${CMAKE_CURRENT_BINARY_DIR}/indimq-c-config.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/indimq-c)
write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/indimq-c-config-version.cmake COMPATIBILITY SameMinorVersion)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/indimq-c-config.cmake ${CMAKE_CURRENT_BINARY_DIR}/indimq-c-config-version.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/indimq-c)
