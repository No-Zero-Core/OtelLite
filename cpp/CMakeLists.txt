cmake_minimum_required(VERSION 3.20)
project(otel_lite_cpp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(OTL_SANITIZE "Build with a sanitizer: address, thread or OFF" OFF)
option(OTL_NATIVE "Generate code for this machine's CPU (-mcpu=native / -march=native)" ON)
option(OTL_TLS "TLS for exporters (OpenSSL)" ON)
option(OTL_CODECS "zstd, snappy and lz4 compression" ON)
option(OTL_REQUIRE_FEATURES "Fail if TLS, libyaml or any supported codec is unavailable" OFF)

include(CheckIPOSupported)
include(CheckCXXCompilerFlag)
if(CMAKE_BUILD_TYPE STREQUAL "Release" AND OTL_SANITIZE STREQUAL "OFF")
  check_ipo_supported(RESULT OTL_IPO OUTPUT OTL_IPO_MSG LANGUAGES CXX)
  if(OTL_IPO)
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION ON)  # link-time optimisation
  endif()
endif()
set(OTL_ARCH_FLAG "")
if(OTL_NATIVE)
  check_cxx_compiler_flag(-mcpu=native OTL_HAS_MCPU_NATIVE)
  check_cxx_compiler_flag(-march=native OTL_HAS_MARCH_NATIVE)
  if(OTL_HAS_MCPU_NATIVE)
    set(OTL_ARCH_FLAG -mcpu=native)
  elseif(OTL_HAS_MARCH_NATIVE)
    set(OTL_ARCH_FLAG -march=native)
  endif()
endif()

find_package(ZLIB REQUIRED)
find_package(Threads REQUIRED)

add_library(otl_core STATIC
  src/batcher.cpp
  src/buffer_pool.cpp
  src/cfg.cpp
  src/codec.cpp
  src/collector.cpp
  src/config.cpp
  src/connectors.cpp
  src/contrib_exporters.cpp
  src/contrib_receivers.cpp
  src/extensions.cpp
  src/gen.cpp
  src/gzip.cpp
  src/h2.cpp
  src/hpack.cpp
  src/http.cpp
  src/http_client.cpp
  src/http_server.cpp
  src/net.cpp
  src/otlp.cpp
  src/otlp_json.cpp
  src/otlp_schema.cpp
  src/ottl.cpp
  src/pdata.cpp
  src/poller.cpp
  src/processors.cpp
  src/k8sattributes.cpp
  src/sink.cpp
  src/util.cpp
  src/yaml.cpp
  src/yaml_document.cpp)
target_include_directories(otl_core PUBLIC src)
target_link_libraries(otl_core PUBLIC ZLIB::ZLIB Threads::Threads)
target_compile_options(otl_core PUBLIC -Wall -Wextra -Wno-unused-parameter ${OTL_ARCH_FLAG})

find_path(OTL_YAML_INCLUDE yaml.h HINTS /opt/homebrew/include)
# Distribution archives on Linux can lack PIC, which prevents linking the
# shared .NET component library. Prefer the system shared libraries there.
if(APPLE)
  find_library(OTL_YAML_LIB NAMES libyaml.a yaml HINTS /opt/homebrew/lib)
else()
  find_library(OTL_YAML_LIB NAMES yaml)
endif()
if(OTL_YAML_INCLUDE AND OTL_YAML_LIB)
  target_include_directories(otl_core PRIVATE ${OTL_YAML_INCLUDE})
  target_link_libraries(otl_core PUBLIC ${OTL_YAML_LIB})
  target_compile_definitions(otl_core PRIVATE OTL_HAVE_LIBYAML=1)
else()
  message(WARNING "libyaml not found: YAML block scalars, anchors and aliases are disabled")
endif()

if(OTL_TLS)
  if(APPLE AND NOT OPENSSL_ROOT_DIR AND EXISTS /opt/homebrew/opt/openssl@3)
    set(OPENSSL_ROOT_DIR /opt/homebrew/opt/openssl@3)
  endif()
  find_package(OpenSSL 1.1.1)
  if(OpenSSL_FOUND)
    target_link_libraries(otl_core PUBLIC OpenSSL::SSL OpenSSL::Crypto)
    target_compile_definitions(otl_core PUBLIC OTL_HAVE_OPENSSL=1)
  else()
    message(WARNING "OpenSSL not found: building without TLS")
  endif()
endif()

if(OTL_CODECS)
  if(APPLE AND EXISTS /opt/homebrew)
    list(APPEND CMAKE_PREFIX_PATH /opt/homebrew)
  endif()
  foreach(codec IN ITEMS zstd snappy lz4)
    string(TOUPPER ${codec} CODEC)
    if(codec STREQUAL "snappy")
      set(hdr snappy-c.h)
    elseif(codec STREQUAL "lz4")
      set(hdr lz4frame.h)
    else()
      set(hdr zstd.h)
    endif()
    find_path(OTL_${CODEC}_INCLUDE ${hdr})
    if(APPLE)
      find_library(OTL_${CODEC}_LIB NAMES lib${codec}.a ${codec})
    else()
      find_library(OTL_${CODEC}_LIB NAMES ${codec})
    endif()
    if(OTL_${CODEC}_INCLUDE AND OTL_${CODEC}_LIB)
      target_include_directories(otl_core PRIVATE ${OTL_${CODEC}_INCLUDE})
      target_link_libraries(otl_core PUBLIC ${OTL_${CODEC}_LIB})
      target_compile_definitions(otl_core PUBLIC OTL_HAVE_${CODEC}=1)
      message(STATUS "codec ${codec}: ${OTL_${CODEC}_LIB}")
    else()
      message(WARNING "${codec} not found: building without ${codec} compression")
    endif()
  endforeach()
endif()

if(OTL_REQUIRE_FEATURES)
  if(NOT OTL_TLS OR NOT OpenSSL_FOUND OR NOT OTL_YAML_INCLUDE OR NOT OTL_YAML_LIB OR NOT OTL_CODECS)
    message(FATAL_ERROR "Full builds require OpenSSL, libyaml and OTL_CODECS=ON")
  endif()
  foreach(codec IN ITEMS ZSTD SNAPPY LZ4)
    if(NOT OTL_${codec}_INCLUDE OR NOT OTL_${codec}_LIB)
      message(FATAL_ERROR "Full builds require ${codec} headers and library")
    endif()
  endforeach()
endif()

if(OTL_SANITIZE STREQUAL "address")
  target_compile_options(otl_core PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(otl_core PUBLIC -fsanitize=address,undefined)
elseif(OTL_SANITIZE STREQUAL "thread")
  target_compile_options(otl_core PUBLIC -fsanitize=thread -fno-omit-frame-pointer)
  target_link_options(otl_core PUBLIC -fsanitize=thread)
endif()

set_target_properties(otl_core PROPERTIES POSITION_INDEPENDENT_CODE ON)
add_library(otel_components SHARED src/native.cpp)
target_link_libraries(otel_components PRIVATE otl_core)

add_executable(otelcol-cpp app/collector_main.cpp)
target_link_libraries(otelcol-cpp PRIVATE otl_core)

add_executable(otl-sink app/sink_main.cpp)
target_link_libraries(otl-sink PRIVATE otl_core)

add_executable(otl-loadgen app/loadgen_main.cpp)
target_link_libraries(otl-loadgen PRIVATE otl_core)

add_executable(otl-tests tests/test_main.cpp)
target_link_libraries(otl-tests PRIVATE otl_core)

enable_testing()
add_test(NAME otl-tests COMMAND otl-tests)

add_executable(otl-microbench app/microbench_main.cpp)
target_link_libraries(otl-microbench PRIVATE otl_core)
