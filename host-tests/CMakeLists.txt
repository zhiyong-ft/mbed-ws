# Host (PC) tests for the websocket client, against stub Mbed headers in stubs/. Not part of the firmware build
# (.mbedignore keeps Mbed CLI 1 out of this folder; the library's own CMakeLists.txt doesn't add it).
#   cmake -S host-tests -B host-tests/build && cmake --build host-tests/build && ctest --test-dir host-tests/build -C Debug
cmake_minimum_required(VERSION 3.16)
project(mbed_ws_host_tests CXX)
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(MSVC)
    add_compile_definitions(_CRT_SECURE_NO_WARNINGS)
endif()
find_package(Threads REQUIRED)
enable_testing()

foreach(t test_ws test_debug_build)
    add_executable(${t} ${t}.cpp)
    target_include_directories(${t} PRIVATE stubs ../source)
    target_compile_definitions(${t} PRIVATE MBED_WS_HAS_MBED_HTTP)
    target_link_libraries(${t} PRIVATE Threads::Threads)
    add_test(NAME ${t} COMMAND ${t})
endforeach()
