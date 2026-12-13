cmake_minimum_required(VERSION 3.15.1)
project(ReactorXBench LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -O2 -g -DNDEBUG -fno-omit-frame-pointer")

set(REACTORX_BUILD_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../build" CACHE PATH
    "Directory containing libReactorX.a")
find_library(REACTORX_LIB NAMES ReactorX
    PATHS "${REACTORX_BUILD_DIR}"
    NO_DEFAULT_PATH)

if(NOT REACTORX_LIB)
    message(FATAL_ERROR
        "libReactorX.a not found in ${REACTORX_BUILD_DIR}. "
        "Build the framework first with: cmake -S .. -B ../build -DCMAKE_BUILD_TYPE=Release && cmake --build ../build -j")
endif()

add_executable(rx_bench_server
    src/server/server_main.cpp
)
target_include_directories(rx_bench_server PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/../include
)
target_link_libraries(rx_bench_server PRIVATE ${REACTORX_LIB} pthread)

add_executable(rx_bench_client
    src/client/client_main.cpp
)
target_include_directories(rx_bench_client PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/../include
)
target_link_libraries(rx_bench_client PRIVATE ${REACTORX_LIB} pthread)