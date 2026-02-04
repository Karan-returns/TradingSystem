cmake_minimum_required(VERSION 3.20)

project(TradingTerminal 
    VERSION 1.0.0
    LANGUAGES CXX
    DESCRIPTION "High-performance trading terminal infrastructure"
)

# Set C++20 standard
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)  # Use standard C++, not GNU extensions

# Build type
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# Compiler-specific options for performance
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    add_compile_options(-Wall -Wextra -Wpedantic)
    if(CMAKE_BUILD_TYPE STREQUAL "Release")
        add_compile_options(-O3 -march=native)  # Optimize for your CPU
    endif()
endif()

# Add subdirectories
add_subdirectory(src/networking)
add_subdirectory(src/ingestors)
add_subdirectory(src/storage)
add_subdirectory(src/strategies)
add_subdirectory(src/strategy)
add_subdirectory(src/oms)

# Add tests if enabled
option(BUILD_TESTS "Build tests" ON)
if(BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

