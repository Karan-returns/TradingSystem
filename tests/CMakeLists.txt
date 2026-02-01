# Find Google Test
find_package(GTest REQUIRED)

# Test executable for enrich_auth
add_executable(test_enrich_auth
    test_enrich_auth.cpp
)

target_include_directories(test_enrich_auth PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

target_link_libraries(test_enrich_auth PRIVATE
    enrich_auth
    networking
    GTest::gtest
    GTest::gtest_main
    nlohmann_json::nlohmann_json
    Boost::boost
    Boost::system
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
    spdlog::spdlog
)

# Enable testing
enable_testing()
add_test(NAME EnrichAuthTest COMMAND test_enrich_auth)

