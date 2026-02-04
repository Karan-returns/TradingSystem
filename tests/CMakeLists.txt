# Find packages
find_package(GTest REQUIRED)
find_package(nlohmann_json REQUIRED)
find_package(spdlog CONFIG REQUIRED)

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
)

# Set output directory to build root instead of build/tests
set_target_properties(test_enrich_auth PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for enrich_historic
add_executable(test_enrich_historic
    test_enrich_historic.cpp
)

target_include_directories(test_enrich_historic PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

target_link_libraries(test_enrich_historic PRIVATE
    enrich_historic
    enrich_auth
    networking
    GTest::gtest
    GTest::gtest_main
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)

# Set output directory to build root instead of build/tests
set_target_properties(test_enrich_historic PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for enrich_live
add_executable(test_enrich_live
    test_enrich_live.cpp
)

target_include_directories(test_enrich_live PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

target_link_libraries(test_enrich_live PRIVATE
    enrich_live
    enrich_auth
    networking
    GTest::gtest
    GTest::gtest_main
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)

# Add MarketWatchParser source file directly
target_sources(test_enrich_live PRIVATE
    ${CMAKE_SOURCE_DIR}/src/common/MarketWatchParser.cpp
)

# Set output directory to build root instead of build/tests
set_target_properties(test_enrich_live PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for mongo storage
add_executable(test_mongo
    test_mongo.cpp
)

target_include_directories(test_mongo PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

find_package(mongocxx CONFIG REQUIRED)
find_package(bsoncxx CONFIG REQUIRED)

target_link_libraries(test_mongo PRIVATE
    storage
    candle_storage
    GTest::gtest
    GTest::gtest_main
    spdlog::spdlog
    mongo::mongocxx_static
    mongo::bsoncxx_static
)

# Set output directory to build root instead of build/tests
set_target_properties(test_mongo PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for market orchestrator
add_executable(test_market_orchestrator
    test_market_orchestrator.cpp
)

target_include_directories(test_market_orchestrator PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

find_package(mongocxx CONFIG REQUIRED)
find_package(bsoncxx CONFIG REQUIRED)

target_link_libraries(test_market_orchestrator PRIVATE
    pipeline
    enrich_historic
    enrich_live
    enrich_auth
    candle_storage
    storage
    networking
    GTest::gtest
    GTest::gtest_main
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    strategy
    rsi_lib
    mongo::mongocxx_static
    mongo::bsoncxx_static
)

# Set output directory to build root instead of build/tests
set_target_properties(test_market_orchestrator PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for market watch
add_executable(test_marketwatch
    test_marketwatch.cpp
)

target_include_directories(test_marketwatch PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

find_package(CURL REQUIRED)

target_link_libraries(test_marketwatch PRIVATE
    GTest::gtest
    GTest::gtest_main
    spdlog::spdlog
    CURL::libcurl
)

# Add source files directly
target_sources(test_marketwatch PRIVATE
    ${CMAKE_SOURCE_DIR}/src/common/MarketWatchDownloader.cpp
    ${CMAKE_SOURCE_DIR}/src/common/MarketWatchParser.cpp
)

# Set output directory to build root instead of build/tests
set_target_properties(test_marketwatch PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for RSI pipeline
add_executable(test_rsi_pipeline
    test_rsi_pipeline.cpp
)

target_include_directories(test_rsi_pipeline PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

target_link_libraries(test_rsi_pipeline PRIVATE
    pipeline
    enrich_historic
    enrich_live
    enrich_auth
    candle_storage
    storage
    networking
    GTest::gtest
    GTest::gtest_main
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    strategy
    rsi_lib
    mongo::mongocxx_static
    mongo::bsoncxx_static
)

set_target_properties(test_rsi_pipeline PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for shoonya_auth
add_executable(test_shoonya_auth
    test_shoonya_auth.cpp
)

target_include_directories(test_shoonya_auth PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

target_link_libraries(test_shoonya_auth PRIVATE
    shoonya_auth
    networking
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)

# Set output directory to build root instead of build/tests
set_target_properties(test_shoonya_auth PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Test executable for shoonya_marketwatch
add_executable(test_shoonya_marketwatch
    test_shoonya_marketwatch.cpp
)

target_include_directories(test_shoonya_marketwatch PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/tests
)

target_link_libraries(test_shoonya_marketwatch PRIVATE
    shoonya_marketwatch
    networking
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)

# Set output directory to build root instead of build/tests
set_target_properties(test_shoonya_marketwatch PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}
)

# Enable testing
enable_testing()
add_test(NAME EnrichAuthTest COMMAND test_enrich_auth)
add_test(NAME EnrichHistoricTest COMMAND test_enrich_historic)
add_test(NAME EnrichLiveTest COMMAND test_enrich_live)
add_test(NAME MongoTest COMMAND test_mongo)
add_test(NAME MarketOrchestratorTest COMMAND test_market_orchestrator)
add_test(NAME MarketWatchTest COMMAND test_marketwatch)
add_test(NAME RSIPipelineTest COMMAND test_rsi_pipeline)

