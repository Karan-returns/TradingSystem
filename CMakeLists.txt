cmake_minimum_required(VERSION 3.15)
project(TradingInfra CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find required packages (vcpkg will provide these)
find_package(Boost REQUIRED COMPONENTS system)
find_package(OpenSSL REQUIRED)
find_package(spdlog REQUIRED)
find_package(nlohmann_json REQUIRED)
find_package(bsoncxx CONFIG REQUIRED)
find_package(mongocxx CONFIG REQUIRED)

# Add subdirectories
add_subdirectory(src/networking)
add_subdirectory(src/common)
add_subdirectory(src/strategy)

# Test executables
# TODO: Uncomment when source files are added
# add_executable(tests_websocket tests_websocket.cpp tests/test_websocket_client.cpp)
# target_link_libraries(tests_websocket PRIVATE networking)
# target_include_directories(tests_websocket PRIVATE ${CMAKE_SOURCE_DIR}/tests)
#
# add_executable(tests_http tests_http.cpp)
# target_link_libraries(tests_http PRIVATE networking)
#
# add_executable(tests_guest_auth tests/test_guest_auth.cpp)
# target_link_libraries(tests_guest_auth PRIVATE networking nlohmann_json::nlohmann_json)

add_executable(tests_ingestor_enrichmoney 
    tests/test_ingestor_enrichmoney.cpp
    src/providers/Ingestor/livedata/EnrichMoney_live.cpp
    src/providers/Ingestor/authenticators/AuthEnrichMoney.cpp
)
target_link_libraries(tests_ingestor_enrichmoney PRIVATE 
    networking 
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)
target_include_directories(tests_ingestor_enrichmoney PRIVATE 
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

add_executable(tests_enrichmoney_historic 
    tests/test_enrichmoney_historic.cpp
    src/providers/Ingestor/historicdata/EnrichMoney_historic.cpp
    src/providers/Ingestor/authenticators/AuthEnrichMoney.cpp
)
target_link_libraries(tests_enrichmoney_historic PRIVATE 
    networking 
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)
target_include_directories(tests_enrichmoney_historic PRIVATE 
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

add_executable(tests_mongodb_timeseries 
    tests/test_mongodb_timeseries.cpp
)
target_link_libraries(tests_mongodb_timeseries PRIVATE 
    common
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    $<IF:$<TARGET_EXISTS:mongo::mongocxx_static>,mongo::mongocxx_static,mongo::mongocxx_shared>
    $<IF:$<TARGET_EXISTS:mongo::bsoncxx_static>,mongo::bsoncxx_static,mongo::bsoncxx_shared>
)
target_include_directories(tests_mongodb_timeseries PRIVATE 
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

# Old test files reference IngestorPipeline class which doesn't exist
# Commented out until those tests are updated to use the new Pipeline class
# add_executable(tests_ingestor_pipeline 
#     tests/test_ingestor_pipeline.cpp
#     src/providers/Ingestor/pipeline/Pipeline.cpp
#     src/providers/Ingestor/livedata/EnrichMoney_live.cpp
#     src/providers/Ingestor/authenticators/AuthEnrichMoney.cpp
#     src/providers/Ingestor/historicdata/EnrichMoney_historic.cpp
#     src/providers/Ingestor/storage/storage_ingestor.cpp
# )
# target_link_libraries(tests_ingestor_pipeline PRIVATE 
#     networking
#     common
#     nlohmann_json::nlohmann_json
#     spdlog::spdlog
#     $<IF:$<TARGET_EXISTS:mongo::mongocxx_static>,mongo::mongocxx_static,mongo::mongocxx_shared>
#     $<IF:$<TARGET_EXISTS:mongo::bsoncxx_static>,mongo::bsoncxx_static,mongo::bsoncxx_shared>
# )
# target_include_directories(tests_ingestor_pipeline PRIVATE 
#     ${CMAKE_SOURCE_DIR}/tests
#     ${CMAKE_SOURCE_DIR}/src
# )

# add_executable(tests_ingestor_pipeline_integration 
#     tests/test_ingestor_pipeline_integration.cpp
#     src/providers/Ingestor/pipeline/Pipeline.cpp
#     src/providers/Ingestor/livedata/EnrichMoney_live.cpp
#     src/providers/Ingestor/authenticators/AuthEnrichMoney.cpp
#     src/providers/Ingestor/historicdata/EnrichMoney_historic.cpp
#     src/providers/Ingestor/storage/storage_ingestor.cpp
# )
# target_link_libraries(tests_ingestor_pipeline_integration PRIVATE 
#     networking
#     common
#     nlohmann_json::nlohmann_json
#     spdlog::spdlog
#     $<IF:$<TARGET_EXISTS:mongo::mongocxx_static>,mongo::mongocxx_static,mongo::mongocxx_shared>
#     $<IF:$<TARGET_EXISTS:mongo::bsoncxx_static>,mongo::bsoncxx_static,mongo::bsoncxx_shared>
# )
# target_include_directories(tests_ingestor_pipeline_integration PRIVATE 
#     ${CMAKE_SOURCE_DIR}/tests
#     ${CMAKE_SOURCE_DIR}/src
# )

add_executable(tests_shoonya_auth 
    tests/test_shoonya_auth.cpp
    src/oms/shoonya/login/AuthShoonya.cpp
)
target_link_libraries(tests_shoonya_auth PRIVATE 
    networking
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)
target_include_directories(tests_shoonya_auth PRIVATE 
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

add_executable(tests_shoonya_marketwatch 
    tests/test_shoonya_marketwatch.cpp
    src/oms/shoonya/marketwatch/MarketWatchShoonya.cpp
)
target_link_libraries(tests_shoonya_marketwatch PRIVATE 
    networking
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)
target_include_directories(tests_shoonya_marketwatch PRIVATE 
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

add_executable(tests_pipeline 
    tests/test_pipeline.cpp
    src/providers/Ingestor/pipeline/Pipeline.cpp
)
target_link_libraries(tests_pipeline PRIVATE 
    networking
    common
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    $<IF:$<TARGET_EXISTS:mongo::mongocxx_static>,mongo::mongocxx_static,mongo::mongocxx_shared>
    $<IF:$<TARGET_EXISTS:mongo::bsoncxx_static>,mongo::bsoncxx_static,mongo::bsoncxx_shared>
)
target_include_directories(tests_pipeline PRIVATE 
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

add_executable(tests_strategy_builder
    tests/test_strategy_builder.cpp
)
target_link_libraries(tests_strategy_builder PRIVATE
    strategy
    common
    nlohmann_json::nlohmann_json
    spdlog::spdlog
)
target_include_directories(tests_strategy_builder PRIVATE
    ${CMAKE_SOURCE_DIR}/tests
    ${CMAKE_SOURCE_DIR}/src
)

