add_library(pipeline
    Pipeline.cpp
    HistoricDataManager.cpp
    LiveDataManager.cpp
    ${CMAKE_SOURCE_DIR}/src/common/MarketWatchParser.cpp
    ${CMAKE_SOURCE_DIR}/src/common/CandleAggregator.cpp
    ${CMAKE_SOURCE_DIR}/src/orchestrator/MarketOrchestrator.cpp
)

target_include_directories(pipeline PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

find_package(spdlog CONFIG REQUIRED)
find_package(nlohmann_json REQUIRED)

target_link_libraries(pipeline PUBLIC
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    storage
    candle_storage
    strategy
    rsi_lib
)

# Pipeline depends on interfaces (header-only) and other ingestors
# These will be linked by consumers of the pipeline library

