add_library(strategy
    StrategyBuilder.cpp
)

target_include_directories(strategy PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(strategy PUBLIC
    common
    spdlog::spdlog
    nlohmann_json::nlohmann_json
)
