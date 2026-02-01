add_library(candle_storage
    CandleStorage.cpp
)

target_include_directories(candle_storage PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

find_package(spdlog CONFIG REQUIRED)

target_link_libraries(candle_storage PUBLIC
    storage
    spdlog::spdlog
)

