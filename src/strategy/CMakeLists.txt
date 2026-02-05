# Add strategies subdirectory first to build strategy libraries
add_subdirectory(strategies)

add_library(strategy
    StrategyRegistry.cpp
    StrategyExecutor.cpp
)

target_include_directories(strategy
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/..
)

target_link_libraries(strategy
    PUBLIC
        atr_lib
        bollingerbands_lib
        ema_lib
        pivotindicator_lib
        rsi_lib
        sma_lib
        stochasticoscillator_lib
)


