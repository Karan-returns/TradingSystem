# Add strategies subdirectory first to build strategy libraries
add_subdirectory(strategies)

find_package(yaml-cpp REQUIRED)

add_library(strategy
    StrategyRegistry.cpp
    StrategyExecutor.cpp
    StrategyOrchestrator.cpp
)

target_include_directories(strategy
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/..
)

target_link_libraries(strategy
    PUBLIC
        rsi_lib
        factory
        # Add other strategy libraries as they are implemented:
        # atr_lib
        # bollingerbands_lib
        # ema_lib
        # pivotindicator_lib
        # sma_lib
        # stochasticoscillator_lib
    PRIVATE
        yaml-cpp::yaml-cpp
)


