find_package(yaml-cpp REQUIRED)

add_library(factory
    StrategyFactory.cpp
    StrategyFactory.h
)

target_include_directories(factory
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/src
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
)

# Link to strategy libraries - factory needs access to concrete strategy implementations
target_link_libraries(factory
    PUBLIC
        rsi_lib
    PRIVATE
        yaml-cpp::yaml-cpp
        # Add other strategy libraries as they are implemented in the factory
        # atr_lib
        # sma_lib
        # ema_lib
        # etc.
)

