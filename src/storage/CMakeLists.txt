add_library(storage
    Mongo.cpp
)

target_include_directories(storage PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

find_package(mongocxx CONFIG REQUIRED)
find_package(bsoncxx CONFIG REQUIRED)
find_package(spdlog CONFIG REQUIRED)

target_link_libraries(storage PUBLIC
    mongo::mongocxx_static
    mongo::bsoncxx_static
    spdlog::spdlog
)

