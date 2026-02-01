add_library(enrich_auth
    enrich_auth.cpp
)

target_include_directories(enrich_auth PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

find_package(Boost REQUIRED COMPONENTS headers system beast)
find_package(OpenSSL REQUIRED)
find_package(spdlog CONFIG REQUIRED)
find_package(nlohmann_json REQUIRED)

target_link_libraries(enrich_auth PUBLIC
    networking
    nlohmann_json::nlohmann_json
    Boost::headers
    Boost::system
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
    spdlog::spdlog
)

