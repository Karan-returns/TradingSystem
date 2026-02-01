add_library(enrich_auth
    enrich_auth.cpp
)

target_include_directories(enrich_auth PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(enrich_auth PUBLIC
    networking
    nlohmann_json::nlohmann_json
    Boost::boost
    Boost::system
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
    spdlog::spdlog
)

