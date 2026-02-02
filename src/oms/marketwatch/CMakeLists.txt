add_library(shoonya_marketwatch
    ShoonyaMarketWatch.cpp
)

target_include_directories(shoonya_marketwatch PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

find_package(Boost REQUIRED COMPONENTS headers system beast)
find_package(OpenSSL REQUIRED)
find_package(spdlog CONFIG REQUIRED)
find_package(nlohmann_json REQUIRED)

target_link_libraries(shoonya_marketwatch PUBLIC
    networking
    nlohmann_json::nlohmann_json
    Boost::headers
    Boost::system
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
    spdlog::spdlog
)

