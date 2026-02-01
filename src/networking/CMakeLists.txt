add_library(networking 
    Websocket.cpp
    Http.cpp
    SSL.cpp
)

target_include_directories(networking PUBLIC 
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

find_package(Boost REQUIRED COMPONENTS headers system beast)
find_package(OpenSSL REQUIRED)
find_package(spdlog CONFIG REQUIRED)

target_link_libraries(networking PUBLIC
    Boost::headers
    Boost::system
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
    spdlog::spdlog
)