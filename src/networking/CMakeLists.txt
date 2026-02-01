add_library(networking 
    Websocket.cpp
    Http.cpp
    SSL.cpp
)

target_include_directories(networking PUBLIC 
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)

target_link_libraries(networking PUBLIC
    Boost::boost
    Boost::system
    OpenSSL::SSL
    OpenSSL::Crypto
    spdlog::spdlog
)