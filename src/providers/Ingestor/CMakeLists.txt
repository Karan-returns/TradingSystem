# When building EnrichMoney, AuthEnrichMoney.cpp must also be included
# Example library definition:
# add_library(enrichmoney_ingestor
#     EnrichMoney.cpp
#     authenticators/AuthEnrichMoney.cpp
# )
# 
# target_include_directories(enrichmoney_ingestor PUBLIC
#     ${CMAKE_CURRENT_SOURCE_DIR}
#     ${CMAKE_SOURCE_DIR}/src
# )
#
# target_link_libraries(enrichmoney_ingestor PUBLIC
#     networking
#     spdlog::spdlog
#     nlohmann_json::nlohmann_json
# )

