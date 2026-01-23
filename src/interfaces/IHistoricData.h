#pragma once

#include <nlohmann/json.hpp>


namespace orchestrator::interfaces {

    class IHistoricData {
    public:
        virtual ~IHistoricData() = default;
        
        virtual nlohmann::json getHistoricData(const std::string& symbol, const std::string& interval, const std::string& start, const std::string& end, const std::string& exch, const std::string& period) = 0;
    };


}