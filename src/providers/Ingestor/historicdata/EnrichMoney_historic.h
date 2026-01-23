#pragma once

#include <string>
#include <nlohmann/json.hpp>
#include "../../../interfaces/IHistoricData.h"

namespace orchestrator::ingestor::historic {

/**
 * Historic data provider implementation for EnrichMoney price data feed.
 * Implements IHistoricData interface for fetching historical price data via HTTP.
 */
class EnrichMoneyHistoric : public orchestrator::interfaces::IHistoricData {
public:
    /**
     * Constructor
     * 
     * @param authToken JSON object containing authentication data with user_id and x_authorization
     */
    explicit EnrichMoneyHistoric(const nlohmann::json& authToken);

    /**
     * Fetch historic price data for the given symbol and date range.
     * 
     * @param symbol Symbol identifier
     * @param interval Data interval (e.g., "1min", "5min", "1day")
     * @param start Start date in format expected by API
     * @param end End date in format expected by API
     * @param exch Exchange code (e.g., "NSE", "BSE")
     * @param period Period for data aggregation (e.g., "1D")
     * @return JSON response from the price data API (empty JSON on failure)
     */
    nlohmann::json getHistoricData(const std::string& symbol,
                                   const std::string& interval,
                                   const std::string& start,
                                   const std::string& end,
                                   const std::string& exch,
                                   const std::string& period) override;

private:
    nlohmann::json authToken_;
    std::string user_id_;
    std::string token_;
    
    /**
     * Extract and validate authentication credentials from authToken
     * @return true if credentials are valid, false otherwise
     */
    bool extractAuthCredentials();
};

} // namespace orchestrator::ingestor::historic

