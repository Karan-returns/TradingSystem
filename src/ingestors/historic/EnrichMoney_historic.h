#pragma once

#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include "../../common/Candle.h"
#include "../../interfaces/ingestors/IHistoricIngestor.h"

namespace orchestrator::ingestor::historic {

using json = nlohmann::json;

/**
 * Historic data fetcher for EnrichMoney API.
 * Fetches historical candlestick data and converts it to Candle structures.
 * Implements IHistoricIngestor interface.
 */
class EnrichMoneyHistoric : public orchestrator::interfaces::ingestor::IHistoricIngestor {
public:
    /**
     * Constructor
     * 
     * @param authToken JSON containing authentication credentials
     */
    explicit EnrichMoneyHistoric(const nlohmann::json& authToken);

    /**
     * Fetch historical candlestick data for a given symbol.
     * 
     * @param symbol Stock symbol/identifier
     * @param interval Time interval (e.g., "1min", "5min", "1day")
     * @param start Start date (format expected by API)
     * @param end End date (format expected by API)
     * @param exch Exchange identifier
     * @param period Period identifier
     * @return Vector of Candle structures (empty on failure)
     */
    std::vector<orchestrator::common::Candle> fetch(
        const std::string& symbol,
        const std::string& interval,
        const std::string& start,
        const std::string& end,
        const std::string& exch,
        const std::string& period) override;

private:
    /**
     * Extract authentication credentials from authToken JSON.
     * 
     * @return true if credentials were successfully extracted, false otherwise
     */
    bool extractAuthCredentials();

    /**
     * Parse a JSON object representing a single candle into a Candle struct.
     * 
     * @param j JSON object containing candle data
     * @return Candle struct parsed from JSON
     */
    orchestrator::common::Candle Candleparser(const json& j);

    nlohmann::json authToken_;
    std::string user_id_;
    std::string token_;
};

} // namespace orchestrator::ingestor::historic

