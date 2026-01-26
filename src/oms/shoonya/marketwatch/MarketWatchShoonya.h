#pragma once

#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include "../../../interfaces/oms/IomsMarketWatch.h"

namespace orchestrator::oms::shoonya::marketwatch {

/**
 * MarketWatch implementation for Shoonya OMS.
 * Implements IomsMarketWatch interface for fetching and managing watchlists.
 * 
 * Shoonya API uses MarketWatch endpoint for watchlist operations.
 * Endpoint: https://api.shoonya.com/NorenWClientTP/MarketWatch
 */
class MarketWatchShoonya : public orchestrator::interfaces::oms::IomsMarketWatch {
public:
    /**
     * Constructor
     * 
     * @param uid User ID
     * @param jKey Authentication key
     */
    MarketWatchShoonya(const std::string& uid,
                       const std::string& jKey);

    /**
     * Get market watch data for a specific watchlist.
     * 
     * @param wlname Watchlist name/ID (e.g., "1", "2", etc.)
     * @return JSON response containing market watch data
     */
    nlohmann::json getMarketWatch(const std::string& wlname) override;

    /**
     * Get all available watchlists.
     * 
     * @return JSON response containing list of available watchlists
     */
    nlohmann::json getWatchlists() override;

    /**
     * Add instruments to a watchlist.
     * 
     * @param wlname Watchlist name/ID
     * @param instruments List of instrument symbols/tokens to add
     * @return JSON response indicating success or failure
     */
    nlohmann::json addToWatchlist(const std::string& wlname,
                                   const std::vector<std::string>& instruments) override;

    /**
     * Remove instruments from a watchlist.
     * 
     * @param wlname Watchlist name/ID
     * @param instruments List of instrument symbols/tokens to remove
     * @return JSON response indicating success or failure
     */
    nlohmann::json removeFromWatchlist(const std::string& wlname,
                                        const std::vector<std::string>& instruments) override;

private:
    /**
     * Make a request to the MarketWatch endpoint.
     * 
     * @param jData JSON data to send in the request
     * @return JSON response from the API
     */
    nlohmann::json makeRequest(const nlohmann::json& jData);

    std::string uid_;
    std::string jKey_;
    static constexpr const char* host_ = "api.shoonya.com";
    static constexpr const char* port_ = "443";
    static constexpr const char* target_ = "/NorenWClientTP/MarketWatch";
};

} // namespace orchestrator::oms::shoonya::marketwatch

