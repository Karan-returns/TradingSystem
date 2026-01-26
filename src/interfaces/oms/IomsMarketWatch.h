#pragma once

#include <nlohmann/json.hpp>
#include <string>
#include <vector>

namespace orchestrator::interfaces::oms {

/**
 * Interface for OMS (Order Management System) MarketWatch functionality.
 * 
 * MarketWatch allows users to view and manage their watchlists of instruments.
 * Implementations should handle provider-specific details for fetching watchlist data.
 */
class IomsMarketWatch {
public:
    virtual ~IomsMarketWatch() = default;

    /**
     * Get market watch data for a specific watchlist.
     * 
     * @param wlname Watchlist name/ID (e.g., "1", "2", etc.)
     * @return JSON response containing market watch data with instrument details,
     *         prices, and other market information.
     *         Returns empty JSON object on failure.
     */
    virtual nlohmann::json getMarketWatch(const std::string& wlname) = 0;

    /**
     * Get all available watchlists.
     * 
     * @return JSON response containing list of available watchlists.
     *         Returns empty JSON object on failure.
     */
    virtual nlohmann::json getWatchlists() = 0;

    /**
     * Add instruments to a watchlist.
     * 
     * @param wlname Watchlist name/ID
     * @param instruments List of instrument symbols/tokens to add
     * @return JSON response indicating success or failure.
     *         Returns empty JSON object on failure.
     */
    virtual nlohmann::json addToWatchlist(const std::string& wlname, 
                                          const std::vector<std::string>& instruments) = 0;

    /**
     * Remove instruments from a watchlist.
     * 
     * @param wlname Watchlist name/ID
     * @param instruments List of instrument symbols/tokens to remove
     * @return JSON response indicating success or failure.
     *         Returns empty JSON object on failure.
     */
    virtual nlohmann::json removeFromWatchlist(const std::string& wlname,
                                               const std::vector<std::string>& instruments) = 0;
};

} // namespace orchestrator::interfaces::oms

