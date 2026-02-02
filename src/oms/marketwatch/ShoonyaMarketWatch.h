#pragma once

#include <string>
#include <nlohmann/json.hpp>

namespace orchestrator::oms::marketwatch {

/**
 * Shoonya MarketWatch API client.
 * Retrieves market watch data from Shoonya OMS.
 */
class ShoonyaMarketWatch {
public:
    /**
     * Constructor
     * 
     * @param sessionToken The session token (susertoken) from authentication
     *                     This is the jKey parameter in the API request
     */
    explicit ShoonyaMarketWatch(const std::string& sessionToken);

    /**
     * Get market watch data for a specific watchlist.
     * 
     * @param uid User ID
     * @param wlname Watchlist name (default: "1")
     * @return JSON response from the API (empty JSON on failure)
     */
    nlohmann::json getMarketWatch(const std::string& uid, const std::string& wlname = "1");

    /**
     * Update the session token.
     * 
     * @param sessionToken New session token
     */
    void setSessionToken(const std::string& sessionToken);

    /**
     * Get the current session token.
     * 
     * @return Current session token
     */
    std::string getSessionToken() const { return sessionToken_; }

private:
    std::string sessionToken_;
};

} // namespace orchestrator::oms::marketwatch

