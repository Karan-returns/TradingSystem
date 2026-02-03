#pragma once

#include <string>
#include <nlohmann/json.hpp>

namespace orchestrator::oms::orders {

/**
 * Order parameters structure for Shoonya Place Order API.
 */
struct OrderParams {
    // Required fields
    std::string uid;           // User ID
    std::string actid;         // Account ID (from login response)
    std::string exch;          // Exchange: NSE, NFO, CDS, MCX, BSE, BFO
    std::string tsym;          // Trading symbol (e.g., "RELIANCE-EQ")
    std::string qty;           // Order quantity
    std::string prc;           // Order price
    std::string prd;           // Product: C (CNC), M (NRML), I (MIS), B (BO), H (CO)
    std::string trantype;      // B (BUY) or S (SELL)
    std::string prctyp;        // LMT, MKT, SL-LMT, SL-MKT, DS, 2L, 3L
    std::string ret;           // Retention: DAY, EOS, IOC
    
    // Optional fields
    std::string trgprc;        // Trigger price (for SL orders)
    std::string dscqty;        // Disclosed quantity
    std::string remarks;       // User remarks
    std::string ordersource;   // MOB, WEB, TT
    std::string bpprc;         // Book profit price (for Bracket orders)
    std::string blprc;         // Book loss price (for CO and BO)
    std::string trailprc;      // Trailing price (for CO and BO)
    std::string amo;           // "Yes" for After Market Order
    
    // Second leg (for 2L and 3L orders)
    std::string tsym2;
    std::string trantype2;
    std::string qty2;
    std::string prc2;
    
    // Third leg (for 3L orders)
    std::string tsym3;
    std::string trantype3;
    std::string qty3;
    std::string prc3;
};

/**
 * Shoonya Place Order API client.
 * Places orders on Shoonya OMS.
 */
class ShoonyaPlaceOrder {
public:
    /**
     * Constructor
     * 
     * @param sessionToken The session token (susertoken) from authentication
     *                     This is the jKey parameter in the API request
     */
    explicit ShoonyaPlaceOrder(const std::string& sessionToken);

    /**
     * Place an order.
     * 
     * @param params Order parameters
     * @return JSON response from the API (empty JSON on failure)
     *         On success, contains "norenordno" field with order number
     */
    nlohmann::json placeOrder(const OrderParams& params);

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
    /**
     * URL encode a string (for trading symbols with special characters like M&M).
     * 
     * @param input String to encode
     * @return URL-encoded string
     */
    static std::string urlEncode(const std::string& input);

    std::string sessionToken_;
};

} // namespace orchestrator::oms::orders


