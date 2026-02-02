#include <iostream>
#include <cstdlib>
#include <string>
#include <algorithm>
#include <cctype>
#include <nlohmann/json.hpp>
#include "../../src/oms/orders/ShoonyaPlaceOrder.h"
#include <spdlog/spdlog.h>

using namespace orchestrator::oms::orders;

int main(int argc, char **argv) {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    std::cout << "\n=== Shoonya Place Order API Test ===\n\n";

    // Read parameters from environment variables
    const char* uidEnv = std::getenv("SHOONYA_UID");
    const char* actidEnv = std::getenv("SHOONYA_ACTID");
    const char* sessionTokenEnv = std::getenv("SHOONYA_SESSION_TOKEN");
    const char* exchEnv = std::getenv("SHOONYA_EXCH");
    const char* tsymEnv = std::getenv("SHOONYA_TSYM");
    const char* qtyEnv = std::getenv("SHOONYA_QTY");
    const char* prcEnv = std::getenv("SHOONYA_PRC");
    const char* prdEnv = std::getenv("SHOONYA_PRD");
    const char* trantypeEnv = std::getenv("SHOONYA_TRANTYPE");
    const char* prctypEnv = std::getenv("SHOONYA_PRCTYP");
    const char* retEnv = std::getenv("SHOONYA_RET");
    
    // Check required environment variables
    if (!uidEnv || !actidEnv || !sessionTokenEnv || !exchEnv || !tsymEnv || 
        !qtyEnv || !prcEnv || !prdEnv || !trantypeEnv || !prctypEnv || !retEnv) {
        std::cerr << "❌ Missing required environment variables!\n";
        std::cerr << "\nRequired variables:\n";
        std::cerr << "  SHOONYA_UID            - User ID\n";
        std::cerr << "  SHOONYA_ACTID          - Account ID (from login response)\n";
        std::cerr << "  SHOONYA_SESSION_TOKEN  - Session token (susertoken from login)\n";
        std::cerr << "  SHOONYA_EXCH           - Exchange (NSE, NFO, CDS, MCX, BSE, BFO)\n";
        std::cerr << "  SHOONYA_TSYM           - Trading symbol (e.g., RELIANCE-EQ)\n";
        std::cerr << "  SHOONYA_QTY            - Order quantity\n";
        std::cerr << "  SHOONYA_PRC            - Order price\n";
        std::cerr << "  SHOONYA_PRD            - Product (C, M, I, B, H)\n";
        std::cerr << "  SHOONYA_TRANTYPE       - Transaction type (B for Buy, S for Sell)\n";
        std::cerr << "  SHOONYA_PRCTYP         - Price type (LMT, MKT, SL-LMT, SL-MKT, etc.)\n";
        std::cerr << "  SHOONYA_RET            - Retention (DAY, EOS, IOC)\n";
        std::cerr << "\nOptional variables:\n";
        std::cerr << "  SHOONYA_TRGPRC         - Trigger price (for SL orders)\n";
        std::cerr << "  SHOONYA_DSCQTY         - Disclosed quantity\n";
        std::cerr << "  SHOONYA_REMARKS        - User remarks\n";
        std::cerr << "  SHOONYA_ORDERSOURCE    - Order source (MOB, WEB, TT)\n";
        std::cerr << "  SHOONYA_BLPRC          - Book loss price (mandatory for B and H products)\n";
        std::cerr << "  SHOONYA_BPPRC          - Book profit price (for Bracket orders)\n";
        std::cerr << "  SHOONYA_TRAILPRC       - Trailing price (for CO and BO)\n";
        std::cerr << "\nExample:\n";
        std::cerr << "  export SHOONYA_UID='FN182960'\n";
        std::cerr << "  export SHOONYA_ACTID='FN182960'\n";
        std::cerr << "  export SHOONYA_SESSION_TOKEN='ecb81375be544fc67f54...'\n";
        std::cerr << "  export SHOONYA_EXCH='NSE'\n";
        std::cerr << "  export SHOONYA_TSYM='RELIANCE-EQ'\n";
        std::cerr << "  export SHOONYA_QTY='50'\n";
        std::cerr << "  export SHOONYA_PRC='1400'\n";
        std::cerr << "  export SHOONYA_PRD='H'\n";
        std::cerr << "  export SHOONYA_TRANTYPE='B'\n";
        std::cerr << "  export SHOONYA_PRCTYP='LMT'\n";
        std::cerr << "  export SHOONYA_RET='DAY'\n";
        std::cerr << "  ./test_shoonya_place_order\n\n";
        return 1;
    }
    
    // Build order parameters
    OrderParams params;
    params.uid = uidEnv;
    params.actid = actidEnv;
    params.exch = exchEnv;
    params.tsym = tsymEnv;
    params.qty = qtyEnv;
    params.prc = prcEnv;
    params.prd = prdEnv;
    params.trantype = trantypeEnv;
    params.prctyp = prctypEnv;
    params.ret = retEnv;
    
    // Optional fields
    const char* trgprcEnv = std::getenv("SHOONYA_TRGPRC");
    const char* dscqtyEnv = std::getenv("SHOONYA_DSCQTY");
    const char* remarksEnv = std::getenv("SHOONYA_REMARKS");
    const char* ordersourceEnv = std::getenv("SHOONYA_ORDERSOURCE");
    const char* blprcEnv = std::getenv("SHOONYA_BLPRC");
    const char* bpprcEnv = std::getenv("SHOONYA_BPPRC");
    const char* trailprcEnv = std::getenv("SHOONYA_TRAILPRC");
    
    if (trgprcEnv) params.trgprc = trgprcEnv;
    if (dscqtyEnv) params.dscqty = dscqtyEnv;
    if (remarksEnv) params.remarks = remarksEnv;
    if (ordersourceEnv) params.ordersource = ordersourceEnv;
    if (blprcEnv) params.blprc = blprcEnv;
    if (bpprcEnv) params.bpprc = bpprcEnv;
    if (trailprcEnv) params.trailprc = trailprcEnv;

    std::cout << "Order Parameters:\n";
    std::cout << "  UID:           " << params.uid << "\n";
    std::cout << "  Account:       " << params.actid << "\n";
    std::cout << "  Exchange:      " << params.exch << "\n";
    std::cout << "  Symbol:        " << params.tsym << "\n";
    std::cout << "  Quantity:      " << params.qty << "\n";
    std::cout << "  Price:         " << params.prc << "\n";
    std::cout << "  Product:       " << params.prd << "\n";
    std::cout << "  Transaction:   " << params.trantype << "\n";
    std::cout << "  Price Type:    " << params.prctyp << "\n";
    std::cout << "  Retention:     " << params.ret << "\n";
    if (!params.trgprc.empty()) {
        std::cout << "  Trigger Price: " << params.trgprc << "\n";
    }
    if (!params.blprc.empty()) {
        std::cout << "  Book Loss Price: " << params.blprc << "\n";
    }
    if (!params.bpprc.empty()) {
        std::cout << "  Book Profit Price: " << params.bpprc << "\n";
    }
    std::cout << "  Session Token: " << sessionTokenEnv << "..." << "\n";
    std::cout << "\n";

    // Create PlaceOrder client
    std::cout << "Creating Shoonya PlaceOrder client...\n";
    ShoonyaPlaceOrder placeOrder(sessionTokenEnv);

    // Place order
    std::cout << "Placing order...\n";
    std::cout << "Endpoint: https://api.shoonya.com/NorenWClientTP/PlaceOrder\n\n";
    
    nlohmann::json result = placeOrder.placeOrder(params);

    // Print results
    std::cout << "\n" << std::string(60, '=') << "\n";
    std::cout << "Place Order Response:\n";
    std::cout << std::string(60, '=') << "\n\n";

    if (result.empty()) {
        std::cerr << "❌ Request failed - returned empty JSON\n";
        std::cerr << "\nPossible reasons:\n";
        std::cerr << "  1. Network connectivity issues\n";
        std::cerr << "  2. Invalid session token (may have expired)\n";
        std::cerr << "  3. Invalid order parameters\n";
        std::cerr << "  4. API endpoint issues\n";
        std::cerr << "  5. Check the logs above for detailed error messages\n";
        return 1;
    }

    // Pretty print the JSON response
    std::cout << result.dump(2) << "\n\n";

    // Check for common response fields
    if (result.contains("stat")) {
        std::string stat;
        if (result["stat"].is_string()) {
            stat = result["stat"].get<std::string>();
        } else {
            stat = result["stat"].dump();
        }
        // Check if status indicates success (case-insensitive)
        std::string statLower = stat;
        std::transform(statLower.begin(), statLower.end(), statLower.begin(), ::tolower);
        // Remove quotes if present
        statLower.erase(std::remove(statLower.begin(), statLower.end(), '"'), statLower.end());
        if (statLower == "ok") {
            std::cout << "✅ Order placed successfully!\n\n";
            
            // Print order number if present
            if (result.contains("norenordno")) {
                std::cout << "Order Number: " << result["norenordno"].get<std::string>() << "\n";
            }
            if (result.contains("request_time")) {
                std::cout << "Request Time: " << result["request_time"].get<std::string>() << "\n";
            }
        } else {
            std::cerr << "⚠️  Order placement failed with status: " << stat << "\n";
            if (result.contains("emsg")) {
                std::cerr << "Error message: " << result["emsg"].get<std::string>() << "\n";
            }
        }
    } else {
        std::cout << "⚠️  Response received but no 'stat' field found\n";
    }

    std::cout << "\n" << std::string(60, '=') << "\n";
    return 0;
}

