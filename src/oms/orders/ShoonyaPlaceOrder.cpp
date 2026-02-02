#include "ShoonyaPlaceOrder.h"
#include "../../networking/Http.h"
#include "../../networking/SSL.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <sstream>
#include <iomanip>
#include <cctype>

namespace beast = boost::beast;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

namespace orchestrator::oms::orders {

using json = nlohmann::json;

//=============================================================================
// URL Encoding Helper
//=============================================================================

std::string ShoonyaPlaceOrder::urlEncode(const std::string& input) {
    std::ostringstream encoded;
    encoded.fill('0');
    encoded << std::hex;

    for (char c : input) {
        // Keep alphanumeric and some special characters as-is
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            encoded << c;
        } else {
            // Encode everything else as %XX
            encoded << '%' << std::setw(2) << static_cast<int>(static_cast<unsigned char>(c));
        }
    }

    return encoded.str();
}

//=============================================================================
// ShoonyaPlaceOrder class implementation
//=============================================================================

ShoonyaPlaceOrder::ShoonyaPlaceOrder(const std::string& sessionToken)
    : sessionToken_(sessionToken) {
}

void ShoonyaPlaceOrder::setSessionToken(const std::string& sessionToken) {
    sessionToken_ = sessionToken;
}

json ShoonyaPlaceOrder::placeOrder(const OrderParams& params) {
    json responseJson;
    const std::string host = "api.shoonya.com";
    const std::string port = "443";
    const std::string target = "/NorenWClientTP/PlaceOrder";
    const int maxRetries = 3;
    
    // Validate mandatory fields based on product type
    // For product types 'B' (Bracket Order) and 'H' (Cover Order), blprc is mandatory
    if ((params.prd == "B" || params.prd == "H") && params.blprc.empty()) {
        spdlog::error("blprc (book loss price) is mandatory for product types 'B' and 'H'");
        responseJson["stat"] = "Not_Ok";
        responseJson["emsg"] = "blprc is mandatory for product types 'B' (Bracket Order) and 'H' (Cover Order)";
        return responseJson;
    }
    
    // Build JSON request data with required fields
    json jData = {
        {"uid", params.uid},
        {"actid", params.actid},
        {"exch", params.exch},
        {"tsym", urlEncode(params.tsym)},  // URL encode trading symbol
        {"qty", params.qty},
        {"prc", params.prc},
        {"prd", params.prd},
        {"trantype", params.trantype},
        {"prctyp", params.prctyp},
        {"ret", params.ret}
    };
    
    // Add optional fields if provided
    if (!params.trgprc.empty()) {
        jData["trgprc"] = params.trgprc;
    }
    if (!params.dscqty.empty()) {
        jData["dscqty"] = params.dscqty;
    }
    if (!params.remarks.empty()) {
        jData["remarks"] = params.remarks;
    }
    if (!params.ordersource.empty()) {
        jData["ordersource"] = params.ordersource;
    }
    if (!params.bpprc.empty()) {
        jData["bpprc"] = params.bpprc;
    }
    // blprc is mandatory for product types 'B' and 'H' (validated above)
    // Include it if provided (for B/H it's guaranteed to be non-empty after validation)
    if (!params.blprc.empty()) {
        jData["blprc"] = params.blprc;
    }
    if (!params.trailprc.empty()) {
        jData["trailprc"] = params.trailprc;
    }
    if (!params.amo.empty()) {
        jData["amo"] = params.amo;
    }
    
    // Add second leg fields if provided (for 2L and 3L orders)
    if (!params.tsym2.empty()) {
        jData["tsym2"] = urlEncode(params.tsym2);
    }
    if (!params.trantype2.empty()) {
        jData["trantype2"] = params.trantype2;
    }
    if (!params.qty2.empty()) {
        jData["qty2"] = params.qty2;
    }
    if (!params.prc2.empty()) {
        jData["prc2"] = params.prc2;
    }
    
    // Add third leg fields if provided (for 3L orders)
    if (!params.tsym3.empty()) {
        jData["tsym3"] = urlEncode(params.tsym3);
    }
    if (!params.trantype3.empty()) {
        jData["trantype3"] = params.trantype3;
    }
    if (!params.qty3.empty()) {
        jData["qty3"] = params.qty3;
    }
    if (!params.prc3.empty()) {
        jData["prc3"] = params.prc3;
    }
    
    // Shoonya API expects form-encoded data: jData={...}&jKey=...
    std::string jsonStr = jData.dump(-1);  // Compact JSON
    std::string bodyStr = "jData=" + jsonStr + "&jKey=" + sessionToken_;
    
    spdlog::info("Place Order Request:");
    spdlog::info("  UID: {}", params.uid);
    spdlog::info("  Account: {}", params.actid);
    spdlog::info("  Exchange: {}", params.exch);
    spdlog::info("  Symbol: {} (encoded: {})", params.tsym, urlEncode(params.tsym));
    spdlog::info("  Quantity: {}", params.qty);
    spdlog::info("  Price: {}", params.prc);
    spdlog::info("  Product: {}", params.prd);
    spdlog::info("  Transaction: {}", params.trantype);
    spdlog::info("  Price Type: {}", params.prctyp);
    spdlog::info("  Retention: {}", params.ret);
    if (!params.blprc.empty()) {
        spdlog::info("  Book Loss Price: {}", params.blprc);
    }
    if (!params.bpprc.empty()) {
        spdlog::info("  Book Profit Price: {}", params.bpprc);
    }
    spdlog::debug("  Request JSON: {}", jsonStr);
    spdlog::debug("  Request body: {}", bodyStr);

    // Create IO context and SSL context
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    
    if (!networking::configure_ssl_context(ctx)) {
        spdlog::error("Failed to configure SSL context");
        return responseJson;
    }

    // Create HTTP client
    networking::HttpClient client(ioc, ctx);

    // Synchronization for async callback
    std::mutex mtx;
    std::condition_variable cv;
    bool request_completed = false;
    networking::HttpResponse last_response;
    int completed_attempt = -1;

    for (int attempt = 0; attempt < maxRetries; ++attempt) {
        spdlog::info("Outgoing POST Request to https://{} {} (Attempt {}/{})", 
                     host, target, (attempt + 1), maxRetries);

        // Reset completion flag
        {
            std::lock_guard<std::mutex> lock(mtx);
            request_completed = false;
            completed_attempt = -1;
        }

        // Configure request
        networking::HttpRequestConfig config;
        config.method = beast::http::verb::post;
        config.target = target;
        config.body = bodyStr;
        config.headers = {
            {"Content-Type", "application/json"}
        };
        config.timeout = std::chrono::seconds(10);

        // Make async request
        client.request(
            host,
            port,
            config,
            [&mtx, &cv, &request_completed, &last_response, &completed_attempt, attempt, &ioc](
                const networking::HttpResponse& result) {
                std::lock_guard<std::mutex> lock(mtx);
                last_response = result;
                completed_attempt = attempt;
                request_completed = true;
                // Stop IO context when done
                ioc.stop();
                cv.notify_one();
            });

        // Run IO context in a separate thread
        std::thread io_thread([&ioc]() {
            try {
                ioc.run();
            } catch (const std::exception& e) {
                spdlog::error("IO Context exception: {}", e.what());
            }
        });

        // Wait for response with timeout
        std::unique_lock<std::mutex> lock(mtx);
        bool timed_out = !cv.wait_for(lock, std::chrono::seconds(15), [&request_completed] {
            return request_completed;
        });

        // Stop IO context if still running
        if (!request_completed) {
            ioc.stop();
        }
        
        // Wait for thread to finish
        io_thread.join();
        
        // Restart IO context for next attempt
        ioc.restart();

        if (timed_out) {
            spdlog::warn("Request Timeout (Attempt {}/{})", (attempt + 1), maxRetries);
            if (attempt < maxRetries - 1) {
                int delayMs = (attempt + 1) * 1000;
                spdlog::info("Retrying in {}ms...", delayMs);
                std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
            }
            continue;
        }

        // Check if this was the completed attempt
        if (completed_attempt == attempt && last_response.success()) {
            try {
                responseJson = json::parse(last_response.body());
                spdlog::info("Request successful on attempt {}", (attempt + 1));
                spdlog::debug("Response: {}", responseJson.dump(2));
                return responseJson;
            } catch (const std::exception& e) {
                spdlog::error("Failed to parse JSON response: {}", e.what());
                spdlog::debug("Response body: {}", last_response.body());
            }
        } else if (completed_attempt == attempt) {
            spdlog::error("Request Failed (Attempt {}/{}): {}", 
                         (attempt + 1), maxRetries, last_response.error.message());
            if (last_response.error.value() != 0) {
                spdlog::error("Error code: {}", last_response.error.value());
            }
            if (!last_response.body().empty()) {
                spdlog::debug("Response body: {}", last_response.body());
            }
        }

        // If not the last attempt, wait before retrying
        if (attempt < maxRetries - 1) {
            int delayMs = (attempt + 1) * 1000; // Exponential backoff: 1s, 2s, 3s...
            spdlog::info("Retrying in {}ms...", delayMs);
            std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        }
    }

    spdlog::error("All {} attempts failed", maxRetries);
    return responseJson; // Returns empty json on failure
}

} // namespace orchestrator::oms::orders

