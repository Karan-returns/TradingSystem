#include "ShoonyaMarketWatch.h"
#include "../../networking/Http.h"
#include "../../networking/SSL.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <sstream>
#include <iomanip>

namespace beast = boost::beast;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

namespace orchestrator::oms::marketwatch {

using json = nlohmann::json;

//=============================================================================
// ShoonyaMarketWatch class implementation
//=============================================================================

ShoonyaMarketWatch::ShoonyaMarketWatch(const std::string& sessionToken)
    : sessionToken_(sessionToken) {
}

void ShoonyaMarketWatch::setSessionToken(const std::string& sessionToken) {
    sessionToken_ = sessionToken;
}

json ShoonyaMarketWatch::getMarketWatch(const std::string& uid, const std::string& wlname) {
    json responseJson;
    const std::string host = "api.shoonya.com";
    const std::string port = "443";
    const std::string target = "/NorenWClientTP/MarketWatch";
    const int maxRetries = 3;
    
    // Build JSON request data
    json jData = {
        {"uid", uid},
        {"wlname", wlname}
    };
    
    // Shoonya API expects form-encoded data: jData={...}&jKey=...
    // Note: Even though Content-Type is application/json, the body format is form-encoded
    std::string jsonStr = jData.dump(-1);  // Compact JSON
    std::string bodyStr = "jData=" + jsonStr + "&jKey=" + sessionToken_;
    
    spdlog::info("MarketWatch Request:");
    spdlog::info("  UID: {}", uid);
    spdlog::info("  Watchlist: {}", wlname);
    spdlog::info("  Request JSON: {}", jsonStr);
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

} // namespace orchestrator::oms::marketwatch

