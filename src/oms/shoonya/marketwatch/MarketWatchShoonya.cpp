#include "MarketWatchShoonya.h"
#include "../../../networking/Http.h"
#include "../../../networking/SSL.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <sstream>
#include <iomanip>

namespace orchestrator::oms::shoonya::marketwatch {

using json = nlohmann::json;

// Helper function to URL encode a string
std::string urlEncode(const std::string& value) {
    std::ostringstream escaped;
    escaped.fill('0');
    escaped << std::hex;

    for (char c : value) {
        // Keep alphanumeric and other accepted characters as-is
        if (isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            escaped << c;
        } else if (c == ' ') {
            escaped << '+';
        } else {
            // Percent-encode everything else
            escaped << '%' << std::setw(2) << int((unsigned char)c);
        }
    }

    return escaped.str();
}

//=============================================================================
// MarketWatchShoonya class implementation
//=============================================================================

MarketWatchShoonya::MarketWatchShoonya(const std::string& uid,
                                       const std::string& jKey)
    : uid_(uid),
      jKey_(jKey) {
}

json MarketWatchShoonya::getMarketWatch(const std::string& wlname) {
    json jData = {{"uid", uid_}, {"wlname", wlname}};
    return makeRequest(jData);
}

json MarketWatchShoonya::getWatchlists() {
    // Shoonya API might use a different endpoint or parameter for getting all watchlists
    // For now, we'll use the same endpoint with an empty or special wlname
    // This might need to be adjusted based on actual API documentation
    json jData = {{"uid", uid_}, {"wlname", ""}};  // Empty might return all watchlists, or use a special value
    return makeRequest(jData);
}

json MarketWatchShoonya::addToWatchlist(const std::string& wlname,
                                        const std::vector<std::string>& instruments) {
    // Shoonya API format for adding instruments might differ
    // This is a placeholder implementation - adjust based on actual API docs
    json jData = {{"uid", uid_}, {"wlname", wlname}, {"scrips", instruments}};  // Adjust field name based on actual API
    return makeRequest(jData);
}

json MarketWatchShoonya::removeFromWatchlist(const std::string& wlname,
                                              const std::vector<std::string>& instruments) {
    // Shoonya API format for removing instruments might differ
    // This is a placeholder implementation - adjust based on actual API docs
    json jData = {{"uid", uid_}, {"wlname", wlname}, {"scrips", instruments}};  // Adjust field name based on actual API
    return makeRequest(jData);
}

json MarketWatchShoonya::makeRequest(const json& jData) {
    json responseJson;
    const int maxRetries = 3;
    
    // Build form-encoded request body: jData=...&jKey=...
    // jData is a JSON string that should be URL-encoded, but jKey should be encoded as-is
    std::string jDataStr = jData.dump();
    std::string formBody = "jData=" + urlEncode(jDataStr) + "&jKey=" + urlEncode(jKey_);

    // Create IO context and SSL context
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    
    if (!networking::configure_ssl_context(ctx)) {
        spdlog::error("[MarketWatchShoonya] Failed to configure SSL context");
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
        spdlog::info("[MarketWatchShoonya] Outgoing POST Request to https://{} {} (Attempt {}/{})", 
                     host_, target_, (attempt + 1), maxRetries);
        spdlog::debug("[MarketWatchShoonya] Request body: {}", formBody);

        // Reset completion flag
        {
            std::lock_guard<std::mutex> lock(mtx);
            request_completed = false;
            completed_attempt = -1;
        }

        // Configure request headers
        // Shoonya MarketWatch endpoint expects form-encoded data
        std::map<std::string, std::string> headers = {
            {"Content-Type", "application/x-www-form-urlencoded"}
        };

        // Configure request
        networking::HttpRequestConfig config;
        config.method = beast::http::verb::post;
        config.target = target_;
        config.body = formBody;
        config.headers = headers;
        config.timeout = std::chrono::seconds(10);

        // Make async request
        client.request(
            host_,
            port_,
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
                spdlog::error("[MarketWatchShoonya] IO Context exception: {}", e.what());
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
            spdlog::warn("[MarketWatchShoonya] Request Timeout (Attempt {}/{})", (attempt + 1), maxRetries);
            if (attempt < maxRetries - 1) {
                int delayMs = (attempt + 1) * 1000;
                spdlog::info("[MarketWatchShoonya] Retrying in {}ms...", delayMs);
                std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
            }
            continue;
        }

        // Check if this was the completed attempt
        if (completed_attempt == attempt && last_response.success()) {
            try {
                responseJson = json::parse(last_response.body());
                spdlog::info("[MarketWatchShoonya] Request successful on attempt {}", (attempt + 1));
                spdlog::debug("[MarketWatchShoonya] Response: {}", responseJson.dump(2));
                return responseJson;
            } catch (const std::exception& e) {
                spdlog::error("[MarketWatchShoonya] Failed to parse JSON response: {}", e.what());
                spdlog::debug("[MarketWatchShoonya] Response body: {}", last_response.body());
            }
        } else if (completed_attempt == attempt) {
            spdlog::error("[MarketWatchShoonya] Request Failed (Attempt {}/{}): {}", 
                         (attempt + 1), maxRetries, last_response.error.message());
            if (last_response.error.value() != 0) {
                spdlog::error("[MarketWatchShoonya] Error code: {}", last_response.error.value());
            }
            if (!last_response.body().empty()) {
                spdlog::debug("[MarketWatchShoonya] Response body: {}", last_response.body());
            }
        }

        // If not the last attempt, wait before retrying
        if (attempt < maxRetries - 1) {
            int delayMs = (attempt + 1) * 1000; // Exponential backoff: 1s, 2s, 3s...
            spdlog::info("[MarketWatchShoonya] Retrying in {}ms...", delayMs);
            std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        }
    }

    spdlog::error("[MarketWatchShoonya] All {} attempts failed", maxRetries);
    return responseJson; // Returns empty json on failure
}

} // namespace orchestrator::oms::shoonya::marketwatch

