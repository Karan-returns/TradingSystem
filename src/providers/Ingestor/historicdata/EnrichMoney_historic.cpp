#include "EnrichMoney_historic.h"
#include "../../../networking/Http.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <sstream>

namespace orchestrator::ingestor::historic {

using json = nlohmann::json;

//=============================================================================
// EnrichMoneyHistoric class implementation
//=============================================================================

EnrichMoneyHistoric::EnrichMoneyHistoric(const nlohmann::json& authToken)
    : authToken_(authToken),
      user_id_(""),
      token_("") {
    
    if (!extractAuthCredentials()) {
        spdlog::error("[EnrichMoneyHistoric] Failed to extract authentication credentials");
    }
}

bool EnrichMoneyHistoric::extractAuthCredentials() {
    if (!authToken_.contains("data") || !authToken_["data"].is_array() || authToken_["data"].empty()) {
        spdlog::error("[EnrichMoneyHistoric] Invalid authToken: missing or empty data array");
        return false;
    }

    user_id_ = authToken_["data"][0].value("user_id", "");
    token_ = authToken_["data"][0].value("x_authorization", "");
    
    if (user_id_.empty() || token_.empty()) {
        spdlog::error("[EnrichMoneyHistoric] Missing user_id or x_authorization in authToken");
        return false;
    }

    return true;
}

json EnrichMoneyHistoric::getHistoricData(const std::string& symbol,
                                         const std::string& interval,
                                         const std::string& start,
                                         const std::string& end,
                                         const std::string& exch,
                                         const std::string& period) {
    json responseJson;
    
    // Validate credentials
    if (user_id_.empty() || token_.empty()) {
        spdlog::error("[EnrichMoneyHistoric] Cannot fetch data: authentication credentials not available");
        return responseJson;
    }

    const std::string host = "chart.enrichmoney.in";
    const std::string port = "2053";
    const int maxRetries = 3;

    // Build query string
    std::ostringstream queryStream;
    queryStream << "/v2/pricedatafeed"
                << "?exch=" << exch
                << "&identifier=" << symbol
                << "&startdate=" << start
                << "&enddate=" << end
                << "&interval=" << interval
                << "&period=" << period;
    
    std::string target = queryStream.str();

    // Create IO context and SSL context
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    
    // Note: EnrichMoney chart API has certificate issues, so we disable verification
    // This matches the original libcurl implementation behavior
    ctx.set_verify_mode(ssl::verify_none);
    ctx.set_default_verify_paths(); // Still load default paths for other connections

    // Create HTTP client
    networking::HttpClient client(ioc, ctx);

    // Synchronization for async callback
    std::mutex mtx;
    std::condition_variable cv;
    bool request_completed = false;
    networking::HttpResponse last_response;
    int completed_attempt = -1;

    for (int attempt = 0; attempt < maxRetries; ++attempt) {
        spdlog::info("[EnrichMoneyHistoric] Outgoing GET Request to https://{}:{}{} (Attempt {}/{})", 
                     host, port, target, (attempt + 1), maxRetries);
        spdlog::debug("[EnrichMoneyHistoric] Symbol: {}, Interval: {}, Start: {}, End: {}, Exch: {}, Period: {}", 
                     symbol, interval, start, end, exch, period);

        // Reset completion flag
        {
            std::lock_guard<std::mutex> lock(mtx);
            request_completed = false;
            completed_attempt = -1;
        }

        // Configure request headers
        std::map<std::string, std::string> headers = {
            {"user-id", user_id_},
            {"Authorization", token_}
        };

        // Make async GET request
        client.get(
            host,
            port,
            target,
            headers,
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
                spdlog::error("[EnrichMoneyHistoric] IO Context exception: {}", e.what());
            }
        });

        // Wait for response with timeout
        std::unique_lock<std::mutex> lock(mtx);
        bool timed_out = !cv.wait_for(lock, std::chrono::seconds(20), [&request_completed] {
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
            spdlog::warn("[EnrichMoneyHistoric] Request Timeout (Attempt {}/{})", (attempt + 1), maxRetries);
            if (attempt < maxRetries - 1) {
                int delayMs = (attempt + 1) * 1000;
                spdlog::info("[EnrichMoneyHistoric] Retrying in {}ms...", delayMs);
                std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
            }
            continue;
        }

        // Check if this was the completed attempt
        if (completed_attempt == attempt && last_response.success()) {
            int status_code = last_response.status_code();
            if (status_code == 200) {
                try {
                    responseJson = json::parse(last_response.body());
                    spdlog::info("[EnrichMoneyHistoric] Request successful on attempt {}", (attempt + 1));
                    spdlog::debug("[EnrichMoneyHistoric] Response: {}", responseJson.dump(2));
                    return responseJson;
                } catch (const std::exception& e) {
                    spdlog::error("[EnrichMoneyHistoric] Failed to parse JSON response: {}", e.what());
                    spdlog::debug("[EnrichMoneyHistoric] Response body: {}", last_response.body());
                }
            } else {
                spdlog::error("[EnrichMoneyHistoric] HTTP error: {} (Attempt {}/{})", 
                             status_code, (attempt + 1), maxRetries);
                spdlog::debug("[EnrichMoneyHistoric] Response body: {}", last_response.body());
            }
        } else if (completed_attempt == attempt) {
            spdlog::error("[EnrichMoneyHistoric] Request Failed (Attempt {}/{}): {}", 
                         (attempt + 1), maxRetries, last_response.error.message());
            if (last_response.error.value() != 0) {
                spdlog::error("[EnrichMoneyHistoric] Error code: {}", last_response.error.value());
            }
            if (!last_response.body().empty()) {
                spdlog::debug("[EnrichMoneyHistoric] Response body: {}", last_response.body());
            }
        }

        // If not the last attempt, wait before retrying
        if (attempt < maxRetries - 1) {
            int delayMs = (attempt + 1) * 1000; // Exponential backoff: 1s, 2s, 3s...
            spdlog::info("[EnrichMoneyHistoric] Retrying in {}ms...", delayMs);
            std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        }
    }

    spdlog::error("[EnrichMoneyHistoric] All {} attempts failed", maxRetries);
    return responseJson; // Returns empty json on failure
}

} // namespace orchestrator::ingestor::historic
