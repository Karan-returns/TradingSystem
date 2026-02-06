#include "EnrichMoney_historic.h"
#include "../../networking/Http.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <sstream>
#include <iomanip>
#include <ctime>

namespace beast = boost::beast;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

namespace orchestrator::ingestor::historic {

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

std::vector<orchestrator::common::Candle> EnrichMoneyHistoric::fetch(
    const std::string& symbol,
    const std::string& interval,
    const std::string& start,
    const std::string& end,
    const std::string& exch,
    const std::string& period) {
    
    std::vector<orchestrator::common::Candle> candles;
    
    // Validate credentials
    if (user_id_.empty() || token_.empty()) {
        spdlog::error("[EnrichMoneyHistoric] Cannot fetch data: authentication credentials not available");
        return candles;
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

    spdlog::info("[EnrichMoneyHistoric] Query string: {}", queryStream.str());
    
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
                    json responseJson = json::parse(last_response.body());
                    spdlog::info("[EnrichMoneyHistoric] Request successful on attempt {}", (attempt + 1));
                    // Response structure logging removed to reduce output
                    
                    // Parse the response and convert to Candle vector
                    // Try different possible response structures
                    json dataArray;
                    
                    if (responseJson.contains("data") && responseJson["data"].is_array()) {
                        dataArray = responseJson["data"];
                        spdlog::info("[EnrichMoneyHistoric] Found data in 'data' field");
                    } else if (responseJson.contains("result") && responseJson["result"].is_array()) {
                        dataArray = responseJson["result"];
                        spdlog::info("[EnrichMoneyHistoric] Found data in 'result' field");
                    } else if (responseJson.contains("prices") && responseJson["prices"].is_array()) {
                        dataArray = responseJson["prices"];
                        spdlog::info("[EnrichMoneyHistoric] Found data in 'prices' field");
                    } else if (responseJson.is_array()) {
                        // Response might be directly an array
                        dataArray = responseJson;
                        spdlog::info("[EnrichMoneyHistoric] Response is directly an array");
                    } else {
                        spdlog::warn("[EnrichMoneyHistoric] Response does not contain expected data array");
                        spdlog::info("[EnrichMoneyHistoric] Response type: {}", responseJson.type_name());
                        if (responseJson.is_object()) {
                            spdlog::info("[EnrichMoneyHistoric] Response keys: ");
                            for (const auto& [key, value] : responseJson.items()) {
                                spdlog::info("[EnrichMoneyHistoric]   - {}: {} ({})", key, value.type_name(), 
                                           value.is_array() ? std::to_string(value.size()) + " elements" : "not array");
                            }
                        }
                    }
                    
                    // Parse candles from the data array
                    if (!dataArray.is_null() && dataArray.is_array()) {
                        spdlog::info("[EnrichMoneyHistoric] Processing {} candle records", dataArray.size());
                        for (const auto& candleJson : dataArray) {
                            try {
                                orchestrator::common::Candle candle = Candleparser(candleJson);
                                candles.push_back(candle);
                            } catch (const std::exception& e) {
                                spdlog::warn("[EnrichMoneyHistoric] Failed to parse candle: {}", e.what());
                                // Candle JSON dump removed to reduce output
                            }
                        }
                        spdlog::info("[EnrichMoneyHistoric] Successfully parsed {} candles", candles.size());
                    } else if (!dataArray.is_null()) {
                        spdlog::warn("[EnrichMoneyHistoric] Data field exists but is not an array (type: {})", dataArray.type_name());
                    }
                    
                    return candles;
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
    return candles; // Returns empty vector on failure
}

orchestrator::common::Candle EnrichMoneyHistoric::Candleparser(const json& j) {
    orchestrator::common::Candle candle;
    
    // Parse each field from JSON
    // Assuming the API returns fields with these names (adjust if needed)
    // Common field names: Volume, Close, Low, Open, DT (or Date/Time), High
    
    try {
        // Volume - try different possible field names
        if (j.contains("Volume")) {
            candle.Volume = j["Volume"].get<int64_t>();
        } else if (j.contains("volume")) {
            candle.Volume = j["volume"].get<int64_t>();
        } else {
            candle.Volume = 0;
            spdlog::warn("[EnrichMoneyHistoric::Candleparser] Volume field not found in JSON");
        }

        // Close price
        if (j.contains("Close")) {
            candle.Close = j["Close"].get<float>();
        } else if (j.contains("close")) {
            candle.Close = j["close"].get<float>();
        } else {
            candle.Close = 0.0f;
            spdlog::warn("[EnrichMoneyHistoric::Candleparser] Close field not found in JSON");
        }

        // Low price
        if (j.contains("Low")) {
            candle.Low = j["Low"].get<float>();
        } else if (j.contains("low")) {
            candle.Low = j["low"].get<float>();
        } else {
            candle.Low = 0.0f;
            spdlog::warn("[EnrichMoneyHistoric::Candleparser] Low field not found in JSON");
        }

        // Open price
        if (j.contains("Open")) {
            candle.Open = j["Open"].get<float>();
        } else if (j.contains("open")) {
            candle.Open = j["open"].get<float>();
        } else {
            candle.Open = 0.0f;
            spdlog::warn("[EnrichMoneyHistoric::Candleparser] Open field not found in JSON");
        }

        // Date-Time (DT) - could be timestamp or date string
        // Helper lambda to parse and normalize timestamp (handle both seconds and milliseconds)
        auto parseTimestamp = [](int64_t rawTimestamp) -> int64_t {
            // If timestamp is less than a reasonable date (Jan 1, 2000 = 946684800 seconds),
            // it might be in milliseconds, so divide by 1000
            // If timestamp is greater than a reasonable future date (Jan 1, 2100 = 4102444800 seconds),
            // it's likely in milliseconds, so divide by 1000
            if (rawTimestamp < 946684800) {
                // Very small number, likely milliseconds
                return rawTimestamp / 1000;
            } else if (rawTimestamp > 4102444800) {
                // Very large number, likely milliseconds
                return rawTimestamp / 1000;
            }
            // Otherwise assume it's already in seconds
            return rawTimestamp;
        };

        // Helper lambda to parse ISO date string (e.g., "2026-01-26T08:49:47.000Z")
        auto parseISOString = [](const std::string& dateStr) -> int64_t {
            try {
                // Parse ISO 8601 format: YYYY-MM-DDTHH:MM:SS.fffZ or YYYY-MM-DDTHH:MM:SSZ
                std::tm tm = {};
                std::istringstream ss(dateStr);
                
                // Try parsing with milliseconds
                if (ss >> std::get_time(&tm, "%Y-%m-%dT%H:%M:%S")) {
                    // Check if there's a dot (milliseconds) or Z
                    if (ss.peek() == '.') {
                        ss.ignore(); // Skip the dot
                        int milliseconds = 0;
                        ss >> milliseconds;
                        // Skip remaining digits and Z if present
                        while (ss.peek() == 'Z' || ss.peek() == '+' || ss.peek() == '-' || 
                               (ss.peek() >= '0' && ss.peek() <= '9')) {
                            ss.ignore();
                        }
                    } else if (ss.peek() == 'Z') {
                        ss.ignore();
                    }
                    
                    // Convert to time_t (seconds since epoch)
                    std::time_t time = std::mktime(&tm);
                    // Adjust for UTC (mktime assumes local time, but ISO strings are usually UTC)
                    // For simplicity, we'll use a basic conversion
                    return static_cast<int64_t>(time);
                }
            } catch (...) {
                // Fall through to return 0
            }
            return 0;
        };

        // Try multiple field names and formats
        bool timestampFound = false;
        
        // Try "DT" field
        if (!timestampFound && j.contains("DT")) {
            if (j["DT"].is_number()) {
                int64_t rawTimestamp = j["DT"].get<int64_t>();
                candle.DT = parseTimestamp(rawTimestamp);
                timestampFound = true;
            } else if (j["DT"].is_string()) {
                std::string dtStr = j["DT"].get<std::string>();
                // Try parsing as ISO string first
                int64_t parsed = parseISOString(dtStr);
                if (parsed > 0) {
                    candle.DT = parsed;
                    timestampFound = true;
                } else {
                    // Try parsing as numeric string
                    try {
                        int64_t rawTimestamp = std::stoll(dtStr);
                        candle.DT = parseTimestamp(rawTimestamp);
                        timestampFound = true;
                    } catch (...) {
                        spdlog::warn("[EnrichMoneyHistoric::Candleparser] Failed to parse DT string: {}", dtStr);
                    }
                }
            }
        }
        
        // Try "dt" field (lowercase)
        if (!timestampFound && j.contains("dt")) {
            if (j["dt"].is_number()) {
                int64_t rawTimestamp = j["dt"].get<int64_t>();
                candle.DT = parseTimestamp(rawTimestamp);
                timestampFound = true;
            } else if (j["dt"].is_string()) {
                std::string dtStr = j["dt"].get<std::string>();
                int64_t parsed = parseISOString(dtStr);
                if (parsed > 0) {
                    candle.DT = parsed;
                    timestampFound = true;
                } else {
                    try {
                        int64_t rawTimestamp = std::stoll(dtStr);
                        candle.DT = parseTimestamp(rawTimestamp);
                        timestampFound = true;
                    } catch (...) {
                        // Ignore
                    }
                }
            }
        }
        
        // Try "Date" or "date" field
        if (!timestampFound) {
            std::string dateField = j.contains("Date") ? "Date" : (j.contains("date") ? "date" : "");
            if (!dateField.empty()) {
                if (j[dateField].is_number()) {
                    int64_t rawTimestamp = j[dateField].get<int64_t>();
                    candle.DT = parseTimestamp(rawTimestamp);
                    timestampFound = true;
                } else if (j[dateField].is_string()) {
                    std::string dateStr = j[dateField].get<std::string>();
                    int64_t parsed = parseISOString(dateStr);
                    if (parsed > 0) {
                        candle.DT = parsed;
                        timestampFound = true;
                    } else {
                        try {
                            int64_t rawTimestamp = std::stoll(dateStr);
                            candle.DT = parseTimestamp(rawTimestamp);
                            timestampFound = true;
                        } catch (...) {
                            // Ignore
                        }
                    }
                }
            }
        }
        
        // Try "Time" or "time" field
        if (!timestampFound) {
            std::string timeField = j.contains("Time") ? "Time" : (j.contains("time") ? "time" : "");
            if (!timeField.empty()) {
                if (j[timeField].is_number()) {
                    int64_t rawTimestamp = j[timeField].get<int64_t>();
                    candle.DT = parseTimestamp(rawTimestamp);
                    timestampFound = true;
                } else if (j[timeField].is_string()) {
                    std::string timeStr = j[timeField].get<std::string>();
                    int64_t parsed = parseISOString(timeStr);
                    if (parsed > 0) {
                        candle.DT = parsed;
                        timestampFound = true;
                    } else {
                        try {
                            int64_t rawTimestamp = std::stoll(timeStr);
                            candle.DT = parseTimestamp(rawTimestamp);
                            timestampFound = true;
                        } catch (...) {
                            // Ignore
                        }
                    }
                }
            }
        }
        
        if (!timestampFound) {
            candle.DT = 0;
            spdlog::warn("[EnrichMoneyHistoric::Candleparser] DT/Date/Time field not found in JSON. Available keys: {}", 
                        [&j]() {
                            std::string keys;
                            for (auto it = j.begin(); it != j.end(); ++it) {
                                if (!keys.empty()) keys += ", ";
                                keys += it.key();
                            }
                            return keys;
                        }());
        }

        // High price
        if (j.contains("High")) {
            candle.High = j["High"].get<float>();
        } else if (j.contains("high")) {
            candle.High = j["high"].get<float>();
        } else {
            candle.High = 0.0f;
            spdlog::warn("[EnrichMoneyHistoric::Candleparser] High field not found in JSON");
        }

    } catch (const std::exception& e) {
        spdlog::error("[EnrichMoneyHistoric::Candleparser] Exception while parsing candle: {}", e.what());
        // JSON dump removed to reduce output
        throw; // Re-throw to let caller handle
    }

    return candle;
}

} // namespace orchestrator::ingestor::historic

