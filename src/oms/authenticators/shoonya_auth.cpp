#include "shoonya_auth.h"
#include "../../networking/Http.h"
#include "../../networking/SSL.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <openssl/sha.h>
#include <sstream>
#include <iomanip>

namespace beast = boost::beast;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;

namespace orchestrator::oms::auth {

using json = nlohmann::json;

//=============================================================================
// SHA256 Helper Function
//=============================================================================

std::string AuthShoonya::sha256(const std::string& input) {
    unsigned char hash[SHA256_DIGEST_LENGTH];
    SHA256_CTX sha256;
    SHA256_Init(&sha256);
    SHA256_Update(&sha256, input.c_str(), input.length());
    SHA256_Final(hash, &sha256);
    
    // Convert to hex string (lowercase, no sign extension issues)
    std::stringstream ss;
    ss << std::hex << std::setfill('0');
    for (int i = 0; i < SHA256_DIGEST_LENGTH; i++) {
        ss << std::setw(2) << static_cast<unsigned int>(hash[i] & 0xFF);
    }
    return ss.str();
}

//=============================================================================
// AuthShoonya class implementation
//=============================================================================

AuthShoonya::AuthShoonya(const std::string& uid,
                         const std::string& password,
                         const std::string& factor2,
                         const std::string& vc,
                         const std::string& apiKey,
                         const std::string& imei,
                         const std::string& apkversion,
                         const std::string& source)
    : uid_(uid),
      factor2_(factor2),
      vc_(vc),
      imei_(imei),
      apkversion_(apkversion),
      source_(source) {
    // Compute SHA256(password) for pwd
    pwdHash_ = sha256(password);
    
    // Compute SHA256(uid|apiKey) for appkey
    std::string appKeyInput = uid + "|" + apiKey;
    appkeyHash_ = sha256(appKeyInput);
    
    spdlog::info("SHA256 Hash Computation:");
    spdlog::info("  Input password: {} (length: {})", std::string(password.length(), '*'), password.length());
    spdlog::info("  Computed pwdHash: {}", pwdHash_);
    spdlog::info("  Input appKey: {}|{}", uid, apiKey);
    spdlog::info("  Computed appkeyHash: {}", appkeyHash_);
}

json AuthShoonya::authenticate() {
    json responseJson;
    const std::string host = "api.shoonya.com";
    const std::string port = "443";
    const std::string target = "/NorenWClientTP/QuickAuth";
    const int maxRetries = 3;
    
    // Build JSON request data
    json jData = {
        {"apkversion", apkversion_},
        {"uid", uid_},
        {"pwd", pwdHash_},      // SHA256(password)
        {"factor2", factor2_},
        {"vc", vc_},
        {"appkey", appkeyHash_}, // SHA256(uid|apiKey)
        {"imei", imei_},
        {"source", source_}
    };
    
    // Shoonya API expects the data as jData parameter in the request body
    // Format: jData={"apkversion":"1.0.0","uid":"...",...}
    // Note: The API accepts this format with Content-Type: application/json
    // Use dump(-1) to ensure compact JSON (no pretty printing)
    std::string jsonStr = jData.dump(-1);
    std::string bodyStr = "jData=" + jsonStr;
    
    spdlog::info("Request JSON: {}", jsonStr);
    spdlog::info("Request body (first 200 chars): {}", bodyStr.substr(0, 200));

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
        spdlog::debug("Request body: {}", bodyStr);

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

//=============================================================================
// Legacy free function for backward compatibility
//=============================================================================

json authenticateShoonyaUser(const std::string& uid,
                             const std::string& password,
                             const std::string& factor2,
                             const std::string& vc,
                             const std::string& apiKey,
                             const std::string& imei,
                             const std::string& apkversion,
                             const std::string& source) {
    AuthShoonya authenticator(uid, password, factor2, vc, apiKey, imei, apkversion, source);
    return authenticator.authenticate();
}

} // namespace orchestrator::oms::auth

