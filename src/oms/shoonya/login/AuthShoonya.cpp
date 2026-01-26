#include "AuthShoonya.h"
#include "../../../networking/Http.h"
#include "../../../networking/SSL.h"
#include <spdlog/spdlog.h>
#include <thread>
#include <chrono>
#include <mutex>
#include <condition_variable>
#include <openssl/sha.h>
#include <sstream>
#include <iomanip>

namespace orchestrator::oms::shoonya::auth {

using json = nlohmann::json;

//=============================================================================
// SHA256 Hashing Utilities
//=============================================================================

std::string AuthShoonya::sha256(const std::string& input) {
    unsigned char hash[SHA256_DIGEST_LENGTH];
    SHA256_CTX sha256;
    
    if (!SHA256_Init(&sha256)) {
        spdlog::error("[AuthShoonya] Failed to initialize SHA256 context");
        return "";
    }
    
    if (!SHA256_Update(&sha256, input.c_str(), input.length())) {
        spdlog::error("[AuthShoonya] Failed to update SHA256 context");
        return "";
    }
    
    if (!SHA256_Final(hash, &sha256)) {
        spdlog::error("[AuthShoonya] Failed to finalize SHA256 hash");
        return "";
    }
    
    // Convert to hexadecimal string (lowercase)
    std::ostringstream oss;
    for (int i = 0; i < SHA256_DIGEST_LENGTH; i++) {
        oss << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(hash[i]);
    }
    
    return oss.str();
}

std::string AuthShoonya::hashPassword(const std::string& password) {
    return sha256(password);
}

std::string AuthShoonya::hashAppKey(const std::string& uid, const std::string& apiKey) {
    std::string combined = uid + "|" + apiKey;
    return sha256(combined);
}

//=============================================================================
// AuthShoonya class implementation
//=============================================================================

AuthShoonya::AuthShoonya(const std::string& uid,
                         const std::string& pwd,
                         const std::string& factor2,
                         const std::string& vc,
                         const std::string& appkey,
                         const std::string& imei,
                         const std::string& cookie)
    : uid_(uid),
      pwd_(pwd),
      factor2_(factor2),
      vc_(vc),
      appkey_(appkey),
      imei_(imei),
      cookie_(cookie),
      authToken_(""),
      authenticated_(false) {
}

AuthShoonya AuthShoonya::createWithPlainCredentials(
    const std::string& uid,
    const std::string& plainPassword,
    const std::string& factor2,
    const std::string& vc,
    const std::string& apiKey,
    const std::string& imei,
    const std::string& cookie) {
    
    // Compute SHA256 hashes
    std::string pwdHash = hashPassword(plainPassword);
    std::string appkeyHash = hashAppKey(uid, apiKey);
    
    spdlog::debug("[AuthShoonya] Computed password hash: {}", pwdHash);
    spdlog::debug("[AuthShoonya] Computed appkey hash: {}", appkeyHash);
    
    // Create and return AuthShoonya instance with hashed credentials
    return AuthShoonya(uid, pwdHash, factor2, vc, appkeyHash, imei, cookie);
}

json AuthShoonya::authenticate() {
    json responseJson;
    const std::string host = "api.shoonya.com";
    const std::string port = "443";
    const std::string target = "/NorenWClientTP/QuickAuth";
    const int maxRetries = 3;
    
    // Build JSON request body
    // Shoonya API expects jData parameter containing the authentication data
    json jData = {
        {"apkversion", apkversion_},
        {"uid", uid_},
        {"pwd", pwd_},
        {"factor2", factor2_},
        {"vc", vc_},
        {"appkey", appkey_},
        {"imei", imei_},
        {"source", source_}
    };
    
    // Wrap in jData key as expected by Shoonya API
    json jsonBody = {
        {"jData", jData}
    };
    std::string jsonStr = jsonBody.dump();

    // Create IO context and SSL context
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    
    if (!networking::configure_ssl_context(ctx)) {
        spdlog::error("[AuthShoonya] Failed to configure SSL context");
        authenticated_ = false;
        authToken_ = "";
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
        spdlog::info("[AuthShoonya] Outgoing POST Request to https://{} {} (Attempt {}/{})", 
                     host, target, (attempt + 1), maxRetries);
        spdlog::debug("[AuthShoonya] Request body: {}", jsonStr);

        // Reset completion flag
        {
            std::lock_guard<std::mutex> lock(mtx);
            request_completed = false;
            completed_attempt = -1;
        }

        // Configure request headers
        std::map<std::string, std::string> headers = {
            {"Content-Type", "application/json"}
        };
        
        // Add cookie header if provided
        if (!cookie_.empty()) {
            headers["Cookie"] = "NWC_ID=" + cookie_;
        }

        // Configure request
        networking::HttpRequestConfig config;
        config.method = beast::http::verb::post;
        config.target = target;
        config.body = jsonStr;
        config.headers = headers;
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
                spdlog::error("[AuthShoonya] IO Context exception: {}", e.what());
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
            spdlog::warn("[AuthShoonya] Request Timeout (Attempt {}/{})", (attempt + 1), maxRetries);
            if (attempt < maxRetries - 1) {
                int delayMs = (attempt + 1) * 1000;
                spdlog::info("[AuthShoonya] Retrying in {}ms...", delayMs);
                std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
            }
            continue;
        }

        // Check if this was the completed attempt
        if (completed_attempt == attempt && last_response.success()) {
            try {
                responseJson = json::parse(last_response.body());
                spdlog::info("[AuthShoonya] Request successful on attempt {}", (attempt + 1));
                spdlog::debug("[AuthShoonya] Response: {}", responseJson.dump(2));
                
                // Extract auth token from response (Shoonya typically returns "susertoken" or "token")
                if (responseJson.contains("susertoken")) {
                    authToken_ = responseJson["susertoken"].get<std::string>();
                    authenticated_ = true;
                } else if (responseJson.contains("token")) {
                    authToken_ = responseJson["token"].get<std::string>();
                    authenticated_ = true;
                } else if (responseJson.contains("stat") && responseJson["stat"] == "Ok") {
                    // If status is Ok but no explicit token field, mark as authenticated
                    authenticated_ = true;
                } else {
                    authenticated_ = false;
                    authToken_ = "";
                }
                
                return responseJson;
            } catch (const std::exception& e) {
                spdlog::error("[AuthShoonya] Failed to parse JSON response: {}", e.what());
                spdlog::debug("[AuthShoonya] Response body: {}", last_response.body());
                authenticated_ = false;
                authToken_ = "";
            }
        } else if (completed_attempt == attempt) {
            spdlog::error("[AuthShoonya] Request Failed (Attempt {}/{}): {}", 
                         (attempt + 1), maxRetries, last_response.error.message());
            if (last_response.error.value() != 0) {
                spdlog::error("[AuthShoonya] Error code: {}", last_response.error.value());
            }
            if (!last_response.body().empty()) {
                spdlog::debug("[AuthShoonya] Response body: {}", last_response.body());
            }
            authenticated_ = false;
            authToken_ = "";
        }

        // If not the last attempt, wait before retrying
        if (attempt < maxRetries - 1) {
            int delayMs = (attempt + 1) * 1000; // Exponential backoff: 1s, 2s, 3s...
            spdlog::info("[AuthShoonya] Retrying in {}ms...", delayMs);
            std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        }
    }

    spdlog::error("[AuthShoonya] All {} attempts failed", maxRetries);
    authenticated_ = false;
    authToken_ = "";
    return responseJson; // Returns empty json on failure
}

json AuthShoonya::login() {
    // login() is an alias for authenticate() for IomsLogin interface
    return authenticate();
}

std::string AuthShoonya::getAuthToken() const {
    return authToken_;
}

bool AuthShoonya::isAuthenticated() const {
    return authenticated_;
}

//=============================================================================
// Legacy free function for backward compatibility
//=============================================================================

json authenticateShoonya(const std::string& uid,
                         const std::string& pwd,
                         const std::string& factor2,
                         const std::string& vc,
                         const std::string& appkey,
                         const std::string& imei,
                         const std::string& cookie) {
    AuthShoonya authenticator(uid, pwd, factor2, vc, appkey, imei, cookie);
    return authenticator.authenticate();
}

} // namespace orchestrator::oms::shoonya::auth

