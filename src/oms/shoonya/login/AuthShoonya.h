#pragma once

#include <string>
#include <nlohmann/json.hpp>
#include "../../../interfaces/IAuthenticator.h"
#include "../../../interfaces/oms/IomsLogin.h"

namespace orchestrator::oms::shoonya::auth {

/**
 * Authenticator implementation for Shoonya authentication service.
 * Implements both IAuthenticator and IomsLogin interfaces for HTTP-based authentication.
 * 
 * Shoonya API uses QuickAuth endpoint for login authentication.
 * Endpoint: https://api.shoonya.com/NorenWClientTP/QuickAuth
 * 
 * Password and AppKey must be SHA256 hashed:
 * - Password: SHA256(plain_password)
 * - AppKey: SHA256(uid + "|" + apiKey)
 */
class AuthShoonya : public orchestrator::interfaces::IAuthenticator,
                     public orchestrator::interfaces::oms::IomsLogin {
public:
    /**
     * Constructor with pre-hashed credentials
     * 
     * @param uid User ID
     * @param pwd Password (SHA256 hash)
     * @param factor2 Second factor authentication (e.g., TOTP)
     * @param vc Vendor code (typically uid + "_U")
     * @param appkey Application key (SHA256 hash of uid + "|" + apiKey)
     * @param imei IMEI/Device identifier
     * @param cookie Optional cookie value (NWC_ID)
     */
    AuthShoonya(const std::string& uid,
                const std::string& pwd,
                const std::string& factor2,
                const std::string& vc,
                const std::string& appkey,
                const std::string& imei = "DESKTOP123",
                const std::string& cookie = "");

    /**
     * Constructor with plain credentials (automatically computes SHA256 hashes)
     * 
     * @param uid User ID
     * @param plainPassword Plain text password (will be SHA256 hashed)
     * @param factor2 Second factor authentication (e.g., TOTP)
     * @param vc Vendor code (typically uid + "_U")
     * @param apiKey Plain API key (will be used to compute SHA256(uid + "|" + apiKey))
     * @param imei IMEI/Device identifier
     * @param cookie Optional cookie value (NWC_ID)
     */
    static AuthShoonya createWithPlainCredentials(
        const std::string& uid,
        const std::string& plainPassword,
        const std::string& factor2,
        const std::string& vc,
        const std::string& apiKey,
        const std::string& imei = "DESKTOP123",
        const std::string& cookie = "");

    /**
     * Perform authentication with the configured upstream service.
     * 
     * @return JSON response from the authentication API (empty JSON on failure)
     */
    nlohmann::json authenticate() override;

    /**
     * Perform login authentication with the OMS provider (IomsLogin interface).
     * 
     * @return JSON response from the login API (empty JSON on failure)
     */
    nlohmann::json login() override;

    /**
     * Get the authentication token/session ID from the last successful login.
     * 
     * @return Authentication token or session ID as string.
     *         Returns empty string if not logged in or login failed.
     */
    std::string getAuthToken() const override;

    /**
     * Check if currently authenticated/logged in.
     * 
     * @return true if authenticated, false otherwise
     */
    bool isAuthenticated() const override;

    /**
     * Compute SHA256 hash of a string
     * 
     * @param input Input string to hash
     * @return SHA256 hash as hexadecimal string (lowercase)
     */
    static std::string sha256(const std::string& input);

    /**
     * Compute password hash: SHA256(password)
     * 
     * @param password Plain text password
     * @return SHA256 hash as hexadecimal string
     */
    static std::string hashPassword(const std::string& password);

    /**
     * Compute appkey hash: SHA256(uid + "|" + apiKey)
     * 
     * @param uid User ID
     * @param apiKey API key
     * @return SHA256 hash as hexadecimal string
     */
    static std::string hashAppKey(const std::string& uid, const std::string& apiKey);

private:
    std::string uid_;
    std::string pwd_;
    std::string factor2_;
    std::string vc_;
    std::string appkey_;
    std::string imei_;
    std::string cookie_;
    std::string authToken_;  // Stores authentication token from successful login
    bool authenticated_;     // Tracks authentication state
    static constexpr const char* apkversion_ = "1.0.0";
    static constexpr const char* source_ = "API";
};

/**
 * Legacy free function for backward compatibility.
 * Creates an AuthShoonya instance and calls authenticate().
 * 
 * @param uid User ID
 * @param pwd Password (SHA256 hash)
 * @param factor2 Second factor authentication (e.g., TOTP)
 * @param vc Vendor code (typically uid + "_U")
 * @param appkey Application key (SHA256 hash of uid + "|" + apiKey)
 * @param imei IMEI/Device identifier
 * @param cookie Optional cookie value (NWC_ID)
 * @return JSON response from the authentication API (empty JSON on failure)
 */
nlohmann::json authenticateShoonya(const std::string& uid,
                                   const std::string& pwd,
                                   const std::string& factor2,
                                   const std::string& vc,
                                   const std::string& appkey,
                                   const std::string& imei = "DESKTOP123",
                                   const std::string& cookie = "");

} // namespace orchestrator::oms::shoonya::auth

