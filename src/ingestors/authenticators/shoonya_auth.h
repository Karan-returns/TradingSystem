#pragma once

#include <string>
#include <nlohmann/json.hpp>
#include "../../interfaces/oms/IAuthenticator.h"

namespace orchestrator::oms::auth {

/**
 * Authenticator implementation for Shoonya OMS authentication service.
 * Implements IAuthenticator interface for HTTP-based OMS authentication.
 */
class AuthShoonya : public ::interfaces::oms::IAuthenticator {
public:
    /**
     * Constructor
     * 
     * @param uid User ID
     * @param pwd Password (SHA hash)
     * @param factor2 Second factor (e.g., TOTP)
     * @param vc Vendor code
     * @param appkey Application key (SHA hash)
     * @param imei IMEI/Device identifier
     * @param apkversion APK version (default: "1.0.0")
     * @param source Source identifier (default: "API")
     */
    AuthShoonya(const std::string& uid,
                const std::string& pwd,
                const std::string& factor2,
                const std::string& vc,
                const std::string& appkey,
                const std::string& imei,
                const std::string& apkversion = "1.0.0",
                const std::string& source = "API");

    /**
     * Perform authentication with the configured upstream service.
     * 
     * @return JSON response from the authentication API (empty JSON on failure)
     */
    nlohmann::json authenticate() override;

private:
    std::string uid_;
    std::string pwd_;
    std::string factor2_;
    std::string vc_;
    std::string appkey_;
    std::string imei_;
    std::string apkversion_;
    std::string source_;
};

/**
 * Legacy free function for backward compatibility.
 * Creates an AuthShoonya instance and calls authenticate().
 * 
 * @param uid User ID
 * @param pwd Password (SHA hash)
 * @param factor2 Second factor (e.g., TOTP)
 * @param vc Vendor code
 * @param appkey Application key (SHA hash)
 * @param imei IMEI/Device identifier
 * @param apkversion APK version (default: "1.0.0")
 * @param source Source identifier (default: "API")
 * @return JSON response from the authentication API (empty JSON on failure)
 */
nlohmann::json authenticateShoonyaUser(const std::string& uid,
                                       const std::string& pwd,
                                       const std::string& factor2,
                                       const std::string& vc,
                                       const std::string& appkey,
                                       const std::string& imei,
                                       const std::string& apkversion = "1.0.0",
                                       const std::string& source = "API");

} // namespace orchestrator::oms::auth

