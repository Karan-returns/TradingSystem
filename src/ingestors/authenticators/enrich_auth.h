#pragma once

#include <string>
#include <nlohmann/json.hpp>
#include "../../interfaces/ingestors/IAuthenticator.h"

namespace orchestrator::ingestor::auth {

/**
 * Authenticator implementation for EnrichMoney authentication service.
 * Implements IAuthenticator interface for HTTP-based authentication.
 */
class AuthEnrichMoney : public ::interfaces::ingestor::IAuthenticator {
public:
    /**
     * Constructor
     * 
     * @param mobile Mobile number
     * @param partnerCode Partner code
     * @param partnerChannel Partner channel
     * @param apiKey API key for authentication
     */
    AuthEnrichMoney(const std::string& mobile,
                    const std::string& partnerCode,
                    const std::string& partnerChannel,
                    const std::string& apiKey);

    /**
     * Perform authentication with the configured upstream service.
     * 
     * @return JSON response from the authentication API (empty JSON on failure)
     */
    nlohmann::json authenticate() override;

private:
    std::string mobile_;
    std::string partnerCode_;
    std::string partnerChannel_;
    std::string apiKey_;
};

/**
 * Legacy free function for backward compatibility.
 * Creates an AuthEnrichMoney instance and calls authenticate().
 * 
 * @param mobile Mobile number
 * @param partnerCode Partner code
 * @param partnerChannel Partner channel
 * @param apiKey API key for authentication
 * @return JSON response from the authentication API (empty JSON on failure)
 */
nlohmann::json authenticateUser(const std::string& mobile,
                                const std::string& partnerCode,
                                const std::string& partnerChannel,
                                const std::string& apiKey);

} // namespace orchestrator::ingestor::auth

