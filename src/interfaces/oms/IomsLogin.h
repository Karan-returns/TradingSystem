#pragma once

#include <nlohmann/json.hpp>
#include <string>

namespace orchestrator::interfaces::oms {

/**
 * Interface for OMS (Order Management System) login functionality.
 * 
 * This interface provides a standardized way to authenticate with OMS providers.
 * Implementations should handle provider-specific authentication details including
 * credentials, tokens, cookies, and session management.
 */
class IomsLogin {
public:
    virtual ~IomsLogin() = default;

    /**
     * Perform login authentication with the OMS provider.
     * 
     * @return JSON response from the login API containing authentication tokens,
     *         session information, and other provider-specific data.
     *         Returns empty JSON object on failure.
     */
    virtual nlohmann::json login() = 0;

    /**
     * Get the authentication token/session ID from the last successful login.
     * 
     * @return Authentication token or session ID as string.
     *         Returns empty string if not logged in or login failed.
     */
    virtual std::string getAuthToken() const = 0;

    /**
     * Check if currently authenticated/logged in.
     * 
     * @return true if authenticated, false otherwise
     */
    virtual bool isAuthenticated() const = 0;
};

} // namespace orchestrator::interfaces::oms

