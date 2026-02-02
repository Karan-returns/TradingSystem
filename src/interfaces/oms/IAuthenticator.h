#pragma once

#include <nlohmann/json.hpp>

namespace interfaces::oms {

/**
 * Interface for OMS (Order Management System) authentication implementations.
 * Provides a common contract for all OMS authenticator classes.
 * 
 * This is separate from ingestor authentication as OMS handles order placement,
 * account management, and trading operations.
 */
class IAuthenticator {
public:
    virtual ~IAuthenticator() = default;
    
    /**
     * Perform authentication with the configured OMS service.
     * 
     * @return JSON response from the authentication API (empty JSON on failure)
     *         Typically contains session tokens, user info, and other auth credentials
     */
    virtual nlohmann::json authenticate() = 0;
};

} // namespace interfaces::oms

