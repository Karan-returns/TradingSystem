#pragma once

#include <nlohmann/json.hpp>

namespace interfaces::ingestor {

/**
 * Interface for authentication implementations.
 * Provides a common contract for all authenticator classes.
 */
class IAuthenticator {
public:
    virtual ~IAuthenticator() = default;
    
    /**
     * Perform authentication with the configured upstream service.
     * 
     * @return JSON response from the authentication API (empty JSON on failure)
     */
    virtual nlohmann::json authenticate() = 0;
};

} // namespace interfaces::ingestor

