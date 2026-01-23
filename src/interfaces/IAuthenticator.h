#pragma once

#include <nlohmann/json.hpp>

namespace orchestrator::interfaces {

/**
 * Generic interface for HTTP / API based authenticators.
 *
 * Implementations encapsulate provider-specific details (URLs, headers,
 * credentials) and expose a simple authenticate() method returning the
 * raw JSON response from the upstream service.
 */
class IAuthenticator {
public:
  virtual ~IAuthenticator() = default;

  /**
   * Perform authentication with the configured upstream service.
   *
   * @return JSON response from the authentication API
   *         (empty JSON object on failure).
   */
  virtual nlohmann::json authenticate() = 0;
};

} // namespace orchestrator::interfaces


