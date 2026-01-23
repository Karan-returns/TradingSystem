#pragma once

#include <boost/asio/ssl.hpp>
#include <string>

namespace networking {

namespace ssl = boost::asio::ssl;

/**
 * Configures SSL context with proper certificate verification.
 * 
 * This function:
 * - Sets verify mode to verify_peer (enables certificate validation)
 * - Loads default system certificate paths
 * - Attempts to load platform-specific certificate bundles
 * 
 * @param ctx The SSL context to configure
 * @return true if certificates were successfully loaded, false otherwise
 * 
 * @note If false is returned, SSL connections will fail with certificate
 *       verification errors. The function logs an error in this case.
 */
bool configure_ssl_context(ssl::context& ctx);

} // namespace orchestrator::security

