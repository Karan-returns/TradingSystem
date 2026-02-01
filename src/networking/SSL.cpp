#include "SSL.h"
#include <filesystem>
#include <spdlog/spdlog.h>

namespace networking {

bool configure_ssl_context(ssl::context& ctx) {
  ctx.set_verify_mode(ssl::verify_peer);

  // Track if we successfully loaded certificates
  bool cert_loaded = false;

  // Load default system certificate paths
  try {
    ctx.set_default_verify_paths();
    cert_loaded = true;
    spdlog::debug("Loaded default system certificate paths");
  } catch (const std::exception& e) {
    spdlog::warn("Failed to load default certificate paths: {}", e.what());
  }

  // Platform-specific certificate bundle paths
#ifdef __APPLE__
  const char* cert_paths[] = {
      "/etc/ssl/cert.pem",
      "/usr/local/etc/openssl/cert.pem",
      nullptr
  };
#else
  const char* cert_paths[] = {
      "/etc/ssl/certs/ca-certificates.crt",  // Debian/Ubuntu
      "/etc/pki/tls/certs/ca-bundle.crt",    // RHEL/CentOS
      "/etc/ssl/ca-bundle.pem",              // Alpine
      nullptr
  };
#endif

  // Try loading from platform-specific paths (even if default paths worked)
  // This provides additional certificate sources
  for (int i = 0; cert_paths[i] != nullptr; ++i) {
    try {
      if (std::filesystem::exists(cert_paths[i])) {
        ctx.load_verify_file(cert_paths[i]);
        spdlog::debug("Loaded CA certificates from: {}", cert_paths[i]);
        cert_loaded = true;
        break;
      }
    } catch (const std::exception& e) {
      spdlog::debug("Failed to load certificates from {}: {}", cert_paths[i], e.what());
    }
  }

  if (!cert_loaded) {
    spdlog::error(
        "CRITICAL: No CA certificates could be loaded! "
        "SSL connections will fail with certificate verification errors. "
        "Please ensure system CA certificates are installed or provide a certificate bundle path.");
    return false;
  }

  return true;
}

} // namespace orchestrator::security

