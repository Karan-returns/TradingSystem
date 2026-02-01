#include "enrich_auth.h"
#include "../../networking/SSL.h"
#include "../../common/Logger.h"
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/version.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <nlohmann/json.hpp>
#include <string>
#include <chrono>
#include <openssl/ssl.h>

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
namespace ssl = net::ssl;
using tcp = boost::asio::ip::tcp;

namespace orchestrator::ingestor::auth {

// EnrichMoney API endpoint configuration
namespace {
    constexpr const char* ENRICH_API_HOST = "api.enrichmoney.in";
    constexpr const char* ENRICH_API_PORT = "443";
    constexpr const char* ENRICH_AUTH_PATH = "/auth/login";
    constexpr std::chrono::seconds REQUEST_TIMEOUT{30};
}

AuthEnrichMoney::AuthEnrichMoney(const std::string& mobile,
                                 const std::string& partnerCode,
                                 const std::string& partnerChannel,
                                 const std::string& apiKey)
    : mobile_(mobile)
    , partnerCode_(partnerCode)
    , partnerChannel_(partnerChannel)
    , apiKey_(apiKey) {
}

nlohmann::json AuthEnrichMoney::authenticate() {
    auto logger = orchestrator::common::Logger::get("AuthEnrichMoney");
    
    try {
        // Create I/O context
        net::io_context ioc;
        
        // Create SSL context and configure it
        ssl::context ctx{ssl::context::tlsv12_client};
        if (!networking::configure_ssl_context(ctx)) {
            logger->error("Failed to configure SSL context for authentication");
            return nlohmann::json{};
        }
        
        // Create resolver and lookup the domain
        tcp::resolver resolver{ioc};
        auto const results = resolver.resolve(ENRICH_API_HOST, ENRICH_API_PORT);
        
        // Create SSL stream
        beast::ssl_stream<beast::tcp_stream> stream{ioc, ctx};
        
        // Set SNI hostname (important for SSL)
        if (!SSL_set_tlsext_host_name(stream.native_handle(), ENRICH_API_HOST)) {
            beast::error_code ec{static_cast<int>(::ERR_get_error()), net::error::get_ssl_category()};
            logger->error("Failed to set SNI hostname: {}", ec.message());
            return nlohmann::json{};
        }
        
        // Make the connection on the IP address we get from a lookup
        beast::get_lowest_layer(stream).connect(results);
        
        // Perform SSL handshake
        stream.handshake(ssl::stream_base::client);
        
        // Build HTTP request
        http::request<http::string_body> req{http::verb::post, ENRICH_AUTH_PATH, 11};
        req.set(http::field::host, ENRICH_API_HOST);
        req.set(http::field::user_agent, BOOST_BEAST_VERSION_STRING);
        req.set(http::field::content_type, "application/json");
        req.set("X-API-Key", apiKey_);
        
        // Build request body
        nlohmann::json requestBody;
        requestBody["mobile"] = mobile_;
        requestBody["partnerCode"] = partnerCode_;
        requestBody["partnerChannel"] = partnerChannel_;
        
        req.body() = requestBody.dump();
        req.prepare_payload();
        
        // Send HTTP request
        http::write(stream, req);
        
        // Receive HTTP response
        beast::flat_buffer buffer;
        http::response<http::string_body> res;
        http::read(stream, buffer, res);
        
        // Check response status
        if (res.result() != http::status::ok) {
            logger->warn("Authentication failed with status: {} - {}", 
                        res.result_int(), res.body());
            return nlohmann::json{};
        }
        
        // Parse JSON response
        nlohmann::json responseJson;
        try {
            responseJson = nlohmann::json::parse(res.body());
            logger->info("Authentication successful for mobile: {}", mobile_);
            return responseJson;
        } catch (const nlohmann::json::parse_error& e) {
            logger->error("Failed to parse authentication response: {}", e.what());
            return nlohmann::json{};
        }
        
    } catch (const std::exception& e) {
        logger->error("Authentication exception: {}", e.what());
        return nlohmann::json{};
    }
}

nlohmann::json authenticateUser(const std::string& mobile,
                                const std::string& partnerCode,
                                const std::string& partnerChannel,
                                const std::string& apiKey) {
    AuthEnrichMoney authenticator{mobile, partnerCode, partnerChannel, apiKey};
    return authenticator.authenticate();
}

} // namespace orchestrator::ingestor::auth

