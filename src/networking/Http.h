#pragma once

#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/io_context.hpp>
#include <memory>
#include <chrono>
#include <string>
#include <functional>
#include <map>
#include <optional>

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = boost::asio::ip::tcp;

namespace networking {

/**
 * HTTP response result
 */
struct HttpResponse {
    http::response<http::string_body> response;
    beast::error_code error;
    
    bool success() const { return !error; }
    int status_code() const { return response.result_int(); }
    const std::string& body() const { return response.body(); }
    const http::response<http::string_body>& raw() const { return response; }
};

/**
 * HTTP request configuration
 */
struct HttpRequestConfig {
    http::verb method = http::verb::get;
    std::string target;
    std::string body;
    std::map<std::string, std::string> headers;
    std::chrono::seconds timeout{30};
    bool follow_redirects = false;
};

/**
 * Async HTTP client with SSL/TLS support
 * 
 * Thread-safe, production-ready HTTP client that:
 * - Supports GET, POST, PUT, DELETE, etc.
 * - Handles SSL/TLS with certificate verification
 * - Supports custom headers
 * - Has configurable timeouts
 * - Uses async operations for non-blocking I/O
 */
class HttpClient {
public:
    /**
     * Constructor
     * @param ioc IO context for async operations
     * @param ctx SSL context (will be configured automatically)
     */
    explicit HttpClient(net::io_context& ioc, ssl::context& ctx);

    /**
     * Destructor
     */
    ~HttpClient();

    // Delete copy and move
    HttpClient(const HttpClient&) = delete;
    HttpClient& operator=(const HttpClient&) = delete;
    HttpClient(HttpClient&&) = delete;
    HttpClient& operator=(HttpClient&&) = delete;

    /**
     * Perform an HTTP request
     * @param host Hostname
     * @param port Port (as string, e.g., "443" or "80")
     * @param config Request configuration
     * @param callback Callback function called with response or error
     */
    void request(
        const std::string& host,
        const std::string& port,
        const HttpRequestConfig& config,
        std::function<void(const HttpResponse&)> callback);

    /**
     * Convenience method for GET request
     */
    void get(
        const std::string& host,
        const std::string& port,
        const std::string& target,
        const std::map<std::string, std::string>& headers = {},
        std::function<void(const HttpResponse&)> callback = {});

    /**
     * Convenience method for POST request
     */
    void post(
        const std::string& host,
        const std::string& port,
        const std::string& target,
        const std::string& body,
        const std::map<std::string, std::string>& headers = {},
        std::function<void(const HttpResponse&)> callback = {});

private:
    class HttpSession : public std::enable_shared_from_this<HttpSession> {
    public:
        HttpSession(
            net::io_context& ioc,
            ssl::context& ctx,
            const std::string& host,
            const std::string& port,
            const HttpRequestConfig& config,
            std::function<void(const HttpResponse&)> callback);

        void start();

    private:
        void on_resolve(beast::error_code ec, tcp::resolver::results_type results);
        void on_connect(beast::error_code ec, tcp::resolver::results_type::endpoint_type);
        void on_ssl_handshake(beast::error_code ec);
        void on_write(beast::error_code ec, std::size_t bytes_transferred);
        void on_read(beast::error_code ec, std::size_t bytes_transferred);
        void on_shutdown(beast::error_code ec);
        void complete(const HttpResponse& result);

        tcp::resolver resolver_;
        beast::ssl_stream<beast::tcp_stream> stream_;
        beast::flat_buffer buffer_;
        http::request<http::string_body> req_;
        http::response<http::string_body> res_;
        
        std::string host_;
        std::string port_;
        HttpRequestConfig config_;
        std::function<void(const HttpResponse&)> callback_;
        net::steady_timer timeout_;
        bool completed_{false};
    };

    net::io_context& ioc_;
    ssl::context& ctx_;
};

} // namespace networking

