#include "Http.h"
#include "SSL.h"
#include <spdlog/spdlog.h>
#include <openssl/ssl.h>
#include <iostream>

namespace networking {

HttpClient::HttpClient(net::io_context& ioc, ssl::context& ctx)
    : ioc_(ioc), ctx_(ctx) {
    // SSL context should be configured by caller or use configure_ssl_context
}

HttpClient::~HttpClient() = default;

void HttpClient::request(
    const std::string& host,
    const std::string& port,
    const HttpRequestConfig& config,
    std::function<void(const HttpResponse&)> callback) {
    
    auto session = std::make_shared<HttpSession>(
        ioc_, ctx_, host, port, config, std::move(callback));
    session->start();
}

void HttpClient::get(
    const std::string& host,
    const std::string& port,
    const std::string& target,
    const std::map<std::string, std::string>& headers,
    std::function<void(const HttpResponse&)> callback) {
    
    HttpRequestConfig config;
    config.method = http::verb::get;
    config.target = target;
    config.headers = headers;
    
    request(host, port, config, std::move(callback));
}

void HttpClient::post(
    const std::string& host,
    const std::string& port,
    const std::string& target,
    const std::string& body,
    const std::map<std::string, std::string>& headers,
    std::function<void(const HttpResponse&)> callback) {
    
    HttpRequestConfig config;
    config.method = http::verb::post;
    config.target = target;
    config.body = body;
    config.headers = headers;
    
    request(host, port, config, std::move(callback));
}

//=============================================================================
// HttpSession Implementation
//=============================================================================

HttpClient::HttpSession::HttpSession(
    net::io_context& ioc,
    ssl::context& ctx,
    const std::string& host,
    const std::string& port,
    const HttpRequestConfig& config,
    std::function<void(const HttpResponse&)> callback)
    : resolver_(net::make_strand(ioc))
    , stream_(net::make_strand(ioc), ctx)
    , host_(host)
    , port_(port)
    , config_(config)
    , callback_(std::move(callback))
    , timeout_(ioc) {
    
    // Set up request
    req_.version(11);
    req_.method(config_.method);
    req_.target(config_.target);
    req_.set(http::field::host, host_);
    req_.set(http::field::user_agent, "HttpClient/1.0");
    
    // Add custom headers
    for (const auto& [key, value] : config_.headers) {
        http::field field = http::string_to_field(key);
        if (field != http::field::unknown) {
            req_.set(field, value);
        } else {
            req_.set(key, value);
        }
    }
    
    // Set body if provided
    if (!config_.body.empty()) {
        req_.body() = config_.body;
        req_.prepare_payload();
    }
    
    // Set timeout
    beast::get_lowest_layer(stream_).expires_after(config_.timeout);
}

void HttpClient::HttpSession::start() {
    // Set up timeout timer (must be done here after object is owned by shared_ptr)
    timeout_.expires_after(config_.timeout);
    timeout_.async_wait([this, self = shared_from_this()](beast::error_code ec) {
        if (!ec && !completed_) {
            spdlog::warn("HTTP request timeout for {}:{}", host_, port_);
            beast::get_lowest_layer(stream_).cancel();
            HttpResponse result;
            result.error = net::error::timed_out;
            complete(result);
        }
    });
    // Set SNI hostname (important for SSL)
    if (!SSL_set_tlsext_host_name(stream_.native_handle(), host_.c_str())) {
        beast::error_code ssl_ec{static_cast<int>(::ERR_get_error()),
                                 net::error::get_ssl_category()};
        HttpResponse result;
        result.error = ssl_ec;
        complete(result);
        return;
    }
    
    // Start async resolve
    resolver_.async_resolve(
        host_,
        port_,
        beast::bind_front_handler(
            &HttpSession::on_resolve,
            shared_from_this()));
}

void HttpClient::HttpSession::on_resolve(
    beast::error_code ec,
    tcp::resolver::results_type results) {
    
    if (ec) {
        spdlog::error("HTTP resolve error for {}:{} - {}", host_, port_, ec.message());
        HttpResponse result;
        result.error = ec;
        complete(result);
        return;
    }
    
    // Connect to the server
    beast::get_lowest_layer(stream_).async_connect(
        results,
        beast::bind_front_handler(
            &HttpSession::on_connect,
            shared_from_this()));
}

void HttpClient::HttpSession::on_connect(
    beast::error_code ec,
    tcp::resolver::results_type::endpoint_type) {
    
    if (ec) {
        spdlog::error("HTTP connect error for {}:{} - {}", host_, port_, ec.message());
        HttpResponse result;
        result.error = ec;
        complete(result);
        return;
    }
    
    // Perform SSL handshake
    stream_.async_handshake(
        ssl::stream_base::client,
        beast::bind_front_handler(
            &HttpSession::on_ssl_handshake,
            shared_from_this()));
}

void HttpClient::HttpSession::on_ssl_handshake(beast::error_code ec) {
    if (ec) {
        spdlog::error("HTTP SSL handshake error for {}:{} - {}", host_, port_, ec.message());
        HttpResponse result;
        result.error = ec;
        complete(result);
        return;
    }
    
    // Send the HTTP request
    http::async_write(
        stream_,
        req_,
        beast::bind_front_handler(
            &HttpSession::on_write,
            shared_from_this()));
}

void HttpClient::HttpSession::on_write(
    beast::error_code ec,
    std::size_t bytes_transferred) {
    
    if (ec) {
        spdlog::error("HTTP write error for {}:{} - {}", host_, port_, ec.message());
        HttpResponse result;
        result.error = ec;
        complete(result);
        return;
    }
    
    // Read the HTTP response
    http::async_read(
        stream_,
        buffer_,
        res_,
        beast::bind_front_handler(
            &HttpSession::on_read,
            shared_from_this()));
}

void HttpClient::HttpSession::on_read(
    beast::error_code ec,
    std::size_t bytes_transferred) {
    
    if (ec) {
        spdlog::error("HTTP read error for {}:{} - {}", host_, port_, ec.message());
        HttpResponse result;
        result.error = ec;
        complete(result);
        return;
    }
    
    // Success - prepare response
    HttpResponse result;
    result.response = std::move(res_);
    result.error = {};
    
    spdlog::debug("HTTP {} {}:{} - Status: {}", 
                  http::to_string(config_.method),
                  host_, port_,
                  result.response.result_int());
    
    complete(result);
    
    // Graceful shutdown
    beast::get_lowest_layer(stream_).expires_after(std::chrono::seconds(5));
    stream_.async_shutdown(
        beast::bind_front_handler(
            &HttpSession::on_shutdown,
            shared_from_this()));
}

void HttpClient::HttpSession::on_shutdown(beast::error_code ec) {
    // Ignore not_connected and eof errors (they're expected)
    if (ec == net::error::eof || ec == beast::errc::not_connected) {
        ec = {};
    }
    
    if (ec && ec != net::error::operation_aborted) {
        spdlog::debug("HTTP shutdown warning for {}:{} - {}", host_, port_, ec.message());
    }
}

void HttpClient::HttpSession::complete(const HttpResponse& result) {
    if (completed_) {
        return;
    }
    completed_ = true;
    
    // Cancel timeout
    timeout_.cancel();
    
    // Call callback if provided
    if (callback_) {
        callback_(result);
    }
}

} // namespace networking

