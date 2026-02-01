#include "EnrichMoney_live.h"
#include <spdlog/spdlog.h>
#include <boost/beast/http.hpp>

namespace orchestrator::ingestor {

//=============================================================================
// EnrichMoneyWebsocketClient implementation
//=============================================================================

EnrichMoneyIngestor::EnrichMoneyWebsocketClient::EnrichMoneyWebsocketClient(
    EnrichMoneyIngestor* parent,
    const std::string& host, const std::string& port,
    const std::string& path,
    const nlohmann::json& authHeaders,
    const networking::ReconnectConfig& reconnectConfig)
    : networking::WebsocketClientBase(host, port, path, reconnectConfig),
      parent_(parent), authHeaders_(authHeaders) {
}

std::string EnrichMoneyIngestor::EnrichMoneyWebsocketClient::getLogPrefix() const {
    return "[EnrichMoneyIngestor]";
}

void EnrichMoneyIngestor::EnrichMoneyWebsocketClient::configureWebSocket() {
    // Call base implementation first
    networking::WebsocketClientBase::configureWebSocket();

    // Set a decorator to add custom headers (including authorization)
    using namespace boost::beast;
    ws_->set_option(websocket::stream_base::decorator(
        [this](websocket::request_type& req) {
            // Add User-Agent
            req.set(http::field::user_agent,
                    std::string(BOOST_BEAST_VERSION_STRING) + " websocket-client-ssl");

            // Add authorization headers from JSON
            if (authHeaders_.is_object()) {
                for (auto it = authHeaders_.begin(); it != authHeaders_.end(); ++it) {
                    std::string key = it.key();
                    std::string value = it.value().is_string() ? it.value().get<std::string>() : it.value().dump();
                    
                    // Convert string to http::field if it's a standard field
                    http::field field = http::string_to_field(key);
                    if (field != http::field::unknown) {
                        req.set(field, value);
                    } else {
                        // Custom header - use set method with string key
                        req.set(key, value);
                    }
                }
            }

            spdlog::debug("{} WebSocket handshake headers configured", getLogPrefix());
        }));
}

void EnrichMoneyIngestor::EnrichMoneyWebsocketClient::onConnected() {
    spdlog::info("{} Successfully connected and authenticated", getLogPrefix());
    
    // Send authentication message over WebSocket after connection is established
    if (parent_) {
        const std::string& authToken = parent_->getAuthToken();
        const std::string& userId = parent_->getUserId();
        
        if (!authToken.empty() && !userId.empty()) {
            nlohmann::json authMessage = {
                {"t", "c"},
                {"uid", userId},  // Using user_id as uid
                {"actid", userId},
                {"susertoken", authToken},
                {"source", "API"}
            };
            
            parent_->authenticate(authMessage);
            spdlog::info("{} Authentication message sent over WebSocket: {}", getLogPrefix(), authMessage.dump());
        }
    }
}

void EnrichMoneyIngestor::EnrichMoneyWebsocketClient::onDisconnected() {
    spdlog::info("{} Disconnected from server", getLogPrefix());
}

void EnrichMoneyIngestor::EnrichMoneyWebsocketClient::onError(const std::string& context, 
                                                               beast::error_code ec) {
    spdlog::error("{} {} failed: {} ({})", getLogPrefix(), context, ec.message(), ec.value());
}

void EnrichMoneyIngestor::EnrichMoneyWebsocketClient::onMessage(const std::string& payload, 
                                                                 bool isBinary) {
    if (isBinary) {
        spdlog::debug("{} Received binary message ({} bytes)", getLogPrefix(), payload.size());
        // Handle binary message if needed
        return;
    }

    spdlog::debug("{} Received message: {}", getLogPrefix(), payload);

    // Parse JSON and call parent's callback
    if (parent_) {
        try {
            nlohmann::json jsonData = nlohmann::json::parse(payload);
            
            // Lock the callback mutex and call it
            std::lock_guard<std::mutex> lock(parent_->callbackMutex_);
            if (parent_->callback_) {
                parent_->callback_(jsonData);
            }
        } catch (const nlohmann::json::parse_error& e) {
            spdlog::warn("{} Failed to parse JSON message: {}", getLogPrefix(), e.what());
        } catch (const std::exception& e) {
            spdlog::error("{} Error processing message: {}", getLogPrefix(), e.what());
        }
    }
}

//=============================================================================
// EnrichMoneyIngestor implementation
//=============================================================================

EnrichMoneyIngestor::EnrichMoneyIngestor(const std::string& host, const std::string& port,
                                         const std::string& path,
                                         const nlohmann::json& authHeaders,
                                         const networking::ReconnectConfig& reconnectConfig)
    : host_(host), port_(port), path_(path), 
      authToken_(""), userId_(""),
      authHeaders_(authHeaders), reconnectConfig_(reconnectConfig),
      wsClient_(nullptr) {
}

EnrichMoneyIngestor::~EnrichMoneyIngestor() {
    stop();
}

bool EnrichMoneyIngestor::connect(const std::string& authToken, const std::string& userId) {
    if (wsClient_) {
        spdlog::warn("{} Already connected or client initialized", "[EnrichMoneyIngestor]");
        return isHealthy();
    }

    if (host_.empty() || port_.empty()) {
        spdlog::error("{} Cannot connect: host or port not set", "[EnrichMoneyIngestor]");
        return false;
    }

    // Store authentication credentials provided as parameters
    authToken_ = authToken;
    userId_ = userId;

    if (!authToken_.empty() && !userId_.empty()) {
        spdlog::info("{} Authentication credentials provided: user_id={}", "[EnrichMoneyIngestor]", userId_);
    } else {
        spdlog::warn("{} No authentication credentials provided, connection may fail", "[EnrichMoneyIngestor]");
    }

    // Create WebSocket client
    wsClient_ = std::make_unique<EnrichMoneyWebsocketClient>(
        this, host_, port_, path_, authHeaders_, reconnectConfig_);

    // Initialize connection (starts async connection process)
    wsClient_->initConnection();

    spdlog::info("{} Connection initiated to {}:{}", "[EnrichMoneyIngestor]", host_, port_);
    return true;
}

void EnrichMoneyIngestor::start() {
    if (!wsClient_) {
        spdlog::warn("{} Cannot start: not connected. Call connect() first.", "[EnrichMoneyIngestor]");
        return;
    }

    // The WebSocket client is already reading messages after connection
    // Authentication message is sent automatically in onConnected() callback
    spdlog::info("{} Started data ingestion", "[EnrichMoneyIngestor]");
}

void EnrichMoneyIngestor::stop() {
    if (wsClient_) {
        wsClient_->disconnect();
        wsClient_.reset();
        spdlog::info("{} Stopped and disconnected", "[EnrichMoneyIngestor]");
    }
}

bool EnrichMoneyIngestor::isHealthy() {
    return wsClient_ && wsClient_->isConnected();
}

void EnrichMoneyIngestor::setLiveMarketDataCallback(orchestrator::interfaces::ingestor::LiveMarketDataCallback callback) {
    std::lock_guard<std::mutex> lock(callbackMutex_);
    callback_ = std::move(callback);
    spdlog::debug("{} Live market data callback set", "[EnrichMoneyIngestor]");
}

bool EnrichMoneyIngestor::authenticate(const nlohmann::json& authJson) {
    if (!wsClient_) {
        spdlog::error("{} Cannot authenticate: not connected", "[EnrichMoneyIngestor]");
        return false;
    }

    if (!wsClient_->isConnected()) {
        spdlog::warn("{} Cannot authenticate: WebSocket not connected", "[EnrichMoneyIngestor]");
        return false;
    }

    try {
        std::string authStr = authJson.dump();
        wsClient_->sendText(authStr);
        spdlog::info("{} Authentication message sent", "[EnrichMoneyIngestor]");
        return true;
    } catch (const std::exception& e) {
        spdlog::error("{} Failed to send authentication: {}", "[EnrichMoneyIngestor]", e.what());
        return false;
    }
}

bool EnrichMoneyIngestor::subscribe(const nlohmann::json& subscribeJson) {
    if (!wsClient_) {
        spdlog::error("{} Cannot subscribe: not connected", "[EnrichMoneyIngestor]");
        return false;
    }

    if (!wsClient_->isConnected()) {
        spdlog::warn("{} Cannot subscribe: WebSocket not connected", "[EnrichMoneyIngestor]");
        return false;
    }

    try {
        std::string subscribeStr = subscribeJson.dump();
        wsClient_->sendText(subscribeStr);
        spdlog::info("{} Subscription message sent", "[EnrichMoneyIngestor]");
        return true;
    } catch (const std::exception& e) {
        spdlog::error("{} Failed to send subscription: {}", "[EnrichMoneyIngestor]", e.what());
        return false;
    }
}

bool EnrichMoneyIngestor::unsubscribe(const nlohmann::json& unsubscribeJson) {
    if (!wsClient_) {
        spdlog::error("{} Cannot unsubscribe: not connected", "[EnrichMoneyIngestor]");
        return false;
    }

    if (!wsClient_->isConnected()) {
        spdlog::warn("{} Cannot unsubscribe: WebSocket not connected", "[EnrichMoneyIngestor]");
        return false;
    }

    try {
        std::string unsubscribeStr = unsubscribeJson.dump();
        wsClient_->sendText(unsubscribeStr);
        spdlog::info("{} Unsubscription message sent", "[EnrichMoneyIngestor]");
        return true;
    } catch (const std::exception& e) {
        spdlog::error("{} Failed to send unsubscription: {}", "[EnrichMoneyIngestor]", e.what());
        return false;
    }
}

} // namespace orchestrator::ingestor

