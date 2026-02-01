#pragma once

#include <string>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
#include "../../networking/Websocket.h"
#include "../../interfaces/ingestors/ILiveIngestor.h"

namespace orchestrator::ingestor {

/**
 * Live market data ingestor for EnrichMoney API.
 * Connects via WebSocket and streams real-time market data.
 */
class EnrichMoneyIngestor : public orchestrator::interfaces::ingestor::ILiveIngestor {
public:
    /**
     * Constructor
     * 
     * @param host WebSocket hostname
     * @param port WebSocket port (as string, e.g., "443")
     * @param path WebSocket path (default: "/")
     * @param authHeaders JSON object containing HTTP headers for authentication
     * @param reconnectConfig Reconnection configuration
     */
    EnrichMoneyIngestor(const std::string& host, const std::string& port,
                       const std::string& path = "/",
                       const nlohmann::json& authHeaders = nlohmann::json::object(),
                       const networking::ReconnectConfig& reconnectConfig = networking::ReconnectConfig{});

    /**
     * Destructor - automatically stops and disconnects
     */
    ~EnrichMoneyIngestor();

    // Delete copy and move constructors
    EnrichMoneyIngestor(const EnrichMoneyIngestor&) = delete;
    EnrichMoneyIngestor& operator=(const EnrichMoneyIngestor&) = delete;
    EnrichMoneyIngestor(EnrichMoneyIngestor&&) = delete;
    EnrichMoneyIngestor& operator=(EnrichMoneyIngestor&&) = delete;

    /**
     * Connect to the WebSocket server with authentication credentials.
     * 
     * @param authToken Authentication token
     * @param userId User ID
     * @return true if connection was initiated successfully
     */
    bool connect(const std::string& authToken, const std::string& userId) override;

    /**
     * Start data ingestion (begins receiving messages).
     * Must be called after connect().
     */
    void start() override;

    /**
     * Stop data ingestion and disconnect.
     */
    void stop() override;

    /**
     * Check if the ingestor is healthy and connected.
     * 
     * @return true if connected and healthy
     */
    bool isHealthy() override;

    /**
     * Set callback for live market data updates.
     * 
     * @param callback Function to call when market data is received
     */
    void setLiveMarketDataCallback(orchestrator::interfaces::ingestor::LiveMarketDataCallback callback) override;

    /**
     * Send authentication message over WebSocket.
     * 
     * @param authJson JSON object containing authentication data
     * @return true if message was sent successfully
     */
    bool authenticate(const nlohmann::json& authJson) override;

    /**
     * Subscribe to market data for specific instruments.
     * 
     * @param subscribeJson JSON object containing subscription parameters
     * @return true if subscription message was sent successfully
     */
    bool subscribe(const nlohmann::json& subscribeJson) override;

    /**
     * Unsubscribe from market data.
     * 
     * @param unsubscribeJson JSON object containing unsubscription parameters
     * @return true if unsubscription message was sent successfully
     */
    bool unsubscribe(const nlohmann::json& unsubscribeJson) override;

    /**
     * Get the current authentication token.
     * 
     * @return Authentication token string
     */
    const std::string& getAuthToken() const { return authToken_; }

    /**
     * Get the current user ID.
     * 
     * @return User ID string
     */
    const std::string& getUserId() const { return userId_; }

    // Internal WebSocket client wrapper
    class EnrichMoneyWebsocketClient : public networking::WebsocketClientBase {
    public:
        EnrichMoneyWebsocketClient(EnrichMoneyIngestor* parent,
                                   const std::string& host, const std::string& port,
                                   const std::string& path,
                                   const nlohmann::json& authHeaders,
                                   const networking::ReconnectConfig& reconnectConfig);

        // Override virtual methods from WebsocketClientBase
        std::string getLogPrefix() const override;
        void configureWebSocket() override;
        void onConnected() override;
        void onDisconnected() override;
        void onError(const std::string& context, beast::error_code ec) override;
        void onMessage(const std::string& payload, bool isBinary) override;

    private:
        EnrichMoneyIngestor* parent_;
        nlohmann::json authHeaders_;
    };

    // Make callback mutex accessible to WebSocket client
    friend class EnrichMoneyWebsocketClient;
    std::mutex callbackMutex_;

private:
    std::string host_;
    std::string port_;
    std::string path_;
    std::string authToken_;
    std::string userId_;
    nlohmann::json authHeaders_;
    networking::ReconnectConfig reconnectConfig_;
    
    std::unique_ptr<EnrichMoneyWebsocketClient> wsClient_;
    orchestrator::interfaces::ingestor::LiveMarketDataCallback callback_;
};

} // namespace orchestrator::ingestor

