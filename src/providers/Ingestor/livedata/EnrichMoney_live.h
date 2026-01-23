#pragma once


#include "../../../interfaces/ILiveData.h"
#include "../../../networking/Websocket.h"
#include <string>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>

namespace orchestrator::ingestor {

class EnrichMoneyIngestor : public orchestrator::interfaces::ILiveData {
public:
    EnrichMoneyIngestor(const std::string& host = "", const std::string& port = "", 
                        const std::string& path = "",
                        const nlohmann::json& authHeaders = nlohmann::json{},
                        const networking::ReconnectConfig& reconnectConfig = networking::ReconnectConfig{});
    ~EnrichMoneyIngestor() override;

    // ILiveData interface
    bool connect(const std::string& authToken = "", const std::string& userId = "") override;
    void start() override;
    void stop() override;
    bool isHealthy() override;
    void setLiveMarketDataCallback(orchestrator::interfaces::LiveMarketDataCallback callback) override;
    bool authenticate(const nlohmann::json& authJson) override;
    bool subscribe(const nlohmann::json& subscribeJson) override;
    bool unsubscribe(const nlohmann::json& unsubscribeJson) override;

    // Getter methods for authentication data (used by internal WebSocket client)
    const std::string& getAuthToken() const { return authToken_; }
    const std::string& getUserId() const { return userId_; }

private:
    // Internal WebSocket client wrapper
    class EnrichMoneyWebsocketClient : public networking::WebsocketClientBase {
    public:
        EnrichMoneyWebsocketClient(EnrichMoneyIngestor* parent,
                                   const std::string& host, const std::string& port,
                                   const std::string& path,
                                   const nlohmann::json& authHeaders,
                                   const networking::ReconnectConfig& reconnectConfig);
        
        std::string getLogPrefix() const override;
        void onMessage(const std::string& payload, bool isBinary) override;

    protected:
        void configureWebSocket() override;
        void onConnected() override;
        void onDisconnected() override;
        void onError(const std::string& context, boost::beast::error_code ec) override;

    private:
        EnrichMoneyIngestor* parent_;
        nlohmann::json authHeaders_;
    };

    std::unique_ptr<EnrichMoneyWebsocketClient> wsClient_;
    orchestrator::interfaces::LiveMarketDataCallback callback_;
    std::mutex callbackMutex_;
    std::string host_;
    std::string port_;
    std::string path_;
    std::string authToken_;  // x_authorization token (provided via connect())
    std::string userId_;     // user_id (provided via connect())
    nlohmann::json authHeaders_;
    networking::ReconnectConfig reconnectConfig_;
};

} // namespace orchestrator::ingestor




// {
//     "t": "tk",
//     "e": "nse",
//     "ft": "1769098427",
//     "tk": "2885",
//     "lp": "1402.50",
//     "h": "1419.50",
//     "l": "1395.00",
//     "o": "1410.10",
//     "c": "1404.60",
//     "pc": "-0.15",
//     "ap": "1403.80",
//     "v": "15721693",
//     "bp1": "1402.50",
//     "bq1": "2165",
//     "sp1": "0.00",
//     "sq1": "0"
// }