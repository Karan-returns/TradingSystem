// src/interfaces/ingestors/ILiveIngestor.h
#pragma once

#include <string>
#include <nlohmann/json.hpp>
#include <functional>

namespace orchestrator::interfaces::ingestor {

/**
 * Callback type for live market data updates.
 */
using LiveMarketDataCallback = std::function<void(const nlohmann::json&)>;

/**
 * Interface for live market data ingestor implementations.
 * Provides a common contract for all live data streamer classes.
 */
class ILiveIngestor {
public:
    virtual ~ILiveIngestor() = default;
    
    /**
     * Connect to the data stream with authentication credentials.
     * @param authToken Authentication token
     * @param userId User ID
     * @return true if connection was initiated successfully
     */
    virtual bool connect(const std::string& authToken, const std::string& userId) = 0;
    
    /**
     * Start data ingestion (begins receiving messages).
     * Must be called after connect().
     */
    virtual void start() = 0;
    
    /**
     * Stop data ingestion and disconnect.
     */
    virtual void stop() = 0;
    
    /**
     * Check if the ingestor is healthy and connected.
     * @return true if connected and healthy
     */
    virtual bool isHealthy() = 0;
    
    /**
     * Set callback for live market data updates.
     * @param callback Function to call when market data is received
     */
    virtual void setLiveMarketDataCallback(LiveMarketDataCallback callback) = 0;
    
    /**
     * Subscribe to market data for specific instruments.
     * @param subscribeJson JSON object containing subscription parameters
     * @return true if subscription message was sent successfully
     */
    virtual bool subscribe(const nlohmann::json& subscribeJson) = 0;
    
    /**
     * Unsubscribe from market data.
     * @param unsubscribeJson JSON object containing unsubscription parameters
     * @return true if unsubscription message was sent successfully
     */
    virtual bool unsubscribe(const nlohmann::json& unsubscribeJson) = 0;
    
    /**
     * Send authentication message over the connection.
     * @param authJson JSON object containing authentication data
     * @return true if message was sent successfully
     */
    virtual bool authenticate(const nlohmann::json& authJson) = 0;
};

} // namespace orchestrator::interfaces::ingestor
