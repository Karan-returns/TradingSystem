#pragma once

#include <string>
#include <functional>
#include <nlohmann/json.hpp>

namespace orchestrator::interfaces {

// Callback type for Live Market Data
// Receives parsed JSON from socket with live market data information
// Typical structure: {"symbol": "...", "ltp": 123.45, "timestamp": 1234567890, ...}
using LiveMarketDataCallback = std::function<void(const nlohmann::json& liveMarketData)>;

class ILiveData {
public:
  virtual ~ILiveData() = default;

  /**
   * Connect to the socket server for live market data
   * @param authToken Optional authentication token (x_authorization)
   * @param userId Optional user ID
   * @return true if connection is successful, false otherwise
   */
  virtual bool connect(const std::string& authToken = "", const std::string& userId = "") = 0;

  /**
   * Start the data ingestion (begin reading data from socket)
   */
  virtual void start() = 0;

  /**
   * Stop the data ingestion and disconnect from socket
   */
  virtual void stop() = 0;

  /**
   * Check if the ingestor is healthy (connected and functioning properly)
   * @return true if healthy, false otherwise
   */
  virtual bool isHealthy() = 0;

  /**
   * Register callback for incoming live market data updates
   * @param callback Function to be called when live market data is received
   */
  virtual void setLiveMarketDataCallback(LiveMarketDataCallback callback) = 0;

  /**
   * Send authentication JSON to the socket server
   * @param authJson JSON object containing authentication data
   * @return true if message was queued/sent successfully, false otherwise
   */
  virtual bool authenticate(const nlohmann::json& authJson) = 0;

  /**
   * Send subscription JSON to subscribe to stocks/symbols
   * @param subscribeJson JSON object containing subscription data (symbols, instruments, etc.)
   * @return true if message was queued/sent successfully, false otherwise
   */
  virtual bool subscribe(const nlohmann::json& subscribeJson) = 0;

  /**
   * Send unsubscription JSON to unsubscribe from stocks/symbols
   * @param unsubscribeJson JSON object containing unsubscription data (symbols, instruments, etc.)
   * @return true if message was queued/sent successfully, false otherwise
   */
  virtual bool unsubscribe(const nlohmann::json& unsubscribeJson) = 0;

};

} // namespace orchestrator::interfaces

