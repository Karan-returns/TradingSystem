#pragma once

#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/asio/steady_timer.hpp>
#include <openssl/ssl.h>
#include <string>
#include <memory>
#include <optional>
#include <atomic>
#include <mutex>
#include <thread>
#include <deque>
#include <chrono>
#include <functional>

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = boost::asio::ip::tcp;

namespace networking {

// Type alias for SSL WebSocket stream
using WsStream = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;

/**
 * Reconnection configuration
 */
struct ReconnectConfig {
  bool enabled = true;
  std::chrono::milliseconds initialDelay{1000};  // 1 second
  double backoffMultiplier = 2.0;
  std::chrono::milliseconds maxDelay{60000};      // 60 seconds
  uint32_t maxAttempts = 0;                      // 0 = unlimited
  
  // Heartbeat/Keepalive configuration
  bool heartbeatEnabled = true;                  // Enable WebSocket ping frames
  std::chrono::milliseconds heartbeatInterval{30000};  // Send ping every 30 seconds
  std::string heartbeatMessage = "";             // Application-level heartbeat message (empty = use WebSocket ping)
};

/**
 * Base class for production-ready SSL WebSocket client
 * 
 * Features:
 * - Asynchronous operations
 * - Automatic reconnection with exponential backoff
 * - Thread-safe message queuing
 * - SSL/TLS with certificate verification
 * - Customizable authorization headers
 * - Automatic heartbeat/keepalive with WebSocket ping frames
 */
class WebsocketClientBase {
public:
  /**
   * Constructor
   * @param host The hostname to connect to
   * @param port The port number (as string, e.g., "443" or "8181")
   * @param path The WebSocket path (default: "/")
   * @param reconnectConfig Reconnection configuration
   */
  WebsocketClientBase(const std::string& host, const std::string& port,
                      const std::string& path = "/",
                      const ReconnectConfig& reconnectConfig = ReconnectConfig{});

  virtual ~WebsocketClientBase();

  // Delete copy and move constructors
  WebsocketClientBase(const WebsocketClientBase&) = delete;
  WebsocketClientBase& operator=(const WebsocketClientBase&) = delete;
  WebsocketClientBase(WebsocketClientBase&&) = delete;
  WebsocketClientBase& operator=(WebsocketClientBase&&) = delete;

  /**
   * Initialize and start the connection
   * This starts the IO context in a separate thread
   */
  void initConnection();

  /**
   * Disconnect from the WebSocket server
   */
  void disconnect();

  /**
   * Send a text message
   * Thread-safe, queues message if not connected
   */
  void sendText(const std::string& text);

  /**
   * Send a binary message
   * Thread-safe, queues message if not connected
   */
  void sendBinary(std::vector<uint8_t> data);

  /**
   * Check if currently connected
   */
  bool isConnected() const;

  /**
   * Get the log prefix for derived classes
   * Must be implemented by derived class
   */
  virtual std::string getLogPrefix() const = 0;

protected:
  // Message queue item
  struct WriteItem {
    std::string textData;
    std::vector<uint8_t> binaryData;
    bool isBinary = false;

    WriteItem(const std::string& text) : textData(text), isBinary(false) {}
    WriteItem(std::vector<uint8_t> data) : binaryData(std::move(data)), isBinary(true) {}
  };

  // Connection state
  std::string host_;
  std::string port_;
  std::string path_;
  ReconnectConfig reconnectConfig_;

  // IO context and thread
  net::io_context ioc_;
  std::thread ioThread_;
  std::atomic<bool> shouldStop_{false};

  // SSL context and WebSocket stream
  ssl::context ctx_;
  std::unique_ptr<WsStream> ws_;
  tcp::resolver resolver_;

  // Connection state
  std::atomic<bool> isConnected_{false};
  std::atomic<bool> isReconnecting_{false};
  std::atomic<uint32_t> reconnectAttempt_{0};

  // Message handling
  beast::flat_buffer buffer_;
  std::deque<WriteItem> writeQueue_;
  std::mutex queueMutex_;

  // Reconnection timer
  std::unique_ptr<net::steady_timer> reconnectTimer_;
  
  // Heartbeat/Keepalive timer
  std::unique_ptr<net::steady_timer> heartbeatTimer_;

  // Virtual methods for derived classes to override
  /**
   * Called when WebSocket connection is established
   */
  virtual void onConnected() {}

  /**
   * Called when WebSocket connection is lost
   */
  virtual void onDisconnected() {}

  /**
   * Called when a message is received
   * @param payload The message payload
   * @param isBinary Whether the message is binary
   */
  virtual void onMessage(const std::string& payload, bool isBinary) = 0;

  /**
   * Called to configure WebSocket options before handshake
   * Override to set custom headers, timeouts, etc.
   */
  virtual void configureWebSocket();

  /**
   * Called when an error occurs
   * @param context Error context description
   * @param ec Error code
   */
  virtual void onError(const std::string& context, beast::error_code ec);

  /**
   * Called before attempting reconnection
   * @param attempt Current attempt number
   * @param delay Delay before reconnection
   * @return true to proceed with reconnection, false to abort
   */
  virtual bool onReconnecting(uint32_t attempt, std::chrono::milliseconds delay);

  /**
   * Called when reconnection permanently fails
   */
  virtual void onReconnectFailed();

private:
  // Connection flow
  void doResolve();
  void onResolve(beast::error_code ec, tcp::resolver::results_type results);
  void onConnect(beast::error_code ec, tcp::resolver::results_type::endpoint_type ep);
  void onSslHandshake(beast::error_code ec);
  void onHandshake(beast::error_code ec);

  // Message operations
  void startReading();
  void onRead(beast::error_code ec, std::size_t bytes_transferred);
  void triggerWrite();
  void onWrite(beast::error_code ec, std::size_t bytes_transferred);

  // Reconnection
  void scheduleReconnect();
  void doReconnect();
  void recreateWebSocket();
  void cancelReconnection();
  std::chrono::milliseconds calculateBackoff() const;

  // Cleanup
  void stopIoContext();
  void doClose();
  void onClose(beast::error_code ec);
  
  // Heartbeat/Keepalive
  void startHeartbeat();
  void stopHeartbeat();
  void sendPing();
  void onPingSent(beast::error_code ec);
  void scheduleNextHeartbeat();
};

} // namespace networking
