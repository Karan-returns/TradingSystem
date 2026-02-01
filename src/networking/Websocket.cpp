#include "Websocket.h"
#include "SSL.h"
#include <spdlog/spdlog.h>
#include <openssl/err.h>

namespace networking {

WebsocketClientBase::WebsocketClientBase(const std::string& host, const std::string& port,
                                         const std::string& path,
                                         const ReconnectConfig& reconnectConfig)
    : host_(host), port_(port), path_(path), reconnectConfig_(reconnectConfig),
      resolver_(ioc_), ctx_(ssl::context::tlsv12_client) {
  // Configure SSL context with proper certificate verification
  // Note: We can't call getLogPrefix() here as it's pure virtual and derived class
  // isn't constructed yet. The derived class should log if SSL config fails.
  if (!configure_ssl_context(ctx_)) {
    spdlog::warn("WebsocketClientBase: SSL certificate configuration failed. SSL connections may fail.");
  }

  // Create WebSocket stream
  ws_ = std::make_unique<WsStream>(ioc_, ctx_);
  
  // Create reconnect timer
  reconnectTimer_ = std::make_unique<net::steady_timer>(ioc_);
  
  // Create heartbeat timer
  heartbeatTimer_ = std::make_unique<net::steady_timer>(ioc_);
}

WebsocketClientBase::~WebsocketClientBase() {
  stopIoContext();
}

void WebsocketClientBase::initConnection() {
  shouldStop_.store(false, std::memory_order_release);
  doResolve();
  ioThread_ = std::thread([this]() {
    try {
      ioc_.run();
    } catch (const std::exception& e) {
      spdlog::error("{} IO Context exception: {}", getLogPrefix(), e.what());
    }
  });
}

void WebsocketClientBase::stopIoContext() {
  shouldStop_.store(true, std::memory_order_release);
  cancelReconnection();
  stopHeartbeat();
  
  ioc_.stop();
  if (ioThread_.joinable()) {
    ioThread_.join();
  }
}

void WebsocketClientBase::cancelReconnection() {
  // Cancel any pending reconnect timer
  if (reconnectTimer_) {
    try {
      reconnectTimer_->cancel();
    } catch (...) {
      // Ignore cancellation errors
    }
  }
  
  // Reset reconnecting flag
  isReconnecting_.store(false, std::memory_order_release);
  
  // If we're still disconnected and reconnection is enabled, automatically schedule a new attempt
  if (!isConnected_.load(std::memory_order_acquire) && 
      !shouldStop_.load(std::memory_order_acquire) &&
      reconnectConfig_.enabled) {
    // Reset attempt counter to allow fresh reconnection attempt
    reconnectAttempt_.store(0, std::memory_order_release);
    // Schedule reconnection automatically
    scheduleReconnect();
  }
}

void WebsocketClientBase::disconnect() {
  // Only disconnect if we're actually connected
  if (!isConnected_.load(std::memory_order_acquire)) {
    spdlog::debug("{} Already disconnected, nothing to do", getLogPrefix());
    return;
  }
  
  spdlog::info("{} Disconnecting WebSocket...", getLogPrefix());
  
  // Stop heartbeat
  stopHeartbeat();
  
  // Mark as disconnected immediately to prevent new operations
  isConnected_.store(false, std::memory_order_release);
  
  // Close the WebSocket gracefully
  doClose();
}

//=============================================================================
// DNS Resolution
//=============================================================================
void WebsocketClientBase::doResolve() {
  if (shouldStop_.load(std::memory_order_acquire)) {
    return;
  }
  
  resolver_.async_resolve(
      host_, port_,
      [this](beast::error_code ec, tcp::resolver::results_type results) {
        onResolve(ec, results);
      });
}

void WebsocketClientBase::onResolve(beast::error_code ec,
                                     tcp::resolver::results_type results) {
  if (ec) {
    onError("Resolve", ec);
    // Reset reconnecting flag if this was a reconnection attempt
    if (isReconnecting_.load(std::memory_order_acquire)) {
      isReconnecting_.store(false, std::memory_order_release);
    }
    scheduleReconnect();
    return;
  }

  beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));
  beast::get_lowest_layer(*ws_).async_connect(
      results,
      [this](beast::error_code ec,
             tcp::resolver::results_type::endpoint_type ep) {
        onConnect(ec, ep);
      });
}

//=============================================================================
// TCP Connection
//=============================================================================
void WebsocketClientBase::onConnect(beast::error_code ec,
                                     tcp::resolver::results_type::endpoint_type ep) {
  if (ec) {
    onError("Connect", ec);
    // Reset reconnecting flag if this was a reconnection attempt
    if (isReconnecting_.load(std::memory_order_acquire)) {
      isReconnecting_.store(false, std::memory_order_release);
    }
    scheduleReconnect();
    return;
  }

  beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));

  // Set SNI Hostname (required for most TLS servers)
  if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(),
                                host_.c_str())) {
    beast::error_code ssl_ec{static_cast<int>(::ERR_get_error()),
                             net::error::get_ssl_category()};
    onError("SSL SNI", ssl_ec);
    // Reset reconnecting flag if this was a reconnection attempt
    if (isReconnecting_.load(std::memory_order_acquire)) {
      isReconnecting_.store(false, std::memory_order_release);
    }
    scheduleReconnect();
    return;
  }

  ws_->next_layer().async_handshake(
      ssl::stream_base::client,
      [this](beast::error_code ec) { onSslHandshake(ec); });
}

//=============================================================================
// SSL Handshake
//=============================================================================
void WebsocketClientBase::onSslHandshake(beast::error_code ec) {
  if (ec) {
    onError("SSL Handshake", ec);
    // Reset reconnecting flag if this was a reconnection attempt
    if (isReconnecting_.load(std::memory_order_acquire)) {
      isReconnecting_.store(false, std::memory_order_release);
    }
    scheduleReconnect();
    return;
  }

  beast::get_lowest_layer(*ws_).expires_never();

  // Allow derived classes to configure WebSocket options
  configureWebSocket();

  // Perform WebSocket handshake
  ws_->async_handshake(host_, path_,
                       [this](beast::error_code ec) { onHandshake(ec); });
}

//=============================================================================
// WebSocket Handshake
//=============================================================================
void WebsocketClientBase::onHandshake(beast::error_code ec) {
  if (ec) {
    onError("WebSocket Handshake", ec);
    // Reset reconnecting flag so we can try again
    isReconnecting_.store(false, std::memory_order_release);
    scheduleReconnect();
    return;
  }

  // Connection successful - reset reconnect counter and reconnecting flag
  reconnectAttempt_.store(0, std::memory_order_release);
  isReconnecting_.store(false, std::memory_order_release);
  isConnected_.store(true, std::memory_order_release);
  spdlog::info("{} Connected to {}:{}", getLogPrefix(), host_, port_);

  // Notify derived class
  onConnected();

  // Start reading messages
  startReading();
  
  // Start heartbeat/keepalive if enabled
  if (reconnectConfig_.heartbeatEnabled) {
    startHeartbeat();
  }
}

//=============================================================================
// Message Sending
//=============================================================================
void WebsocketClientBase::sendBinary(std::vector<uint8_t> data) {
  bool should_trigger = false;

  {
    std::lock_guard<std::mutex> lock(queueMutex_);
    writeQueue_.emplace_back(std::move(data));
    should_trigger = (writeQueue_.size() == 1) && isConnected_.load(std::memory_order_acquire);
  }

  if (should_trigger) {
    triggerWrite();
  }
}

void WebsocketClientBase::sendText(const std::string& text) {
  bool should_trigger = false;

  {
    std::lock_guard<std::mutex> lock(queueMutex_);
    writeQueue_.emplace_back(text);
    should_trigger = (writeQueue_.size() == 1) && isConnected_.load(std::memory_order_acquire);
  }

  if (should_trigger) {
    triggerWrite();
  }
}

void WebsocketClientBase::triggerWrite() {
  std::lock_guard<std::mutex> lock(queueMutex_);
  if (writeQueue_.empty()) {
    return;
  }

  auto& item = writeQueue_.front();
  if (item.isBinary) {
    ws_->binary(true);
    ws_->async_write(
        net::buffer(item.binaryData),
        [this](beast::error_code ec, std::size_t bytes) { onWrite(ec, bytes); });
  } else {
    ws_->text(true);
    ws_->async_write(
        net::buffer(item.textData),
        [this](beast::error_code ec, std::size_t bytes) { onWrite(ec, bytes); });
  }
}

void WebsocketClientBase::onWrite(beast::error_code ec, std::size_t bytes_transferred) {
  if (ec) {
    // Ignore if we're intentionally stopping
    if (ec == net::error::operation_aborted) {
      return;
    }
    
    onError("Write", ec);
    
    // Mark as disconnected and trigger reconnection
    bool wasConnected = isConnected_.exchange(false, std::memory_order_acq_rel);
    if (wasConnected) {
      onDisconnected();
      scheduleReconnect();
    }
    return;
  }

  bool has_more = false;

  {
    std::lock_guard<std::mutex> lock(queueMutex_);
    if (!writeQueue_.empty()) {
      writeQueue_.pop_front();
    }
    has_more = !writeQueue_.empty();
  }

  if (has_more) {
    triggerWrite();
  }
}

//=============================================================================
// Message Reading
//=============================================================================
void WebsocketClientBase::startReading() {
  ws_->async_read(buffer_, [this](beast::error_code ec, std::size_t bytes) {
    onRead(ec, bytes);
  });
}

void WebsocketClientBase::onRead(beast::error_code ec, std::size_t bytes_transferred) {
  if (ec) {
    if (ec == websocket::error::closed) {
      // Safe access to ws_->reason() - ws_ is still valid here
      if (ws_) {
        spdlog::info("{} Connection closed. Reason: {} Code: {}",
                     getLogPrefix(),
                     ws_->reason().reason.c_str(),
                     ws_->reason().code);
      } else {
        spdlog::info("{} Connection closed (stream already destroyed)", getLogPrefix());
      }
    } else if (ec != net::error::operation_aborted) {
      onError("Read", ec);
    }
    
    bool wasConnected = isConnected_.exchange(false, std::memory_order_acq_rel);
    if (wasConnected) {
      onDisconnected();
      // Attempt reconnection only if we were actually connected
      scheduleReconnect();
    }
    return;
  }

  std::string payload = beast::buffers_to_string(buffer_.data());
  bool isBinary = ws_->got_binary();
  buffer_.consume(buffer_.size());

  // Notify derived class
  onMessage(payload, isBinary);

  // Continue reading
  startReading();
}

//=============================================================================
// Reconnection Logic
//=============================================================================
std::chrono::milliseconds WebsocketClientBase::calculateBackoff() const {
  uint32_t attempt = reconnectAttempt_.load(std::memory_order_acquire);
  if (attempt == 0) {
    return reconnectConfig_.initialDelay;
  }
  
  // Calculate exponential backoff: initialDelay * (multiplier ^ attempt)
  double delayMs = static_cast<double>(reconnectConfig_.initialDelay.count());
  for (uint32_t i = 0; i < attempt; ++i) {
    delayMs *= reconnectConfig_.backoffMultiplier;
    if (delayMs >= static_cast<double>(reconnectConfig_.maxDelay.count())) {
      return reconnectConfig_.maxDelay;
    }
  }
  
  return std::chrono::milliseconds(static_cast<int64_t>(delayMs));
}

void WebsocketClientBase::scheduleReconnect() {
  // Check if reconnection is enabled and we haven't been stopped
  if (!reconnectConfig_.enabled) {
    spdlog::debug("{} Reconnection disabled, not scheduling reconnect", getLogPrefix());
    return;
  }
  
  if (shouldStop_.load(std::memory_order_acquire)) {
    spdlog::debug("{} Shutdown in progress, not scheduling reconnect", getLogPrefix());
    return;
  }
  
  // Guard against concurrent reconnection attempts
  bool expected = false;
  if (!isReconnecting_.compare_exchange_strong(expected, true, 
                                                std::memory_order_acq_rel)) {
    spdlog::debug("{} Reconnection already in progress, skipping", getLogPrefix());
    return;
  }
  
  uint32_t attempt = reconnectAttempt_.fetch_add(1, std::memory_order_acq_rel) + 1;
  
  // Check if we've exceeded max attempts (0 = unlimited)
  if (reconnectConfig_.maxAttempts > 0 && attempt > reconnectConfig_.maxAttempts) {
    isReconnecting_.store(false, std::memory_order_release);
    spdlog::error("{} Max reconnection attempts ({}) exceeded. Giving up.",
                  getLogPrefix(), reconnectConfig_.maxAttempts);
    onReconnectFailed();
    return;
  }
  
  auto delay = calculateBackoff();
  
  // Allow derived class to customize or abort reconnection
  if (!onReconnecting(attempt, delay)) {
    isReconnecting_.store(false, std::memory_order_release);
    spdlog::info("{} Reconnection aborted by onReconnecting()", getLogPrefix());
    return;
  }
  
  spdlog::info("{} Scheduling reconnection in {}ms (attempt {}/{})",
               getLogPrefix(),
               delay.count(),
               attempt,
               reconnectConfig_.maxAttempts == 0 ? "∞" : std::to_string(reconnectConfig_.maxAttempts));
  
  // Schedule reconnection
  reconnectTimer_->expires_after(delay);
  reconnectTimer_->async_wait([this](beast::error_code ec) {
    if (ec == net::error::operation_aborted) {
      isReconnecting_.store(false, std::memory_order_release);
      spdlog::debug("{} Reconnection timer cancelled (interrupted)", getLogPrefix());
      return; // Timer was cancelled/interrupted
    }
    if (ec) {
      isReconnecting_.store(false, std::memory_order_release);
      spdlog::error("{} Reconnection timer error: {}", getLogPrefix(), ec.message());
      return;
    }
    
    // Check again if we should stop (might have been interrupted after timer started)
    if (shouldStop_.load(std::memory_order_acquire)) {
      isReconnecting_.store(false, std::memory_order_release);
      spdlog::debug("{} Reconnection interrupted before execution", getLogPrefix());
      return;
    }
    
    doReconnect();
  });
}

void WebsocketClientBase::recreateWebSocket() {
  // Clear the buffer
  buffer_.consume(buffer_.size());
  
  // Clear write queue
  {
    std::lock_guard<std::mutex> lock(queueMutex_);
    writeQueue_.clear();
  }
  
  // Recreate the WebSocket stream with fresh SSL state
  ws_.reset();
  ws_ = std::make_unique<WsStream>(ioc_, ctx_);
}

void WebsocketClientBase::doReconnect() {
  if (shouldStop_.load(std::memory_order_acquire)) {
    isReconnecting_.store(false, std::memory_order_release);
    spdlog::debug("{} Shutdown in progress, aborting reconnection", getLogPrefix());
    return;
  }
  
  spdlog::info("{} Attempting reconnection...", getLogPrefix());
  
  // Recreate WebSocket with fresh state
  recreateWebSocket();
  
  // Start connection process again
  doResolve();
  
  // Note: isReconnecting_ will be reset when connection succeeds (in onHandshake)
  // or when it fails again (in scheduleReconnect)
}

//=============================================================================
// Virtual Method Defaults
//=============================================================================
void WebsocketClientBase::configureWebSocket() {
  // Default: set standard client timeout
  ws_->set_option(
      websocket::stream_base::timeout::suggested(beast::role_type::client));
}

void WebsocketClientBase::onError(const std::string& context, beast::error_code ec) {
  spdlog::error("{} {} failed: {}", getLogPrefix(), context, ec.message());
}

// onDisconnected is defined inline in header

bool WebsocketClientBase::onReconnecting(uint32_t attempt, std::chrono::milliseconds delay) {
  // Default: proceed with reconnection
  return true;
}

void WebsocketClientBase::onReconnectFailed() {
  // Default: just log
  spdlog::error("{} Reconnection failed permanently.", getLogPrefix());
}

//=============================================================================
// Disconnection Handling
//=============================================================================
void WebsocketClientBase::doClose() {
  if (!ws_) {
    // WebSocket already destroyed, just trigger reconnection if needed
    onDisconnected();
    if (reconnectConfig_.enabled && !shouldStop_.load(std::memory_order_acquire)) {
      scheduleReconnect();
    }
    return;
  }
  
  // Close the WebSocket gracefully with normal close code
  websocket::close_reason reason(websocket::close_code::normal, "Client disconnect");
  ws_->async_close(reason,
                   [this](beast::error_code ec) {
                     onClose(ec);
                   });
}

void WebsocketClientBase::onClose(beast::error_code ec) {
  if (ec && ec != net::error::operation_aborted) {
    // Log error but continue with cleanup
    spdlog::warn("{} Error during close: {}", getLogPrefix(), ec.message());
  } else {
    spdlog::info("{} WebSocket closed gracefully", getLogPrefix());
  }
  
  // Stop heartbeat when disconnecting
  stopHeartbeat();
  
  // Ensure we're marked as disconnected
  bool wasConnected = isConnected_.exchange(false, std::memory_order_acq_rel);
  
  // Notify derived class
  if (wasConnected) {
    onDisconnected();
  }
  
  // Recreate WebSocket for potential reconnection
  recreateWebSocket();
  
  // Schedule reconnection if enabled and not stopping
  if (reconnectConfig_.enabled && !shouldStop_.load(std::memory_order_acquire)) {
    // Reset reconnect attempt counter for manual disconnects
    reconnectAttempt_.store(0, std::memory_order_release);
    scheduleReconnect();
  }
}

bool WebsocketClientBase::isConnected() const {
  return isConnected_.load(std::memory_order_acquire);
}

//=============================================================================
// Heartbeat/Keepalive
//=============================================================================
void WebsocketClientBase::startHeartbeat() {
  if (!reconnectConfig_.heartbeatEnabled) {
    return;
  }
  
  if (!isConnected_.load(std::memory_order_acquire)) {
    return;
  }
  
  spdlog::debug("{} Starting heartbeat with interval {}ms", 
                getLogPrefix(), reconnectConfig_.heartbeatInterval.count());
  if (!reconnectConfig_.heartbeatMessage.empty()) {
    spdlog::debug("{} Using application-level heartbeat: {}", 
                  getLogPrefix(), reconnectConfig_.heartbeatMessage);
  } else {
    spdlog::debug("{} Using WebSocket ping frames", getLogPrefix());
  }
  
  // Schedule first heartbeat
  scheduleNextHeartbeat();
}

void WebsocketClientBase::stopHeartbeat() {
  if (heartbeatTimer_) {
    try {
      heartbeatTimer_->cancel();
    } catch (...) {
      // Ignore cancellation errors
    }
  }
}

void WebsocketClientBase::sendPing() {
  if (!ws_ || !isConnected_.load(std::memory_order_acquire)) {
    return;
  }
  
  try {
    // If heartbeatMessage is provided, send it as a text message (application-level heartbeat)
    // Otherwise, send WebSocket ping frame (protocol-level heartbeat)
    if (!reconnectConfig_.heartbeatMessage.empty()) {
      // Send application-level heartbeat message
      sendText(reconnectConfig_.heartbeatMessage);
      spdlog::info("{} Sent heartbeat: {}", 
                   getLogPrefix(), reconnectConfig_.heartbeatMessage);
      // Schedule next heartbeat
      scheduleNextHeartbeat();
    } else {
      // Send WebSocket ping frame (protocol-level)
      ws_->async_ping("",
                      [this](beast::error_code ec) {
                        onPingSent(ec);
                      });
      spdlog::info("{} Sent WebSocket ping frame", getLogPrefix());
    }
  } catch (const std::exception& e) {
    spdlog::error("{} Exception sending heartbeat: {}", getLogPrefix(), e.what());
    // If heartbeat fails, connection might be broken
    bool wasConnected = isConnected_.exchange(false, std::memory_order_acq_rel);
    if (wasConnected) {
      onDisconnected();
      scheduleReconnect();
    }
  }
}

void WebsocketClientBase::onPingSent(beast::error_code ec) {
  if (ec) {
    if (ec == net::error::operation_aborted) {
      return; // Operation was cancelled
    }
    
    spdlog::warn("{} WebSocket ping failed: {}", getLogPrefix(), ec.message());
    
    // If ping fails, connection might be broken
    bool wasConnected = isConnected_.exchange(false, std::memory_order_acq_rel);
    if (wasConnected) {
      onDisconnected();
      scheduleReconnect();
    }
    return;
  }
  
  // Schedule next heartbeat
  scheduleNextHeartbeat();
}

void WebsocketClientBase::scheduleNextHeartbeat() {
  if (!isConnected_.load(std::memory_order_acquire) || 
      shouldStop_.load(std::memory_order_acquire)) {
    return;
  }
  
  heartbeatTimer_->expires_after(reconnectConfig_.heartbeatInterval);
  heartbeatTimer_->async_wait([this](beast::error_code ec) {
    if (ec == net::error::operation_aborted) {
      return; // Timer was cancelled
    }
    if (ec) {
      spdlog::error("{} Heartbeat timer error: {}", getLogPrefix(), ec.message());
      return;
    }
    
    // Check if still connected
    if (!isConnected_.load(std::memory_order_acquire) || 
        shouldStop_.load(std::memory_order_acquire)) {
      return;
    }
    
    sendPing();
  });
}

} // namespace networking
