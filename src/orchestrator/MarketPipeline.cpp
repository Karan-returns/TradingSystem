#include "MarketPipeline.h"
#include <spdlog/spdlog.h>

namespace orchestrator {

MarketPipeline::MarketPipeline(std::shared_ptr<interfaces::ILiveData> ingestor)
    : ingestor_(ingestor) {

    // Set up callback for live market data
    if (ingestor_) {
        ingestor_->setLiveMarketDataCallback([](const nlohmann::json& liveMarketData) {
            spdlog::info("[Pipeline] Received live market data: {}", liveMarketData.dump());
            // TODO: Process market data here
        });
        spdlog::info("[Pipeline] MarketPipeline initialized with ingestor");
    }
}

MarketPipeline::~MarketPipeline() {
    stop();
}

bool MarketPipeline::start() {
    if (!ingestor_) {
        spdlog::error("[Pipeline] Cannot start: ingestor not provided");
        return false;
    }

    if (!ingestor_->connect()) {
        spdlog::error("[Pipeline] Failed to connect ingestor");
        return false;
    }

    ingestor_->start();
    spdlog::info("[Pipeline] Started");
    return true;
}

void MarketPipeline::stop() {
    if (ingestor_) {
        ingestor_->stop();
        spdlog::info("[Pipeline] Stopped");
    }
}

bool MarketPipeline::isHealthy() const {
    return ingestor_ && ingestor_->isHealthy();
}

} // namespace orchestrator

