#pragma once

#include "../interfaces/ILiveData.h"
#include <memory>
#include <spdlog/spdlog.h>

namespace orchestrator {

class MarketPipeline {
public:
    MarketPipeline(std::shared_ptr<interfaces::ILiveData> ingestor);
    ~MarketPipeline();

    /**
     * Start the market pipeline
     */
    bool start();

    /**
     * Stop the market pipeline
     */                                      
    void stop();

    /**
     * Check if the pipeline is healthy
     */
    bool isHealthy() const;

private:
    std::shared_ptr<interfaces::ILiveData> ingestor_;
};

} // namespace orchestrator

