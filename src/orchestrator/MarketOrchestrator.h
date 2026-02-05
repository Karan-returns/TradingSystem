#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <memory>
#include "../common/Candle.h"

// Forward declarations
namespace orchestrator::ingestor::pipeline {
    class Pipeline;
    struct StockSymbol;
}

namespace orchestrator::interfaces::ingestor {
class IHistoricIngestor;
class ILiveIngestor;
}

namespace orchestrator::interfaces::storage {
class ICandleStorage;
}

namespace interfaces::ingestor {
class IAuthenticator;
}

namespace orchestrator::strategy {
class StrategyOrchestrator;
} // namespace orchestrator::strategy

namespace orchestrator::strategies {
class RSIStrategy;
}

namespace orchestrator {

/**
 * Central data holder for all market data across all timeframes.
 * Provides thread-safe access to in-memory candle storage.
 * 
 * Note: Candle operations (store, get, update) are handled by Pipeline class.
 * This class only provides access to the underlying data maps.
 * 
 * Manages data for timeframes:
 * - Historic: 1min, 1hour, 1day
 * - Aggregated: 5min, 15min, 30min, 4hour
 */
class MarketOrchestrator {
public:
    /**
     * Construct a MarketOrchestrator with explicit ingestor dependencies.
     *
     * MarketOrchestrator keeps shared ownership of these components and uses
     * them when constructing and running the ingestion pipeline.
     */
    MarketOrchestrator(
        std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
        std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
        std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
        std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage
    );

    ~MarketOrchestrator();

    /**
     * Run EnrichMoney pipeline with configuration from environment variables or provided parameters.
     * Creates all necessary components (authenticator, ingestors, storage) and runs the pipeline.
     * 
     * @param csvFilename Path to MarketWatch CSV file (defaults to "test_market_watch.csv" or MARKET_WATCH_CSV env var)
     * @param mobile Mobile number (defaults to ENRICH_MOBILE env var or test default)
     * @param partnerCode Partner code (defaults to ENRICH_PARTNER_CODE env var or test default)
     * @param partnerChannel Partner channel (defaults to ENRICH_PARTNER_CHANNEL env var or test default)
     * @param apiKey API key (defaults to ENRICH_API_KEY env var or test default)
     * @param mongoUri MongoDB URI (defaults to MONGODB_URI env var or "mongodb://localhost:27017")
     * @param mongoDbName MongoDB database name (defaults to "trading_terminal")
     * @param mongoCollectionName MongoDB collection name (defaults to "candles")
     * @return true if pipeline was started successfully, false otherwise
     */
    bool runEnrichMoneyPipeline(
        const std::string& csvFilename = "",
        const std::string& mobile = "",
        const std::string& partnerCode = "",
        const std::string& partnerChannel = "",
        const std::string& apiKey = "",
        const std::string& mongoUri = "",
        const std::string& mongoDbName = "trading_terminal",
        const std::string& mongoCollectionName = "candles"
    );

    /**
     * Run EnrichMoney pipeline for an explicit list of stocks.
     * This is primarily intended for testing with a limited stock universe.
     */
    bool runEnrichMoneyPipeline(
        const std::vector<orchestrator::ingestor::pipeline::StockSymbol>& stocks,
        const std::string& mobile = "",
        const std::string& partnerCode = "",
        const std::string& partnerChannel = "",
        const std::string& apiKey = "",
        const std::string& mongoUri = "",
        const std::string& mongoDbName = "trading_terminal",
        const std::string& mongoCollectionName = "candles"
    );

    /**
     * Stop the running pipeline if one exists.
     */
    void stopPipeline();

    /**
     * Get references to the data maps for Pipeline construction.
     * These references remain valid for the lifetime of MarketOrchestrator.
     */
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData1min() { return data_1min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData1hour() { return data_1hour_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData1day() { return data_1day_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData5min() { return data_5min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData15min() { return data_15min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData30min() { return data_30min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData4hour() { return data_4hour_; }
    std::mutex& getDataMutex() { return dataMutex_; }

private:
    // In-memory storage for all timeframes
    // Maps: symbol (exchange|tokenId) -> vector of candles
    mutable std::mutex dataMutex_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1hour_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1day_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_5min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_15min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_30min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_4hour_;

    // Pipeline instance (managed by MarketOrchestrator)
    std::unique_ptr<orchestrator::ingestor::pipeline::Pipeline> pipeline_;

    // Ingestor dependencies (injected via constructor)
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator_;
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor_;
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor_;
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage_;

    // Strategy orchestrator (loads and runs strategies from config)
    std::unique_ptr<orchestrator::strategy::StrategyOrchestrator> strategyOrchestrator_;

public:
    // Accessor used mainly for testing/inspection
    orchestrator::strategies::RSIStrategy* getRsiStrategy();
};

} // namespace orchestrator

