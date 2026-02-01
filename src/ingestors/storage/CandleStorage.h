#pragma once

#include <string>
#include <vector>
#include <memory>
#include "../../storage/Mongo.h"
#include "../../common/Candle.h"
#include "../../interfaces/storage/ICandleStorage.h"
#include <bsoncxx/builder/stream/document.hpp>
#include <bsoncxx/builder/stream/helpers.hpp>

namespace orchestrator::ingestor::storage {

/**
 * Candle-specific storage class using generalized Mongo storage.
 * Handles storage and retrieval of candle data in MongoDB timeseries collections.
 */
class CandleStorage : public orchestrator::interfaces::storage::ICandleStorage {
public:
    /**
     * Constructor
     * 
     * @param mongo Shared pointer to Mongo instance
     * @param collectionPrefix Prefix for collection names (default: "candles")
     */
    CandleStorage(std::shared_ptr<orchestrator::storage::Mongo> mongo,
                  const std::string& collectionPrefix = "candles");

    /**
     * Destructor
     */
    ~CandleStorage() = default;

    // Delete copy and move constructors
    CandleStorage(const CandleStorage&) = delete;
    CandleStorage& operator=(const CandleStorage&) = delete;
    CandleStorage(CandleStorage&&) = delete;
    CandleStorage& operator=(CandleStorage&&) = delete;

    /**
     * Push candles to MongoDB for a specific stock.
     * Uses bulk insert for performance.
     * 
     * @param stock Stock symbol
     * @param candles Vector of candles to insert
     * @return true if insertion was successful
     */
    bool mongopush(const std::string& stock, const std::vector<orchestrator::common::Candle>& candles) override;

    /**
     * Import candles from MongoDB for a specific stock.
     * Optionally filter by time range.
     * 
     * @param stock Stock symbol
     * @param startTime Optional start timestamp (0 = no limit)
     * @param endTime Optional end timestamp (0 = no limit)
     * @return Vector of candles sorted by timestamp
     */
    std::vector<orchestrator::common::Candle> import(const std::string& stock,
                                                      int64_t startTime = 0,
                                                      int64_t endTime = 0) override;

    /**
     * Get the collection name for a stock.
     * 
     * @param stock Stock symbol
     * @return Collection name
     */
    std::string getCollectionName(const std::string& stock) const;

private:
    /**
     * Parse a BSON document to a Candle struct.
     * 
     * @param doc BSON document view
     * @return Candle struct
     */
    orchestrator::common::Candle candleParser(const bsoncxx::document::view& doc);

    /**
     * Convert a Candle struct to a BSON document.
     * 
     * @param candle Candle struct
     * @param stock Stock symbol
     * @return BSON document value
     */
    bsoncxx::document::value candleToBson(const orchestrator::common::Candle& candle,
                                          const std::string& stock);

    /**
     * Initialize timeseries collection for a stock if it doesn't exist.
     * 
     * @param stock Stock symbol
     * @return true if collection is ready
     */
    bool ensureTimeseriesCollection(const std::string& stock);

    std::shared_ptr<orchestrator::storage::Mongo> mongo_;
    std::string collectionPrefix_;
};

} // namespace orchestrator::ingestor::storage

