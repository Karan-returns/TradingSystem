#pragma once

#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include "../../../interfaces/IHistoricData.h"
#include "../../../common/MongoDBTimeSeries.h"

namespace orchestrator::ingestor::storage {

/**
 * Storage Ingestor for Historic Data
 * Fetches historic data from providers and stores incrementally in MongoDB TimeSeries collections.
 * Only stores new data that doesn't already exist in the database.
 */
class StorageIngestor {
public:
    /**
     * Constructor
     * @param historicProvider Historic data provider (e.g., EnrichMoneyHistoric)
     * @param mongoStorage MongoDB TimeSeries storage instance
     * @param collectionName Name of the MongoDB TimeSeries collection
     * @param interval Data interval (e.g., "minute", "1min", "5min", "1day")
     * @param period Period for data aggregation (e.g., "5" for 5-minute candles)
     */
    StorageIngestor(
        std::shared_ptr<orchestrator::interfaces::IHistoricData> historicProvider,
        std::shared_ptr<common::MongoDBTimeSeries> mongoStorage,
        const std::string& collectionName,
        const std::string& interval = "minute",
        const std::string& period = "5"
    );

    /**
     * Fetch and store historic data for multiple symbols incrementally
     * @param symbols Vector of symbol identifiers
     * @param exchange Exchange code (e.g., "NSE", "BSE")
     * @param daysBack Number of days to look back from current date
     * @param interval Data interval (e.g., "minute", "1min", "5min", "1day") - optional, uses constructor default if empty
     * @param period Period for data aggregation (e.g., "5" for 5-minute candles) - optional, uses constructor default if empty
     * @return Statistics about the operation (symbols processed, documents inserted, etc.)
     */
    nlohmann::json fetchAndStoreIncremental(
        const std::vector<std::string>& symbols,
        const std::string& exchange,
        int daysBack,
        const std::string& interval = "",
        const std::string& period = ""
    );

    /**
     * Get the latest timestamp for a symbol in the database
     * @param symbol Symbol identifier
     * @return ISO 8601 timestamp string of the latest record, or empty string if no data exists
     */
    std::string getLatestTimestamp(const std::string& symbol);

private:
    std::shared_ptr<orchestrator::interfaces::IHistoricData> historicProvider_;
    std::shared_ptr<common::MongoDBTimeSeries> mongoStorage_;
    std::string collectionName_;
    std::string interval_;
    std::string period_;
    
    // Batch size for MongoDB inserts (to avoid too many calls)
    static constexpr size_t BATCH_SIZE = 1000;
    
    /**
     * Process and store data for a single symbol
     * @param symbol Symbol identifier
     * @param exchange Exchange code
     * @param startDate Start date for fetching (ISO 8601 format)
     * @param endDate End date for fetching (ISO 8601 format)
     * @param interval Data interval (uses class default if empty)
     * @param period Period for data aggregation (uses class default if empty)
     * @return Number of documents inserted
     */
    size_t processSymbol(
        const std::string& symbol,
        const std::string& exchange,
        const std::string& startDate,
        const std::string& endDate,
        const std::string& interval = "",
        const std::string& period = ""
    );
    
    /**
     * Transform API response data to MongoDB document format
     * @param apiData Raw data from historic API
     * @param symbol Symbol identifier
     * @param exchange Exchange code
     * @return Vector of transformed JSON documents ready for MongoDB
     */
    std::vector<nlohmann::json> transformDataForMongo(
        const nlohmann::json& apiData,
        const std::string& symbol,
        const std::string& exchange
    );
    
    /**
     * Filter out documents that already exist in MongoDB
     * @param documents Documents to check
     * @param symbol Symbol identifier
     * @return Vector of documents that don't exist yet
     */
    std::vector<nlohmann::json> filterExistingDocuments(
        const std::vector<nlohmann::json>& documents,
        const std::string& symbol
    );
    
    /**
     * Get current timestamp in ISO 8601 format
     */
    std::string getCurrentTimestampISO() const;
    
    /**
     * Get timestamp N days ago in ISO 8601 format
     */
    std::string getTimestampDaysAgo(int days) const;
    
    /**
     * Parse timestamp from various formats and convert to ISO 8601
     */
    std::string normalizeTimestamp(const nlohmann::json& timestampField) const;
};

} // namespace orchestrator::ingestor::storage

