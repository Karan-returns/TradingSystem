#pragma once

#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/instance.hpp>
#include <mongocxx/pool.hpp>
#include <mongocxx/database.hpp>
#include <mongocxx/collection.hpp>
#include <bsoncxx/builder/stream/document.hpp>
#include <bsoncxx/builder/basic/array.hpp>
#include <bsoncxx/json.hpp>
#include <memory>
#include <optional>

namespace common {

/**
 * MongoDB TimeSeries Manager
 * Handles insertion and retrieval of time series data in MongoDB TimeSeries collections
 */
class MongoDBTimeSeries {
public:
    /**
     * Constructor
     * @param connectionUri MongoDB connection URI (e.g., "mongodb://localhost:27017")
     * @param databaseName Name of the database to use
     */
    MongoDBTimeSeries(const std::string& connectionUri, const std::string& databaseName);

    /**
     * Destructor
     */
    ~MongoDBTimeSeries();

    /**
     * Insert a single time series document into MongoDB
     * @param collectionName Name of the TimeSeries collection
     * @param document JSON document to insert (must contain timestamp field)
     * @return true if insertion was successful, false otherwise
     */
    bool insertDocument(const std::string& collectionName, const nlohmann::json& document);

    /**
     * Insert multiple time series documents in a batch
     * @param collectionName Name of the TimeSeries collection
     * @param documents Vector of JSON documents to insert
     * @return Number of documents successfully inserted
     */
    size_t insertDocuments(const std::string& collectionName, const std::vector<nlohmann::json>& documents);

    /**
     * Query time series data with filters
     * @param collectionName Name of the TimeSeries collection
     * @param filter JSON filter object (e.g., {"symbol": "NIFTY", "timestamp": {"$gte": "2024-01-01"}})
     * @param limit Maximum number of documents to return (0 = no limit)
     * @param sortOrder Sort order: 1 for ascending, -1 for descending (default: -1 for newest first)
     * @return Vector of JSON documents matching the query
     */
    std::vector<nlohmann::json> queryDocuments(
        const std::string& collectionName,
        const nlohmann::json& filter = nlohmann::json::object(),
        size_t limit = 0,
        int sortOrder = -1
    );

    /**
     * Query time series data by time range
     * @param collectionName Name of the TimeSeries collection
     * @param startTime Start timestamp (ISO 8601 string or Unix timestamp)
     * @param endTime End timestamp (ISO 8601 string or Unix timestamp)
     * @param additionalFilter Additional filter criteria (optional)
     * @param limit Maximum number of documents to return (0 = no limit)
     * @param sortOrder Sort order: 1 for ascending, -1 for descending (default: 1 for chronological)
     * @return Vector of JSON documents in the time range
     */
    std::vector<nlohmann::json> queryByTimeRange(
        const std::string& collectionName,
        const std::string& startTime,
        const std::string& endTime,
        const nlohmann::json& additionalFilter = nlohmann::json::object(),
        size_t limit = 0,
        int sortOrder = 1
    );

    /**
     * Get the latest document(s) from a collection
     * @param collectionName Name of the TimeSeries collection
     * @param filter Optional filter criteria
     * @param count Number of latest documents to retrieve (default: 1)
     * @return Vector of JSON documents (most recent first)
     */
    std::vector<nlohmann::json> getLatestDocuments(
        const std::string& collectionName,
        const nlohmann::json& filter = nlohmann::json::object(),
        size_t count = 1
    );

    /**
     * Check if connection to MongoDB is healthy
     * @return true if connection is healthy, false otherwise
     */
    bool isConnected() const;

    /**
     * Get database instance (for advanced operations)
     * @return Reference to the MongoDB database
     */
    mongocxx::database getDatabase();

    /**
     * Create a TimeSeries collection with proper configuration
     * @param collectionName Name of the TimeSeries collection to create
     * @param timeField Name of the field that contains the timestamp (default: "timestamp")
     * @param metaField Optional name of the metadata field (e.g., "symbol", "instrument")
     * @param granularity Granularity level: "seconds", "minutes", or "hours" (default: "seconds")
     * @return true if collection was created successfully, false otherwise
     */
    bool createTimeSeriesCollection(
        const std::string& collectionName,
        const std::string& timeField = "timestamp",
        const std::optional<std::string>& metaField = std::nullopt,
        const std::string& granularity = "seconds"
    );

private:
    std::string connectionUri_;
    std::string databaseName_;
    std::unique_ptr<mongocxx::client> client_;
    mongocxx::database database_;
    static mongocxx::instance instance_;  // MongoDB driver instance (singleton)

    /**
     * Convert nlohmann::json to bsoncxx::document::value
     */
    bsoncxx::document::value jsonToBson(const nlohmann::json& json);

    /**
     * Convert bsoncxx::document::view to nlohmann::json
     */
    nlohmann::json bsonToJson(const bsoncxx::document::view& bson);

    /**
     * Get collection handle
     */
    mongocxx::collection getCollection(const std::string& collectionName);

    /**
     * Initialize MongoDB connection
     */
    bool initializeConnection();
};

} // namespace common

