#pragma once

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <mongocxx/client.hpp>
#include <mongocxx/instance.hpp>
#include <mongocxx/database.hpp>
#include <mongocxx/collection.hpp>
#include <bsoncxx/document/view.hpp>
#include <bsoncxx/document/value.hpp>
#include <spdlog/spdlog.h>

namespace orchestrator::storage {

/**
 * Generalized MongoDB storage class.
 * Provides generic database operations for any data type.
 */
class Mongo {
public:
    /**
     * Constructor
     * 
     * @param connectionUri MongoDB connection URI (e.g., "mongodb://localhost:27017")
     * @param databaseName Database name (default: "trading_terminal")
     */
    Mongo(const std::string& connectionUri = "mongodb://localhost:27017",
          const std::string& databaseName = "trading_terminal");

    /**
     * Destructor
     */
    ~Mongo();

    // Delete copy and move constructors
    Mongo(const Mongo&) = delete;
    Mongo& operator=(const Mongo&) = delete;
    Mongo(Mongo&&) = delete;
    Mongo& operator=(Mongo&&) = delete;

    /**
     * Insert multiple documents into a collection.
     * 
     * @param collectionName Name of the collection
     * @param documents Vector of BSON documents to insert
     * @return true if insertion was successful
     */
    bool insertMany(const std::string& collectionName, 
                   const std::vector<bsoncxx::document::value>& documents);

    /**
     * Insert a single document into a collection.
     * 
     * @param collectionName Name of the collection
     * @param document BSON document to insert
     * @return true if insertion was successful
     */
    bool insertOne(const std::string& collectionName, 
                  const bsoncxx::document::value& document);

    /**
     * Query documents from a collection.
     * 
     * @param collectionName Name of the collection
     * @param filter BSON filter document
     * @param sort Optional sort document (empty = no sort)
     * @param limit Optional limit (0 = no limit)
     * @return Vector of BSON document values (owns the data)
     */
    std::vector<bsoncxx::document::value> find(const std::string& collectionName,
                                               const bsoncxx::document::view& filter,
                                               const bsoncxx::document::view& sort = bsoncxx::document::view{},
                                               int64_t limit = 0);

    /**
     * Create a timeseries collection if it doesn't exist.
     * 
     * @param collectionName Name of the collection
     * @param timeField Name of the time field
     * @param metaField Optional name of the metadata field (empty = no meta field)
     * @param granularity Granularity level: "seconds", "minutes", or "hours"
     * @return true if collection is ready
     */
    bool ensureTimeseriesCollection(const std::string& collectionName,
                                    const std::string& timeField,
                                    const std::string& metaField = "",
                                    const std::string& granularity = "seconds");

    /**
     * Create an index on a collection.
     * 
     * @param collectionName Name of the collection
     * @param indexKeys BSON document defining index keys
     * @param unique Whether the index should be unique
     * @return true if index was created successfully
     */
    bool createIndex(const std::string& collectionName,
                    const bsoncxx::document::view& indexKeys,
                    bool unique = false);

    /**
     * Get a collection reference.
     * 
     * @param collectionName Name of the collection
     * @return Collection reference
     */
    mongocxx::collection getCollection(const std::string& collectionName);

    /**
     * Get the database reference.
     * 
     * @return Database reference
     */
    mongocxx::database getDatabase() { return database_; }

    /**
     * Check if a collection exists.
     * 
     * @param collectionName Name of the collection
     * @return true if collection exists
     */
    bool collectionExists(const std::string& collectionName);

private:
    std::string connectionUri_;
    std::string databaseName_;
    
    mongocxx::client client_;
    mongocxx::database database_;
    
    // Static instance for MongoDB driver (must be initialized once)
    static std::unique_ptr<mongocxx::instance> instance_;
    static std::once_flag instanceFlag_;
};

} // namespace orchestrator::storage
