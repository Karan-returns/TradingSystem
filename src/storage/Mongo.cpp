#include "Mongo.h"
#include <mongocxx/options/find.hpp>
#include <mongocxx/options/index.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <algorithm>
#include <fstream>
#include <chrono>

namespace orchestrator::storage {

// Static member initialization
std::unique_ptr<mongocxx::instance> Mongo::instance_ = nullptr;
std::once_flag Mongo::instanceFlag_;

Mongo::Mongo(const std::string& connectionUri,
             const std::string& databaseName)
    : connectionUri_(connectionUri),
      databaseName_(databaseName),
      client_(mongocxx::uri(connectionUri_)),
      database_(client_[databaseName_]) {
    
    // Initialize MongoDB driver instance (thread-safe, only once)
    std::call_once(instanceFlag_, []() {
        instance_ = std::make_unique<mongocxx::instance>();
    });
    
    spdlog::info("[Mongo] Connected to MongoDB: {} (database: {})", connectionUri_, databaseName_);
}

Mongo::~Mongo() {
    spdlog::debug("[Mongo] Closing MongoDB connection");
}

bool Mongo::collectionExists(const std::string& collectionName) {
    auto collections = database_.list_collection_names();
    for (const auto& collName : collections) {
        if (collName == collectionName) {
            return true;
        }
    }
    return false;
}

bool Mongo::ensureTimeseriesCollection(const std::string& collectionName,
                                       const std::string& timeField,
                                       const std::string& metaField,
                                       const std::string& granularity) {
    // Check if collection already exists
    if (collectionExists(collectionName)) {
        spdlog::debug("[Mongo] Timeseries collection '{}' already exists", collectionName);
        return true;
    }
    
    // Create timeseries collection
    try {
        using bsoncxx::builder::basic::document;
        
        // Configure timeseries options as a BSON document
        document timeseries_opts{};
        timeseries_opts.append(
            bsoncxx::builder::basic::kvp("timeField", timeField),
            bsoncxx::builder::basic::kvp("granularity", granularity)
        );
        
        if (!metaField.empty()) {
            timeseries_opts.append(bsoncxx::builder::basic::kvp("metaField", metaField));
        }
        
        // Create options document
        document opts{};
        opts.append(bsoncxx::builder::basic::kvp("timeseries", timeseries_opts.extract()));
        
        // Create the collection using command
        database_.create_collection(collectionName, opts.extract());
        
        spdlog::info("[Mongo] Created timeseries collection '{}'", collectionName);
        return true;
    } catch (const std::exception& e) {
        spdlog::error("[Mongo] Failed to create timeseries collection '{}': {}", collectionName, e.what());
        return false;
    }
}

bool Mongo::createIndex(const std::string& collectionName,
                       const bsoncxx::document::view& indexKeys,
                       bool unique) {
    try {
        mongocxx::collection coll = database_[collectionName];
        mongocxx::options::index opts;
        
        if (unique) {
            opts.unique(true);
        }
        
        coll.create_index(indexKeys, opts);
        spdlog::debug("[Mongo] Created index on collection '{}'", collectionName);
        return true;
    } catch (const std::exception& e) {
        spdlog::error("[Mongo] Failed to create index on collection '{}': {}", collectionName, e.what());
        return false;
    }
}

mongocxx::collection Mongo::getCollection(const std::string& collectionName) {
    return database_[collectionName];
}

bool Mongo::insertMany(const std::string& collectionName,
                      const std::vector<bsoncxx::document::value>& documents) {
    if (documents.empty()) {
        spdlog::warn("[Mongo] No documents to insert into collection: {}", collectionName);
        return true;  // Empty vector is not an error
    }
    
    mongocxx::collection coll = database_[collectionName];
    
    try {
        // Bulk insert
        auto result = coll.insert_many(documents);
        
        if (result) {
            size_t inserted = result->inserted_count();
            spdlog::debug("[Mongo] Inserted {} documents into collection: {}", inserted, collectionName);
            return inserted == documents.size();
        } else {
            spdlog::error("[Mongo] Bulk insert failed for collection: {}", collectionName);
            return false;
        }
    } catch (const std::exception& e) {
        spdlog::error("[Mongo] Error inserting documents into collection {}: {}", collectionName, e.what());
        return false;
    }
}

bool Mongo::insertOne(const std::string& collectionName,
                     const bsoncxx::document::value& document) {
    mongocxx::collection coll = database_[collectionName];
    
    try {
        auto result = coll.insert_one(document.view());
        if (result) {
            spdlog::debug("[Mongo] Inserted 1 document into collection: {}", collectionName);
            return true;
        } else {
            spdlog::error("[Mongo] Insert failed for collection: {}", collectionName);
            return false;
        }
    } catch (const std::exception& e) {
        spdlog::error("[Mongo] Error inserting document into collection {}: {}", collectionName, e.what());
        return false;
    }
}

std::vector<bsoncxx::document::value> Mongo::find(const std::string& collectionName,
                                                 const bsoncxx::document::view& filter,
                                                 const bsoncxx::document::view& sort,
                                                 int64_t limit) {
    std::vector<bsoncxx::document::value> results;
    mongocxx::collection coll = database_[collectionName];
    
    try {
        mongocxx::options::find opts;
        
        // Check if sort document is valid (not empty)
        if (sort.length() > 0) {
            opts.sort(sort);
        }
        
        if (limit > 0) {
            opts.limit(limit);
        }
        
        // Execute query
        auto cursor = coll.find(filter, opts);
        
        // Convert views to values (which own the data) to avoid lifetime issues
        for (const auto& doc : cursor) {
            results.push_back(bsoncxx::document::value(doc));
        }
        
        spdlog::debug("[Mongo] Found {} documents in collection: {}", results.size(), collectionName);
        return results;
    } catch (const std::exception& e) {
        spdlog::error("[Mongo] Error querying collection {}: {}", collectionName, e.what());
        return results;  // Return empty or partial result
    }
}

} // namespace orchestrator::storage
