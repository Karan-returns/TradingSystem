#include "MongoDBTimeSeries.h"
#include <spdlog/spdlog.h>
#include <sstream>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <cstring>

namespace common {

// Initialize MongoDB driver instance (singleton, must be done once)
mongocxx::instance MongoDBTimeSeries::instance_{};

MongoDBTimeSeries::MongoDBTimeSeries(const std::string& connectionUri, const std::string& databaseName)
    : connectionUri_(connectionUri), databaseName_(databaseName) {
    if (!initializeConnection()) {
        spdlog::error("[MongoDBTimeSeries] Failed to initialize MongoDB connection");
    }
}

MongoDBTimeSeries::~MongoDBTimeSeries() {
    // MongoDB client will be automatically cleaned up
}

bool MongoDBTimeSeries::initializeConnection() {
    try {
        mongocxx::uri uri(connectionUri_);
        client_ = std::make_unique<mongocxx::client>(uri);
        database_ = (*client_)[databaseName_];
        
        // Test connection by pinging the database
        auto adminDb = (*client_)["admin"];
        auto result = adminDb.run_command(bsoncxx::builder::stream::document{} << "ping" << 1 << bsoncxx::builder::stream::finalize);
        
        spdlog::info("[MongoDBTimeSeries] Successfully connected to MongoDB: {}", connectionUri_);
        spdlog::info("[MongoDBTimeSeries] Using database: {}", databaseName_);
        return true;
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Connection error: {}", e.what());
        return false;
    }
}

bool MongoDBTimeSeries::isConnected() const {
    if (!client_) {
        return false;
    }
    
    try {
        // Ping the database to check connection
        auto adminDb = (*client_)["admin"];
        auto result = adminDb.run_command(bsoncxx::builder::stream::document{} << "ping" << 1 << bsoncxx::builder::stream::finalize);
        return true;
    } catch (const std::exception& e) {
        spdlog::warn("[MongoDBTimeSeries] Connection check failed: {}", e.what());
        return false;
    }
}

mongocxx::database MongoDBTimeSeries::getDatabase() {
    return database_;
}

mongocxx::collection MongoDBTimeSeries::getCollection(const std::string& collectionName) {
    return database_[collectionName];
}

// Helper function to parse ISO 8601 timestamp string to milliseconds since epoch
static int64_t parseIsoTimestamp(const std::string& timestampStr) {
    std::tm tm = {};
    std::memset(&tm, 0, sizeof(tm));
    std::istringstream ss(timestampStr);
    
    // Parse ISO 8601 format: YYYY-MM-DDTHH:MM:SS.sssZ or YYYY-MM-DDTHH:MM:SSZ
    std::string format = "%Y-%m-%dT%H:%M:%S";
    ss >> std::get_time(&tm, format.c_str());
    
    if (ss.fail()) {
        throw std::runtime_error("Failed to parse timestamp: " + timestampStr);
    }
    
    // Extract milliseconds if present
    int milliseconds = 0;
    size_t dotPos = timestampStr.find('.');
    if (dotPos != std::string::npos) {
        size_t zPos = timestampStr.find('Z', dotPos);
        if (zPos == std::string::npos) {
            zPos = timestampStr.find('+', dotPos);
        }
        if (zPos == std::string::npos) {
            zPos = timestampStr.find('-', dotPos + 1);  // Timezone offset
        }
        if (zPos != std::string::npos) {
            std::string msStr = timestampStr.substr(dotPos + 1, zPos - dotPos - 1);
            if (msStr.length() > 3) msStr = msStr.substr(0, 3);
            while (msStr.length() < 3) msStr += "0";
            if (!msStr.empty()) {
                milliseconds = std::stoi(msStr);
            }
        }
    }
    
    // Convert tm to time_t (using UTC)
    // Use a portable method: calculate seconds since epoch manually
    std::time_t time = 0;
    #ifdef _WIN32
        time = _mkgmtime(&tm);
    #else
        // timegm is a GNU extension, use it if available
        time = timegm(&tm);
    #endif
    
    if (time == -1 || time == 0) {
        // Fallback: manual calculation if timegm fails
        // Calculate seconds since epoch manually
        const int daysSinceEpoch = (tm.tm_year - 70) * 365 + (tm.tm_year - 69) / 4 - (tm.tm_year - 1) / 100 + (tm.tm_year + 299) / 400;
        const int secondsInDay = tm.tm_hour * 3600 + tm.tm_min * 60 + tm.tm_sec;
        time = daysSinceEpoch * 86400 + secondsInDay + tm.tm_yday * 86400 - 86400;
        
        if (time < 0) {
            throw std::runtime_error("Invalid timestamp: " + timestampStr);
        }
    }
    
    // Convert to milliseconds since epoch
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::from_time_t(time).time_since_epoch()
    ).count();
    
    return ms + milliseconds;
}

bsoncxx::document::value MongoDBTimeSeries::jsonToBson(const nlohmann::json& json) {
    try {
        bsoncxx::builder::stream::document builder;
        
        for (auto& [key, value] : json.items()) {
            // Check if this is a timestamp field (by name or by value format)
            bool isTimestamp = (key == "timestamp" || key == "time" || key == "date" || 
                               key == "created_at" || key == "updated_at");
            
            if (isTimestamp && value.is_string()) {
                // Try to parse ISO 8601 timestamp string
                std::string timestampStr = value.get<std::string>();
                
                // Check if it looks like an ISO 8601 timestamp
                if (timestampStr.find('T') != std::string::npos && 
                    (timestampStr.find('Z') != std::string::npos || 
                     timestampStr.find('+') != std::string::npos ||
                     timestampStr.find('-') != std::string::npos)) {
                    try {
                        int64_t ms = parseIsoTimestamp(timestampStr);
                        builder << key << bsoncxx::types::b_date(std::chrono::milliseconds(ms));
                    } catch (const std::exception& e) {
                        spdlog::warn("[MongoDBTimeSeries] Failed to parse timestamp '{}': {}, keeping as string", 
                                    timestampStr, e.what());
                        builder << key << timestampStr;
                    }
                } else {
                    // Not a valid timestamp format, add as string
                    builder << key << timestampStr;
                }
            } else if (value.is_object()) {
                // Recursively handle nested objects
                builder << key << jsonToBson(value).view();
            } else if (value.is_array()) {
                // Handle arrays - use basic builder instead of stream
                bsoncxx::builder::basic::array arrayBuilder;
                for (const auto& item : value) {
                    if (item.is_string()) {
                        arrayBuilder.append(item.get<std::string>());
                    } else if (item.is_number_integer()) {
                        arrayBuilder.append(item.get<int64_t>());
                    } else if (item.is_number_float()) {
                        arrayBuilder.append(item.get<double>());
                    } else if (item.is_boolean()) {
                        arrayBuilder.append(item.get<bool>());
                    } else if (item.is_object()) {
                        arrayBuilder.append(jsonToBson(item).view());
                    } else if (item.is_null()) {
                        arrayBuilder.append(bsoncxx::types::b_null());
                    }
                }
                builder << key << arrayBuilder.extract();
            } else if (value.is_string()) {
                builder << key << value.get<std::string>();
            } else if (value.is_number_integer()) {
                builder << key << value.get<int64_t>();
            } else if (value.is_number_float()) {
                builder << key << value.get<double>();
            } else if (value.is_boolean()) {
                builder << key << value.get<bool>();
            } else if (value.is_null()) {
                builder << key << bsoncxx::types::b_null();
            }
        }
        
        return builder << bsoncxx::builder::stream::finalize;
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to convert JSON to BSON: {}", e.what());
        // Fallback to simple conversion
        try {
            std::string jsonStr = json.dump();
            return bsoncxx::from_json(jsonStr);
        } catch (...) {
            throw;
        }
    }
}

nlohmann::json MongoDBTimeSeries::bsonToJson(const bsoncxx::document::view& bson) {
    try {
        std::string jsonStr = bsoncxx::to_json(bson);
        return nlohmann::json::parse(jsonStr);
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to convert BSON to JSON: {}", e.what());
        return nlohmann::json::object();
    }
}

bool MongoDBTimeSeries::insertDocument(const std::string& collectionName, const nlohmann::json& document) {
    if (!isConnected()) {
        spdlog::error("[MongoDBTimeSeries] Cannot insert: not connected to MongoDB");
        return false;
    }

    try {
        auto collection = getCollection(collectionName);
        auto bsonDoc = jsonToBson(document);
        auto result = collection.insert_one(bsonDoc.view());
        
        if (result && result->result().inserted_count() > 0) {
            spdlog::debug("[MongoDBTimeSeries] Successfully inserted document into collection: {}", collectionName);
            return true;
        } else {
            spdlog::warn("[MongoDBTimeSeries] Insert operation returned no inserted count");
            return false;
        }
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to insert document: {}", e.what());
        return false;
    }
}

size_t MongoDBTimeSeries::insertDocuments(const std::string& collectionName, const std::vector<nlohmann::json>& documents) {
    if (!isConnected()) {
        spdlog::error("[MongoDBTimeSeries] Cannot insert: not connected to MongoDB");
        return 0;
    }

    if (documents.empty()) {
        return 0;
    }

    try {
        auto collection = getCollection(collectionName);
        std::vector<bsoncxx::document::value> bsonDocs;
        bsonDocs.reserve(documents.size());

        for (const auto& doc : documents) {
            bsonDocs.push_back(jsonToBson(doc));
        }

        std::vector<bsoncxx::document::view> views;
        views.reserve(bsonDocs.size());
        for (const auto& doc : bsonDocs) {
            views.push_back(doc.view());
        }

        auto result = collection.insert_many(views);
        
        if (result) {
            size_t insertedCount = result->inserted_ids().size();
            spdlog::info("[MongoDBTimeSeries] Successfully inserted {}/{} documents into collection: {}", 
                        insertedCount, documents.size(), collectionName);
            return insertedCount;
        } else {
            spdlog::warn("[MongoDBTimeSeries] Bulk insert operation returned no result");
            return 0;
        }
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to insert documents: {}", e.what());
        return 0;
    }
}

std::vector<nlohmann::json> MongoDBTimeSeries::queryDocuments(
    const std::string& collectionName,
    const nlohmann::json& filter,
    size_t limit,
    int sortOrder) {
    
    std::vector<nlohmann::json> results;

    if (!isConnected()) {
        spdlog::error("[MongoDBTimeSeries] Cannot query: not connected to MongoDB");
        return results;
    }

    try {
        auto collection = getCollection(collectionName);
        
        // Convert filter JSON to BSON
        bsoncxx::document::value filterBson = jsonToBson(filter);
        
        // Build sort options (default: sort by timestamp descending)
        bsoncxx::builder::stream::document sortBuilder;
        sortBuilder << "timestamp" << sortOrder;
        auto sortDoc = sortBuilder << bsoncxx::builder::stream::finalize;

        mongocxx::options::find opts;
        opts.sort(sortDoc.view());
        if (limit > 0) {
            opts.limit(static_cast<int64_t>(limit));
        }

        auto cursor = collection.find(filterBson.view(), opts);
        
        for (auto&& doc : cursor) {
            results.push_back(bsonToJson(doc));
        }

        spdlog::debug("[MongoDBTimeSeries] Query returned {} documents from collection: {}", 
                     results.size(), collectionName);
        return results;
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to query documents: {}", e.what());
        return results;
    }
}

std::vector<nlohmann::json> MongoDBTimeSeries::queryByTimeRange(
    const std::string& collectionName,
    const std::string& startTime,
    const std::string& endTime,
    const nlohmann::json& additionalFilter,
    size_t limit,
    int sortOrder) {
    
    std::vector<nlohmann::json> results;

    if (!isConnected()) {
        spdlog::error("[MongoDBTimeSeries] Cannot query: not connected to MongoDB");
        return results;
    }

    try {
        // Build time range filter
        nlohmann::json timeFilter = {
            {"timestamp", {
                {"$gte", startTime},
                {"$lte", endTime}
            }}
        };

        // Merge with additional filter
        nlohmann::json combinedFilter = additionalFilter;
        if (combinedFilter.contains("timestamp")) {
            // Merge timestamp conditions if both exist
            auto& ts = combinedFilter["timestamp"];
            if (ts.is_object() && timeFilter["timestamp"].is_object()) {
                for (auto& [key, value] : timeFilter["timestamp"].items()) {
                    ts[key] = value;
                }
            }
        } else {
            combinedFilter["timestamp"] = timeFilter["timestamp"];
        }

        return queryDocuments(collectionName, combinedFilter, limit, sortOrder);
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to query by time range: {}", e.what());
        return results;
    }
}

std::vector<nlohmann::json> MongoDBTimeSeries::getLatestDocuments(
    const std::string& collectionName,
    const nlohmann::json& filter,
    size_t count) {
    
    return queryDocuments(collectionName, filter, count, -1);  // -1 = descending (newest first)
}

bool MongoDBTimeSeries::createTimeSeriesCollection(
    const std::string& collectionName,
    const std::string& timeField,
    const std::optional<std::string>& metaField,
    const std::string& granularity) {
    
    if (!isConnected()) {
        spdlog::error("[MongoDBTimeSeries] Cannot create collection: not connected to MongoDB");
        return false;
    }

    try {
        // Check if collection already exists
        auto collections = database_.list_collection_names();
        for (const auto& coll : collections) {
            if (coll == collectionName) {
                spdlog::info("[MongoDBTimeSeries] Collection '{}' already exists", collectionName);
                return true;
            }
        }

        // Build create collection command with TimeSeries options
        bsoncxx::builder::stream::document cmdBuilder;
        cmdBuilder << "create" << collectionName;
        
        bsoncxx::builder::stream::document timeseriesBuilder;
        timeseriesBuilder << "timeField" << timeField;
        
        if (metaField.has_value()) {
            timeseriesBuilder << "metaField" << metaField.value();
        }
        
        timeseriesBuilder << "granularity" << granularity;
        cmdBuilder << "timeseries" << timeseriesBuilder;
        
        auto cmd = cmdBuilder << bsoncxx::builder::stream::finalize;
        auto result = database_.run_command(cmd.view());
        
        spdlog::info("[MongoDBTimeSeries] Created TimeSeries collection '{}' with timeField='{}', granularity='{}'", 
                    collectionName, timeField, granularity);
        if (metaField.has_value()) {
            spdlog::info("[MongoDBTimeSeries] Collection metaField='{}'", metaField.value());
        }
        
        return true;
    } catch (const std::exception& e) {
        spdlog::error("[MongoDBTimeSeries] Failed to create TimeSeries collection: {}", e.what());
        return false;
    }
}

} // namespace common

