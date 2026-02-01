#include "CandleStorage.h"
#include <bsoncxx/types.hpp>
#include <algorithm>
#include <spdlog/spdlog.h>
#include <chrono>

namespace orchestrator::ingestor::storage {

CandleStorage::CandleStorage(std::shared_ptr<orchestrator::storage::Mongo> mongo,
                             const std::string& collectionPrefix)
    : mongo_(mongo), collectionPrefix_(collectionPrefix) {
    if (!mongo_) {
        throw std::invalid_argument("Mongo instance cannot be null");
    }
}

std::string CandleStorage::getCollectionName(const std::string& stock) const {
    // Sanitize stock symbol for collection name (replace invalid chars with underscore)
    std::string sanitized = stock;
    std::replace(sanitized.begin(), sanitized.end(), '.', '_');
    std::replace(sanitized.begin(), sanitized.end(), '-', '_');
    return collectionPrefix_ + "_" + sanitized;
}

bool CandleStorage::ensureTimeseriesCollection(const std::string& stock) {
    std::string collectionName = getCollectionName(stock);
    
    // Check if collection already exists
    if (mongo_->collectionExists(collectionName)) {
        return true;
    }
    
    // Create timeseries collection
    if (!mongo_->ensureTimeseriesCollection(collectionName, "DT", "stock", "seconds")) {
        return false;
    }
    
    // Create indexes for efficient querying
    using bsoncxx::builder::basic::document;
    
    // Index on DT (timestamp) for time-based queries
    document index_doc{};
    index_doc.append(bsoncxx::builder::basic::kvp("DT", 1));
    mongo_->createIndex(collectionName, index_doc.extract());
    
    // Compound index on stock and DT for efficient filtering
    document compound_index{};
    compound_index.append(
        bsoncxx::builder::basic::kvp("stock", 1),
        bsoncxx::builder::basic::kvp("DT", 1)
    );
    mongo_->createIndex(collectionName, compound_index.extract());
    
    spdlog::info("[CandleStorage] Created timeseries collection '{}' with indexes", collectionName);
    return true;
}

bsoncxx::document::value CandleStorage::candleToBson(const orchestrator::common::Candle& candle,
                                                     const std::string& stock) {
    using bsoncxx::builder::basic::document;
    
    // Convert int64 timestamp (seconds) to milliseconds for BSON datetime
    // MongoDB timeseries requires the time field to be a BSON UTC datetime
    int64_t timestamp_ms = candle.DT * 1000;
    
    document doc{};
    doc.append(
        bsoncxx::builder::basic::kvp("stock", stock),
        bsoncxx::builder::basic::kvp("DT", bsoncxx::types::b_date{std::chrono::milliseconds{timestamp_ms}}),
        bsoncxx::builder::basic::kvp("Open", candle.Open),
        bsoncxx::builder::basic::kvp("High", candle.High),
        bsoncxx::builder::basic::kvp("Low", candle.Low),
        bsoncxx::builder::basic::kvp("Close", candle.Close),
        bsoncxx::builder::basic::kvp("Volume", bsoncxx::types::b_int64{candle.Volume})
    );
    
    return doc.extract();
}

bool CandleStorage::mongopush(const std::string& stock, 
                              const std::vector<orchestrator::common::Candle>& candles) {
    if (candles.empty()) {
        spdlog::warn("[CandleStorage] No candles to push for stock: {}", stock);
        return true;  // Empty vector is not an error
    }
    
    // Ensure timeseries collection exists
    if (!ensureTimeseriesCollection(stock)) {
        return false;
    }
    
    // Convert candles to BSON documents
    std::vector<bsoncxx::document::value> documents;
    documents.reserve(candles.size());
    
    for (const auto& candle : candles) {
        documents.push_back(candleToBson(candle, stock));
    }
    
    // Insert using generalized Mongo class
    std::string collectionName = getCollectionName(stock);
    bool success = mongo_->insertMany(collectionName, documents);
    
    if (success) {
        spdlog::info("[CandleStorage] Inserted {} candles for stock: {}", candles.size(), stock);
    }
    
    return success;
}

std::vector<orchestrator::common::Candle> CandleStorage::import(const std::string& stock,
                                                                int64_t startTime,
                                                                int64_t endTime) {
    std::string collectionName = getCollectionName(stock);
    std::vector<orchestrator::common::Candle> candles;
    
    try {
        using bsoncxx::builder::basic::document;
        
        // Build query filter
        document filter{};
        filter.append(bsoncxx::builder::basic::kvp("stock", stock));
        
        if (startTime > 0 || endTime > 0) {
            document timeFilter{};
            if (startTime > 0 && endTime > 0) {
                // Convert seconds to milliseconds for BSON datetime
                timeFilter.append(
                    bsoncxx::builder::basic::kvp("$gte", bsoncxx::types::b_date{std::chrono::milliseconds{startTime * 1000}}),
                    bsoncxx::builder::basic::kvp("$lte", bsoncxx::types::b_date{std::chrono::milliseconds{endTime * 1000}})
                );
            } else if (startTime > 0) {
                timeFilter.append(bsoncxx::builder::basic::kvp("$gte", bsoncxx::types::b_date{std::chrono::milliseconds{startTime * 1000}}));
            } else if (endTime > 0) {
                timeFilter.append(bsoncxx::builder::basic::kvp("$lte", bsoncxx::types::b_date{std::chrono::milliseconds{endTime * 1000}}));
            }
            filter.append(bsoncxx::builder::basic::kvp("DT", timeFilter.extract()));
        }
        auto filter_doc = filter.extract();
        
        // Sort by timestamp (ascending)
        document sortDoc{};
        sortDoc.append(bsoncxx::builder::basic::kvp("DT", 1));
        auto sort_doc = sortDoc.extract();
        
        // Query using generalized Mongo class
        auto results = mongo_->find(collectionName, filter_doc.view(), sort_doc.view());
        
        // Parse results to candles
        for (const auto& doc : results) {
            candles.push_back(candleParser(doc));
        }
        
        spdlog::info("[CandleStorage] Imported {} candles for stock: {}", candles.size(), stock);
        return candles;
    } catch (const std::exception& e) {
        spdlog::error("[CandleStorage] Error importing candles for stock {}: {}", stock, e.what());
        return candles;  // Return empty or partial result
    }
}

orchestrator::common::Candle CandleStorage::candleParser(const bsoncxx::document::view& doc) {
    orchestrator::common::Candle candle;
    
    try {
        // Extract fields from BSON document
        auto dt_elem = doc["DT"];
        auto open_elem = doc["Open"];
        auto high_elem = doc["High"];
        auto low_elem = doc["Low"];
        auto close_elem = doc["Close"];
        auto volume_elem = doc["Volume"];
        
        if (dt_elem.type() == bsoncxx::type::k_date) {
            // BSON datetime stores milliseconds, convert to seconds
            candle.DT = dt_elem.get_date().to_int64() / 1000;
        } else if (dt_elem.type() == bsoncxx::type::k_int64) {
            // Fallback for legacy data stored as int64
            candle.DT = dt_elem.get_int64().value;
        }
        
        if (open_elem && open_elem.type() == bsoncxx::type::k_double) {
            candle.Open = static_cast<float>(open_elem.get_double().value);
        } else if (open_elem && open_elem.type() == bsoncxx::type::k_int32) {
            candle.Open = static_cast<float>(open_elem.get_int32().value);
        }
        
        if (high_elem && high_elem.type() == bsoncxx::type::k_double) {
            candle.High = static_cast<float>(high_elem.get_double().value);
        } else if (high_elem && high_elem.type() == bsoncxx::type::k_int32) {
            candle.High = static_cast<float>(high_elem.get_int32().value);
        }
        
        if (low_elem && low_elem.type() == bsoncxx::type::k_double) {
            candle.Low = static_cast<float>(low_elem.get_double().value);
        } else if (low_elem && low_elem.type() == bsoncxx::type::k_int32) {
            candle.Low = static_cast<float>(low_elem.get_int32().value);
        }
        
        if (close_elem && close_elem.type() == bsoncxx::type::k_double) {
            candle.Close = static_cast<float>(close_elem.get_double().value);
        } else if (close_elem && close_elem.type() == bsoncxx::type::k_int32) {
            candle.Close = static_cast<float>(close_elem.get_int32().value);
        }
        
        if (volume_elem.type() == bsoncxx::type::k_int64) {
            candle.Volume = volume_elem.get_int64().value;
        } else if (volume_elem.type() == bsoncxx::type::k_int32) {
            candle.Volume = static_cast<int64_t>(volume_elem.get_int32().value);
        }
    } catch (const std::exception& e) {
        spdlog::warn("[CandleStorage] Error parsing candle document: {}", e.what());
    }
    
    return candle;
}

} // namespace orchestrator::ingestor::storage

