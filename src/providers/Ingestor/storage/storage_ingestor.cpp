#include "storage_ingestor.h"
#include <spdlog/spdlog.h>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <sstream>
#include <set>
#include <algorithm>
#include <thread>

namespace orchestrator::ingestor::storage {

using json = nlohmann::json;

StorageIngestor::StorageIngestor(
    std::shared_ptr<orchestrator::interfaces::IHistoricData> historicProvider,
    std::shared_ptr<common::MongoDBTimeSeries> mongoStorage,
    const std::string& collectionName,
    const std::string& interval,
    const std::string& period)
    : historicProvider_(historicProvider),
      mongoStorage_(mongoStorage),
      collectionName_(collectionName),
      interval_(interval),
      period_(period) {
    
    if (!historicProvider_) {
        spdlog::error("[StorageIngestor] Historic provider is null");
    }
    if (!mongoStorage_) {
        spdlog::error("[StorageIngestor] MongoDB storage is null");
    }
    if (!mongoStorage_ || !mongoStorage_->isConnected()) {
        spdlog::warn("[StorageIngestor] MongoDB is not connected");
    }
}

std::string StorageIngestor::getCurrentTimestampISO() const {
    auto now = std::chrono::system_clock::now();
    auto time_t = std::chrono::system_clock::to_time_t(now);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

std::string StorageIngestor::getTimestampDaysAgo(int days) const {
    auto now = std::chrono::system_clock::now();
    auto then = now - std::chrono::hours(24 * days);
    auto time_t = std::chrono::system_clock::to_time_t(then);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

std::string StorageIngestor::normalizeTimestamp(const nlohmann::json& timestampField) const {
    if (timestampField.is_string()) {
        std::string ts = timestampField.get<std::string>();
        // If already in ISO format, return as is
        if (ts.find('T') != std::string::npos) {
            return ts;
        }
        // Try to parse other formats if needed
        return ts;
    } else if (timestampField.is_number()) {
        // Unix timestamp in seconds or milliseconds
        int64_t ts = timestampField.get<int64_t>();
        // Assume seconds if less than year 2000 in milliseconds
        if (ts < 946684800000) {
            ts *= 1000; // Convert seconds to milliseconds
        }
        auto timePoint = std::chrono::system_clock::time_point(std::chrono::milliseconds(ts));
        auto time_t = std::chrono::system_clock::to_time_t(timePoint);
        auto tm = *std::gmtime(&time_t);
        std::ostringstream oss;
        oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
        return oss.str();
    }
    return "";
}

std::string StorageIngestor::getLatestTimestamp(const std::string& symbol) {
    if (!mongoStorage_ || !mongoStorage_->isConnected()) {
        return "";
    }
    
    try {
        json filter = {{"symbol", symbol}};
        auto latestDocs = mongoStorage_->getLatestDocuments(collectionName_, filter, 1);
        
        if (!latestDocs.empty() && latestDocs[0].contains("timestamp")) {
            return normalizeTimestamp(latestDocs[0]["timestamp"]);
        }
    } catch (const std::exception& e) {
        spdlog::warn("[StorageIngestor] Failed to get latest timestamp for {}: {}", symbol, e.what());
    }
    
    return "";
}

std::vector<nlohmann::json> StorageIngestor::transformDataForMongo(
    const nlohmann::json& apiData,
    const std::string& symbol,
    const std::string& exchange) {
    
    std::vector<nlohmann::json> documents;
    
    if (!apiData.is_array()) {
        spdlog::warn("[StorageIngestor] API data is not an array for symbol {}", symbol);
        return documents;
    }
    
    for (const auto& item : apiData) {
        if (!item.is_object()) {
            continue;
        }
        
        json doc;
        doc["symbol"] = symbol;
        doc["exchange"] = exchange;
        
        // Extract timestamp - try common field names
        std::string timestamp;
        if (item.contains("time") || item.contains("Time")) {
            timestamp = normalizeTimestamp(item.value("time", item.value("Time", json())));
        } else if (item.contains("timestamp") || item.contains("Timestamp")) {
            timestamp = normalizeTimestamp(item.value("timestamp", item.value("Timestamp", json())));
        } else if (item.contains("date") || item.contains("Date")) {
            timestamp = normalizeTimestamp(item.value("date", item.value("Date", json())));
        } else if (item.contains("datetime") || item.contains("DateTime")) {
            timestamp = normalizeTimestamp(item.value("datetime", item.value("DateTime", json())));
        }
        
        if (timestamp.empty()) {
            spdlog::warn("[StorageIngestor] No timestamp found in record for symbol {}", symbol);
            continue;
        }
        
        doc["timestamp"] = timestamp;
        
        // Copy other fields (price, volume, open, high, low, close, etc.)
        for (auto& [key, value] : item.items()) {
            std::string keyLower = key;
            std::transform(keyLower.begin(), keyLower.end(), keyLower.begin(), ::tolower);
            
            // Skip timestamp fields we already handled
            if (keyLower == "time" || keyLower == "timestamp" || keyLower == "date" || 
                keyLower == "datetime" || keyLower == "symbol" || keyLower == "exchange") {
                continue;
            }
            
            doc[key] = value;
        }
        
        documents.push_back(doc);
    }
    
    return documents;
}

std::vector<nlohmann::json> StorageIngestor::filterExistingDocuments(
    const std::vector<nlohmann::json>& documents,
    const std::string& symbol) {
    
    if (!mongoStorage_ || !mongoStorage_->isConnected()) {
        return documents; // If MongoDB not available, return all (will fail on insert)
    }
    
    std::vector<nlohmann::json> newDocuments;
    
    // Get existing timestamps for this symbol to avoid duplicates
    try {
        json filter = {{"symbol", symbol}};
        auto existingDocs = mongoStorage_->queryDocuments(collectionName_, filter, 0, -1);
        
        // Create a set of existing timestamps for fast lookup
        std::set<std::string> existingTimestamps;
        for (const auto& existingDoc : existingDocs) {
            if (existingDoc.contains("timestamp")) {
                std::string ts = normalizeTimestamp(existingDoc["timestamp"]);
                if (!ts.empty()) {
                    existingTimestamps.insert(ts);
                }
            }
        }
        
        // Filter out documents that already exist
        for (const auto& doc : documents) {
            if (doc.contains("timestamp")) {
                std::string ts = normalizeTimestamp(doc["timestamp"]);
                if (existingTimestamps.find(ts) == existingTimestamps.end()) {
                    newDocuments.push_back(doc);
                }
            } else {
                // If no timestamp, include it (shouldn't happen, but be safe)
                newDocuments.push_back(doc);
            }
        }
        
        if (documents.size() != newDocuments.size()) {
            spdlog::info("[StorageIngestor] Filtered {} existing documents for symbol {}, {} new documents to insert",
                        documents.size() - newDocuments.size(), symbol, newDocuments.size());
        }
    } catch (const std::exception& e) {
        spdlog::warn("[StorageIngestor] Failed to filter existing documents for {}: {}, inserting all", 
                    symbol, e.what());
        return documents; // On error, try to insert all
    }
    
    return newDocuments;
}

size_t StorageIngestor::processSymbol(
    const std::string& symbol,
    const std::string& exchange,
    const std::string& startDate,
    const std::string& endDate,
    const std::string& interval,
    const std::string& period) {
    
    if (!historicProvider_) {
        spdlog::error("[StorageIngestor] Cannot process {}: historic provider is null", symbol);
        return 0;
    }
    
    // Use provided interval/period or fall back to constructor defaults
    std::string useInterval = interval.empty() ? interval_ : interval;
    std::string usePeriod = period.empty() ? period_ : period;
    
    spdlog::info("[StorageIngestor] Fetching data for {} from {} to {} (interval: {}, period: {})", 
                symbol, startDate, endDate, useInterval, usePeriod);
    
    // Fetch data from historic provider
    json apiData = historicProvider_->getHistoricData(
        symbol,
        useInterval,
        startDate,
        endDate,
        exchange,
        usePeriod
    );
    
    if (apiData.empty()) {
        spdlog::warn("[StorageIngestor] No data received for symbol {}", symbol);
        return 0;
    }
    
    // Check for API errors
    if (apiData.contains("message") || apiData.contains("error")) {
        spdlog::error("[StorageIngestor] API error for symbol {}: {}", 
                     symbol, apiData.dump());
        return 0;
    }
    
    // Transform data to MongoDB format
    auto documents = transformDataForMongo(apiData, symbol, exchange);
    
    if (documents.empty()) {
        spdlog::warn("[StorageIngestor] No valid documents after transformation for symbol {}", symbol);
        return 0;
    }
    
    // Filter out existing documents
    auto newDocuments = filterExistingDocuments(documents, symbol);
    
    if (newDocuments.empty()) {
        spdlog::info("[StorageIngestor] No new documents to insert for symbol {}", symbol);
        return 0;
    }
    
    // Insert in batches to avoid overwhelming MongoDB
    size_t totalInserted = 0;
    for (size_t i = 0; i < newDocuments.size(); i += BATCH_SIZE) {
        size_t endIdx = std::min(i + BATCH_SIZE, newDocuments.size());
        std::vector<nlohmann::json> batch(
            newDocuments.begin() + i,
            newDocuments.begin() + endIdx
        );
        
        size_t inserted = mongoStorage_->insertDocuments(collectionName_, batch);
        totalInserted += inserted;
        
        spdlog::debug("[StorageIngestor] Inserted batch {}/{} for symbol {}: {} documents", 
                     (i / BATCH_SIZE) + 1, 
                     (newDocuments.size() + BATCH_SIZE - 1) / BATCH_SIZE,
                     symbol, inserted);
        
        // Small delay between batches to avoid overwhelming MongoDB
        if (i + BATCH_SIZE < newDocuments.size()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }
    
    spdlog::info("[StorageIngestor] Successfully inserted {} documents for symbol {}", 
                totalInserted, symbol);
    
    return totalInserted;
}

nlohmann::json StorageIngestor::fetchAndStoreIncremental(
    const std::vector<std::string>& symbols,
    const std::string& exchange,
    int daysBack,
    const std::string& interval,
    const std::string& period) {
    
    // Use provided interval/period or fall back to constructor defaults
    std::string useInterval = interval.empty() ? interval_ : interval;
    std::string usePeriod = period.empty() ? period_ : period;
    
    json stats = {
        {"total_symbols", symbols.size()},
        {"exchange", exchange},
        {"days_back", daysBack},
        {"interval", useInterval},
        {"period", usePeriod},
        {"symbols_processed", 0},
        {"symbols_failed", 0},
        {"total_documents_inserted", 0},
        {"symbol_details", json::array()}
    };
    
    if (!mongoStorage_ || !mongoStorage_->isConnected()) {
        spdlog::error("[StorageIngestor] Cannot proceed: MongoDB is not connected");
        stats["error"] = "MongoDB not connected";
        return stats;
    }
    
    if (!historicProvider_) {
        spdlog::error("[StorageIngestor] Cannot proceed: Historic provider is null");
        stats["error"] = "Historic provider is null";
        return stats;
    }
    
    std::string endDate = getCurrentTimestampISO();
    std::string defaultStartDate = getTimestampDaysAgo(daysBack);
    
    spdlog::info("[StorageIngestor] Starting incremental fetch for {} symbols, {} days back", 
                symbols.size(), daysBack);
    
    for (const auto& symbol : symbols) {
        json symbolStats = {
            {"symbol", symbol},
            {"documents_inserted", 0},
            {"status", "processing"}
        };
        
        try {
            // Get latest timestamp for this symbol
            std::string latestTimestamp = getLatestTimestamp(symbol);
            
            std::string startDate;
            if (latestTimestamp.empty()) {
                // No existing data, fetch from daysBack
                startDate = defaultStartDate;
                spdlog::info("[StorageIngestor] No existing data for {}, fetching from {} days ago", 
                            symbol, daysBack);
            } else {
                // Start from the day after latest timestamp
                // Parse latest timestamp and add 1 day
                // For simplicity, we'll use the latest timestamp as start
                // (API should handle deduplication, but we also filter)
                startDate = latestTimestamp;
                spdlog::info("[StorageIngestor] Existing data found for {}, latest: {}, fetching from there", 
                            symbol, latestTimestamp);
            }
            
            // Process the symbol
            size_t inserted = processSymbol(symbol, exchange, startDate, endDate, useInterval, usePeriod);
            
            symbolStats["documents_inserted"] = inserted;
            symbolStats["status"] = "success";
            stats["total_documents_inserted"] = stats["total_documents_inserted"].get<size_t>() + inserted;
            stats["symbols_processed"] = stats["symbols_processed"].get<int>() + 1;
            
        } catch (const std::exception& e) {
            spdlog::error("[StorageIngestor] Error processing symbol {}: {}", symbol, e.what());
            symbolStats["status"] = "failed";
            symbolStats["error"] = e.what();
            stats["symbols_failed"] = stats["symbols_failed"].get<int>() + 1;
        }
        
        stats["symbol_details"].push_back(symbolStats);
    }
    
    spdlog::info("[StorageIngestor] Completed incremental fetch: {} symbols processed, {} failed, {} total documents inserted",
                stats["symbols_processed"].get<int>(),
                stats["symbols_failed"].get<int>(),
                stats["total_documents_inserted"].get<size_t>());
    
    return stats;
}

} // namespace orchestrator::ingestor::storage

