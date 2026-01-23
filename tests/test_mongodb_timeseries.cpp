#include "../src/common/MongoDBTimeSeries.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <iomanip>
#include <ctime>
#include <sstream>
#include <chrono>
#include <thread>

using namespace common;
using json = nlohmann::json;

// Helper function to get current timestamp in ISO format
std::string getCurrentTimestampISO() {
    auto now = std::chrono::system_clock::now();
    auto time_t = std::chrono::system_clock::to_time_t(now);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

// Helper function to get timestamp N minutes ago in ISO format
std::string getTimestampMinutesAgo(int minutes) {
    auto now = std::chrono::system_clock::now();
    auto then = now - std::chrono::minutes(minutes);
    auto time_t = std::chrono::system_clock::to_time_t(then);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

// Helper function to get timestamp N minutes in future in ISO format
std::string getTimestampMinutesFuture(int minutes) {
    auto now = std::chrono::system_clock::now();
    auto then = now + std::chrono::minutes(minutes);
    auto time_t = std::chrono::system_clock::to_time_t(then);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

void printJsonPretty(const json& j, const std::string& title = "") {
    if (!title.empty()) {
        std::cout << "\n" << title << ":\n";
        std::cout << std::string(title.length() + 1, '=') << "\n";
    }
    std::cout << j.dump(2) << "\n";
}

void printTestHeader(const std::string& testName) {
    std::cout << "\n" << std::string(60, '=') << "\n";
    std::cout << "Test: " << testName << "\n";
    std::cout << std::string(60, '=') << "\n";
}

int main() {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    std::cout << "=== Testing MongoDB TimeSeries Manager ===\n\n";

    // MongoDB connection parameters
    const std::string connectionUri = "mongodb://localhost:27017";
    const std::string databaseName = "trading_test";
    const std::string collectionName = "market_data_test";

    // Step 1: Initialize MongoDB TimeSeries Manager
    printTestHeader("Step 1: Initialize MongoDB Connection");
    std::cout << "Connection URI: " << connectionUri << "\n";
    std::cout << "Database: " << databaseName << "\n";
    std::cout << "Collection: " << collectionName << "\n\n";

    MongoDBTimeSeries mongo(connectionUri, databaseName);

    if (!mongo.isConnected()) {
        std::cerr << "❌ Failed to connect to MongoDB!\n";
        std::cerr << "   Please ensure MongoDB is running on localhost:27017\n";
        std::cerr << "   You can start MongoDB with: mongod\n";
        return 1;
    }

    std::cout << "✅ Successfully connected to MongoDB\n\n";

    // Step 2: Create TimeSeries Collection
    printTestHeader("Step 2: Create TimeSeries Collection");
    std::cout << "Creating TimeSeries collection with:\n";
    std::cout << "  - timeField: timestamp\n";
    std::cout << "  - metaField: symbol\n";
    std::cout << "  - granularity: seconds\n\n";

    if (!mongo.createTimeSeriesCollection(collectionName, "timestamp", "symbol", "seconds")) {
        std::cerr << "⚠️ Failed to create TimeSeries collection (may already exist)\n";
        std::cout << "   Continuing with existing collection...\n\n";
    } else {
        std::cout << "✅ TimeSeries collection created successfully\n\n";
    }

    // Step 3: Insert Single Document
    printTestHeader("Step 3: Insert Single Document");
    json singleDoc = {
        {"timestamp", getCurrentTimestampISO()},
        {"symbol", "NIFTY"},
        {"price", 19500.50},
        {"volume", 1000000},
        {"open", 19450.00},
        {"high", 19520.00},
        {"low", 19430.00},
        {"close", 19500.50}
    };

    printJsonPretty(singleDoc, "Document to insert");
    std::cout << "\n";

    if (mongo.insertDocument(collectionName, singleDoc)) {
        std::cout << "✅ Document inserted successfully\n\n";
    } else {
        std::cerr << "❌ Failed to insert document\n\n";
        return 1;
    }

    // Step 4: Insert Multiple Documents (Batch)
    printTestHeader("Step 4: Insert Multiple Documents (Batch)");
    std::vector<json> batchDocs;
    
    // Generate 10 sample documents with different timestamps
    for (int i = 0; i < 10; ++i) {
        json doc = {
            {"timestamp", getTimestampMinutesAgo(10 - i)},  // Spread over 10 minutes
            {"symbol", (i % 2 == 0) ? "NIFTY" : "BANKNIFTY"},
            {"price", 19500.50 + (i * 10.5)},
            {"volume", 1000000 + (i * 50000)},
            {"open", 19450.00 + (i * 10.0)},
            {"high", 19520.00 + (i * 10.0)},
            {"low", 19430.00 + (i * 10.0)},
            {"close", 19500.50 + (i * 10.5)}
        };
        batchDocs.push_back(doc);
    }

    std::cout << "Inserting " << batchDocs.size() << " documents...\n";
    size_t insertedCount = mongo.insertDocuments(collectionName, batchDocs);
    
    if (insertedCount > 0) {
        std::cout << "✅ Successfully inserted " << insertedCount << " documents\n\n";
    } else {
        std::cerr << "❌ Failed to insert documents\n\n";
        return 1;
    }

    // Step 5: Query All Documents
    printTestHeader("Step 5: Query All Documents");
    auto allDocs = mongo.queryDocuments(collectionName, {}, 0, -1);
    std::cout << "Retrieved " << allDocs.size() << " documents\n";
    
    if (!allDocs.empty()) {
        std::cout << "Sample document:\n";
        printJsonPretty(allDocs[0], "");
        std::cout << "\n✅ Query successful\n\n";
    } else {
        std::cerr << "⚠️ No documents found\n\n";
    }

    // Step 6: Query by Filter (Symbol)
    printTestHeader("Step 6: Query by Symbol Filter");
    json symbolFilter = {{"symbol", "NIFTY"}};
    auto niftyDocs = mongo.queryDocuments(collectionName, symbolFilter, 5, -1);
    
    std::cout << "Filter: symbol = NIFTY\n";
    std::cout << "Retrieved " << niftyDocs.size() << " documents\n";
    
    if (!niftyDocs.empty()) {
        std::cout << "Sample NIFTY document:\n";
        printJsonPretty(niftyDocs[0], "");
        std::cout << "\n✅ Filter query successful\n\n";
    } else {
        std::cerr << "⚠️ No NIFTY documents found\n\n";
    }

    // Step 7: Query by Time Range
    printTestHeader("Step 7: Query by Time Range");
    std::string startTime = getTimestampMinutesAgo(15);
    std::string endTime = getTimestampMinutesFuture(5);
    
    std::cout << "Time Range:\n";
    std::cout << "  Start: " << startTime << "\n";
    std::cout << "  End: " << endTime << "\n\n";

    auto timeRangeDocs = mongo.queryByTimeRange(
        collectionName,
        startTime,
        endTime,
        {},  // No additional filter
        10,  // Limit to 10 documents
        1    // Ascending order (oldest first)
    );

    std::cout << "Retrieved " << timeRangeDocs.size() << " documents in time range\n";
    
    if (!timeRangeDocs.empty()) {
        std::cout << "First document in range:\n";
        printJsonPretty(timeRangeDocs[0], "");
        std::cout << "\n✅ Time range query successful\n\n";
    } else {
        std::cerr << "⚠️ No documents found in time range\n\n";
    }

    // Step 8: Query by Time Range with Additional Filter
    printTestHeader("Step 8: Query by Time Range + Symbol Filter");
    json additionalFilter = {{"symbol", "BANKNIFTY"}};
    
    auto filteredTimeRangeDocs = mongo.queryByTimeRange(
        collectionName,
        startTime,
        endTime,
        additionalFilter,
        5,
        1
    );

    std::cout << "Filter: symbol = BANKNIFTY\n";
    std::cout << "Retrieved " << filteredTimeRangeDocs.size() << " BANKNIFTY documents in time range\n";
    
    if (!filteredTimeRangeDocs.empty()) {
        std::cout << "Sample BANKNIFTY document:\n";
        printJsonPretty(filteredTimeRangeDocs[0], "");
        std::cout << "\n✅ Filtered time range query successful\n\n";
    } else {
        std::cerr << "⚠️ No BANKNIFTY documents found in time range\n\n";
    }

    // Step 9: Get Latest Documents
    printTestHeader("Step 9: Get Latest Documents");
    auto latestDocs = mongo.getLatestDocuments(collectionName, {}, 3);
    
    std::cout << "Retrieved " << latestDocs.size() << " latest documents\n";
    
    if (!latestDocs.empty()) {
        std::cout << "Latest document:\n";
        printJsonPretty(latestDocs[0], "");
        std::cout << "\n✅ Latest documents query successful\n\n";
    } else {
        std::cerr << "⚠️ No documents found\n\n";
    }

    // Step 10: Get Latest Documents with Filter
    printTestHeader("Step 10: Get Latest Documents by Symbol");
    json latestFilter = {{"symbol", "NIFTY"}};
    auto latestNiftyDocs = mongo.getLatestDocuments(collectionName, latestFilter, 2);
    
    std::cout << "Filter: symbol = NIFTY\n";
    std::cout << "Retrieved " << latestNiftyDocs.size() << " latest NIFTY documents\n";
    
    if (!latestNiftyDocs.empty()) {
        std::cout << "Latest NIFTY document:\n";
        printJsonPretty(latestNiftyDocs[0], "");
        std::cout << "\n✅ Latest filtered documents query successful\n\n";
    } else {
        std::cerr << "⚠️ No NIFTY documents found\n\n";
    }

    // Step 11: Connection Health Check
    printTestHeader("Step 11: Connection Health Check");
    if (mongo.isConnected()) {
        std::cout << "✅ MongoDB connection is healthy\n\n";
    } else {
        std::cerr << "❌ MongoDB connection is not healthy\n\n";
    }

    // Summary
    std::cout << "\n" << std::string(60, '=') << "\n";
    std::cout << "Test Summary\n";
    std::cout << std::string(60, '=') << "\n";
    std::cout << "✅ All tests completed!\n";
    std::cout << "\nNote: Test collection '" << collectionName << "' was created in database '" << databaseName << "'\n";
    std::cout << "You can clean it up manually if needed:\n";
    std::cout << "  mongosh " << databaseName << " --eval \"db." << collectionName << ".drop()\"\n";
    std::cout << "\n";

    return 0;
}

