#include "MarketWatchParser.h"
#include "Logger.h"
#include <fstream>
#include <sstream>
#include <algorithm>

namespace orchestrator::common {

// Helper function to split a CSV line into fields
static std::vector<std::string> splitCSVLine(const std::string& line) {
    std::vector<std::string> fields;
    std::stringstream ss(line);
    std::string field;
    bool inQuotes = false;
    
    while (ss.good()) {
        char c = ss.get();
        if (c == '"') {
            inQuotes = !inQuotes;
        } else if (c == ',' && !inQuotes) {
            fields.push_back(field);
            field.clear();
        } else if (c != '\r' && c != '\n') {
            field += c;
        }
    }
    if (!field.empty() || line.back() == ',') {
        fields.push_back(field);
    }
    return fields;
}

// Helper function to trim whitespace
static std::string trim(const std::string& str) {
    size_t first = str.find_first_not_of(" \t\n\r");
    if (first == std::string::npos) return "";
    size_t last = str.find_last_not_of(" \t\n\r");
    return str.substr(first, (last - first + 1));
}

std::vector<std::pair<std::string, std::string>> parseMarketWatchCSV(const std::string& filename) {
    auto logger = Logger::get("MarketWatchParser");
    std::vector<std::pair<std::string, std::string>> result;
    
    std::ifstream file(filename);
    if (!file.is_open()) {
        logger->error("Failed to open CSV file: {}", filename);
        return result;
    }
    
    std::string line;
    if (!std::getline(file, line)) {
        logger->error("CSV file is empty or cannot read header");
        return result;
    }
    
    // Parse header to find column indices
    std::vector<std::string> headers = splitCSVLine(line);
    int exchangeIdx = -1, tokenIdIdx = -1, isinNumberIdx = -1, tickerIdx = -1;
    
    for (size_t i = 0; i < headers.size(); ++i) {
        std::string header = trim(headers[i]);
        if (header == "exchange") exchangeIdx = i;
        else if (header == "tokenId") tokenIdIdx = i;
        else if (header == "isinNumber") isinNumberIdx = i;
        else if (header == "ticker") tickerIdx = i;
    }
    
    // Check if all required columns exist
    if (exchangeIdx == -1 || tokenIdIdx == -1 || isinNumberIdx == -1 || tickerIdx == -1) {
        logger->error("Required columns not found in CSV. Found columns: ");
        for (const auto& h : headers) {
            logger->error("  - {}", h);
        }
        return result;
    }
    
    // Process data rows
    while (std::getline(file, line)) {
        if (line.empty()) continue;
        
        std::vector<std::string> fields = splitCSVLine(line);
        
        // Ensure we have enough fields
        int maxIdx = std::max({exchangeIdx, tokenIdIdx, isinNumberIdx, tickerIdx});
        if (static_cast<int>(fields.size()) <= maxIdx) {
            continue; // Skip malformed rows
        }
        
        std::string exchange = trim(fields[exchangeIdx]);
        std::string tokenId = trim(fields[tokenIdIdx]);
        std::string isinNumber = trim(fields[isinNumberIdx]);
        std::string ticker = trim(fields[tickerIdx]);
        
        // Filter: isinNumber not empty AND exchange is "NSE" or "BSE"
        if (!isinNumber.empty() && (exchange == "NSE" || exchange == "BSE")) {
            // Create com = exchange|tokenId
            std::string com = exchange + "|" + tokenId;
            result.emplace_back(com, ticker);
        }
    }
    
    file.close();
    return result;
}

} // namespace orchestrator::common

