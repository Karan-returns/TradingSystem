#include "MarketWatchDownloader.h"
#include "Logger.h"
#include <curl/curl.h>
#include <fstream>
#include <cstdio>

namespace orchestrator::common {

// Curl write callback to save data to file
static size_t WriteCallback(void* contents, size_t size, size_t nmemb, void* userp) {
    std::ofstream* file = static_cast<std::ofstream*>(userp);
    size_t totalSize = size * nmemb;
    file->write(static_cast<char*>(contents), totalSize);
    return totalSize;
}

bool downloadMarketWatchCSV(const std::string& filename) {
    auto logger = Logger::get("MarketWatchDownloader");
    
    CURL* curl;
    CURLcode res;
    
    curl = curl_easy_init();
    if (!curl) {
        logger->error("Failed to initialize CURL");
        return false;
    }
    
    // Remove existing file if it exists
    std::ifstream checkFile(filename);
    if (checkFile.good()) {
        checkFile.close();
        std::remove(filename.c_str());
    }
    
    // Open file for writing
    std::ofstream file(filename, std::ios::binary);
    if (!file.is_open()) {
        logger->error("Failed to open file for writing: {}", filename);
        curl_easy_cleanup(curl);
        return false;
    }
    
    // Set CURL options
    curl_easy_setopt(curl, CURLOPT_URL, "https://orca-api.enrichmoney.in/market-watch-api/v1/download/csv");
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &file);
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    
    // Perform the request
    res = curl_easy_perform(curl);
    
    file.close();
    
    // Check HTTP response code
    long responseCode;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &responseCode);
    
    curl_easy_cleanup(curl);
    
    if (res != CURLE_OK) {
        logger->error("curl_easy_perform() failed: {}", curl_easy_strerror(res));
        std::remove(filename.c_str());
        return false;
    }
    
    if (responseCode != 200) {
        logger->error("Failed to download CSV. HTTP Status Code: {}", responseCode);
        std::remove(filename.c_str());
        return false;
    }
    
    logger->info("Successfully downloaded CSV file: {}", filename);
    return true;
}

} // namespace orchestrator::common

