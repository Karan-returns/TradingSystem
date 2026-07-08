#include "../src/strategy/StrategyBuilder.h"
#include "../src/common/WorkerPool.h"
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <mutex>
#include <thread>
#include <vector>

using namespace orchestrator::strategy;
using namespace orchestrator::interfaces;
using json = nlohmann::json;

namespace {

void printResult(const std::string& name, bool passed) {
    std::cout << (passed ? "✅ " : "❌ ") << name << '\n';
}

class ThresholdStrategy : public IStrategy {
public:
    explicit ThresholdStrategy(std::string name, double threshold, std::atomic<int>& signalCount)
        : name_(std::move(name)), threshold_(threshold), signalCount_(signalCount) {}

    std::string name() const override { return name_; }

    void onMarketData(const json& tick) override {
        processedTicks_.fetch_add(1);
        const double ltp = tick.value("ltp", 0.0);
        if (ltp >= threshold_) {
            signalCount_.fetch_add(1);
        }
    }

    void onCandle(const json& candle) override {
        processedCandles_.fetch_add(1);
        (void)candle;
    }

    int processedTicks() const { return processedTicks_.load(); }
    int processedCandles() const { return processedCandles_.load(); }

private:
    std::string name_;
    double threshold_;
    std::atomic<int>& signalCount_;
    std::atomic<int> processedTicks_{0};
    std::atomic<int> processedCandles_{0};
};

void testWorkerPoolParallelExecution() {
    auto pool = std::make_shared<common::WorkerPool>(4);
    std::atomic<int> counter{0};
    std::mutex mutex;
    std::vector<std::future<void>> futures;

    for (int i = 0; i < 20; ++i) {
        futures.push_back(pool->submitWithFuture([&counter, &mutex]() {
            std::lock_guard<std::mutex> lock(mutex);
            counter.fetch_add(1);
        }));
    }

    for (auto& future : futures) {
        future.wait();
    }

    pool->stop();
    printResult("WorkerPool parallel execution", counter.load() == 20);
}

void testStrategyBuilderDispatchesTicks() {
    auto pool = std::make_shared<common::WorkerPool>(2);
    StrategyBuilder builder(pool, 1000);

    std::atomic<int> buySignals{0};
    auto strategy = std::make_shared<ThresholdStrategy>("momentum", 1500.0, buySignals);
    builder.registerStrategy(strategy);
    builder.start();

    for (int i = 0; i < 10; ++i) {
        json tick;
        tick["symbol"] = "RELIANCE";
        tick["ltp"] = 1400.0 + (i * 20.0);
        builder.onMarketData(tick);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    builder.stop();
    pool->stop();

    const bool passed = strategy->processedTicks() == 10 && buySignals.load() >= 1;
    printResult("StrategyBuilder dispatches ticks to strategies", passed);
    if (!passed) {
        std::cout << "  processedTicks=" << strategy->processedTicks()
                  << " buySignals=" << buySignals.load() << '\n';
    }
}

void testStrategyBuilderMultipleStrategies() {
    auto pool = std::make_shared<common::WorkerPool>(3);
    StrategyBuilder builder(pool, 1000);

    std::atomic<int> signalsA{0};
    std::atomic<int> signalsB{0};
    auto strategyA = std::make_shared<ThresholdStrategy>("alpha", 100.0, signalsA);
    auto strategyB = std::make_shared<ThresholdStrategy>("beta", 200.0, signalsB);

    builder.registerStrategy(strategyA);
    builder.registerStrategy(strategyB);
    builder.start();

    json tick;
    tick["symbol"] = "TCS";
    tick["ltp"] = 250.0;
    builder.onMarketData(tick);

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    builder.stop();
    pool->stop();

    const bool passed = strategyA->processedTicks() == 1 && strategyB->processedTicks() == 1;
    printResult("StrategyBuilder runs multiple strategies", passed);
}

void testStrategyBuilderCandleEvents() {
    auto pool = std::make_shared<common::WorkerPool>(2);
    StrategyBuilder builder(pool, 1000);

    std::atomic<int> signals{0};
    auto strategy = std::make_shared<ThresholdStrategy>("candle-test", 99999.0, signals);
    builder.registerStrategy(strategy);
    builder.start();

    json candle;
    candle["symbol"] = "INFY";
    candle["close"] = 1800.0;
    builder.onCandle(candle);

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    builder.stop();
    pool->stop();

    printResult("StrategyBuilder dispatches candle events", strategy->processedCandles() == 1);
}

} // namespace

int main() {
    std::cout << "========================================\n";
    std::cout << "  StrategyBuilder / WorkerPool Tests\n";
    std::cout << "========================================\n\n";

    testWorkerPoolParallelExecution();
    testStrategyBuilderDispatchesTicks();
    testStrategyBuilderMultipleStrategies();
    testStrategyBuilderCandleEvents();

    std::cout << "\nDone.\n";
    return 0;
}
