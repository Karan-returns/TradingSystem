#pragma once

#include <memory>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>

namespace orchestrator::common {

class Logger {
public:
  static std::shared_ptr<spdlog::logger> get(const std::string &name) {
    auto logger = spdlog::get(name);
    if (!logger) {
      logger = spdlog::stdout_color_mt(name);
      logger->set_level(spdlog::level::info);
    }
    return logger;
  }
};

} // namespace orchestrator::common
