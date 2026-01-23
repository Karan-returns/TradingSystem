#include "Cron.h"
#include <algorithm>
#include <chrono>

namespace common {

Cron::Cron() : running_(false), nextTaskId_(1) {
}

Cron::~Cron() {
    stop();
}

Cron& Cron::getInstance() {
    static Cron instance;
    return instance;
}

void Cron::start() {
    std::lock_guard<std::mutex> lock(startStopMutex_);
    
    // Atomically check and set running flag
    bool wasRunning = running_.exchange(true);
    if (wasRunning) {
        return; // Already running
    }

    schedulerThread_ = std::thread(&Cron::schedulerLoop, this);
}

void Cron::stop() {
    std::lock_guard<std::mutex> lock(startStopMutex_);
    
    if (!running_.exchange(false)) {
        return; // Already stopped
    }

    condition_.notify_all();

    if (schedulerThread_.joinable()) {
        schedulerThread_.join();
    }

    // Cancel all remaining tasks
    std::lock_guard<std::mutex> taskLock(tasksMutex_);
    for (auto& task : tasks_) {
        task->cancelled = true;
    }
    tasks_.clear();
}

bool Cron::isRunning() {
    return getInstance().running_.load();
}

void Cron::shutdown() {
    getInstance().stop();
}

Cron::TaskId Cron::getNextTaskId() {
    return getInstance().nextTaskId_.fetch_add(1);
}

Cron::TaskId Cron::scheduleEverySeconds(size_t intervalSeconds, TaskFunction task, bool immediate) {
    auto& instance = getInstance();
    
    // Auto-start if not running (thread-safe)
    instance.start();

    std::lock_guard<std::mutex> lock(instance.tasksMutex_);
    
    TaskId id = instance.getNextTaskId();
    auto scheduledTask = std::make_unique<ScheduledTask>(
        id,
        std::move(task),
        std::chrono::seconds(intervalSeconds),
        true,
        immediate
    );

    instance.tasks_.push_back(std::move(scheduledTask));
    instance.condition_.notify_one();

    return id;
}

Cron::TaskId Cron::scheduleEveryMinutes(size_t intervalMinutes, TaskFunction task, bool immediate) {
    return scheduleEverySeconds(intervalMinutes * 60, std::move(task), immediate);
}

Cron::TaskId Cron::scheduleEveryHours(size_t intervalHours, TaskFunction task, bool immediate) {
    return scheduleEverySeconds(intervalHours * 3600, std::move(task), immediate);
}

Cron::TaskId Cron::scheduleOnce(size_t delaySeconds, TaskFunction task) {
    auto& instance = getInstance();
    
    // Auto-start if not running (thread-safe)
    instance.start();

    std::lock_guard<std::mutex> lock(instance.tasksMutex_);
    
    TaskId id = instance.getNextTaskId();
    auto scheduledTask = std::make_unique<ScheduledTask>(
        id,
        std::move(task),
        std::chrono::seconds(delaySeconds),
        false,
        false
    );

    instance.tasks_.push_back(std::move(scheduledTask));
    instance.condition_.notify_one();

    return id;
}

bool Cron::cancel(TaskId taskId) {
    auto& instance = getInstance();
    std::lock_guard<std::mutex> lock(instance.tasksMutex_);
    
    auto it = std::find_if(instance.tasks_.begin(), instance.tasks_.end(),
        [taskId](const std::unique_ptr<ScheduledTask>& task) {
            return task->id == taskId;
        });

    if (it != instance.tasks_.end()) {
        (*it)->cancelled = true;
        instance.tasks_.erase(it);
        instance.condition_.notify_one();
        return true;
    }

    return false;
}

void Cron::schedulerLoop() {
    while (running_.load()) {
        std::unique_lock<std::mutex> lock(tasksMutex_);

        if (tasks_.empty()) {
            // Wait until a task is added or we're stopped
            condition_.wait(lock, [this] {
                return !tasks_.empty() || !running_.load();
            });
            continue;
        }

        // Find the next task to execute
        auto now = std::chrono::steady_clock::now();
        auto nextExecution = std::chrono::steady_clock::time_point::max();
        
        for (const auto& task : tasks_) {
            if (!task->cancelled && task->nextExecution < nextExecution) {
                nextExecution = task->nextExecution;
            }
        }

        // Wait until next execution time or until a new task is added
        if (nextExecution != std::chrono::steady_clock::time_point::max()) {
            if (nextExecution > now) {
                condition_.wait_until(lock, nextExecution, [this] {
                    return !running_.load();
                });
            }
        } else {
            condition_.wait(lock, [this] {
                return !tasks_.empty() || !running_.load();
            });
            continue;
        }

        // Execute tasks that are due
        now = std::chrono::steady_clock::now();
        std::vector<std::unique_ptr<ScheduledTask>> tasksToExecute;
        
        for (auto it = tasks_.begin(); it != tasks_.end();) {
            auto& task = *it;
            if (task->cancelled) {
                it = tasks_.erase(it);
                continue;
            }

            if (task->nextExecution <= now) {
                tasksToExecute.push_back(std::move(task));
                it = tasks_.erase(it);
            } else {
                ++it;
            }
        }

        lock.unlock();

        // Execute tasks outside the lock
        for (auto& task : tasksToExecute) {
            if (!task->cancelled) {
                try {
                    task->task();
                } catch (...) {
                    // Swallow exceptions to prevent scheduler from crashing
                }

                // Reschedule if recurring
                if (task->recurring && !task->cancelled) {
                    lock.lock();
                    task->nextExecution = std::chrono::steady_clock::now() + task->interval;
                    tasks_.push_back(std::move(task));
                    lock.unlock();
                }
            }
        }
    }
}

} // namespace common

