#pragma once

#include <functional>
#include <thread>
#include <atomic>
#include <chrono>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <memory>

namespace common {

/**
 * Cron Scheduler
 * Singleton scheduler that handles scheduling and execution of periodic tasks
 * All cron jobs run in a single shared thread regardless of where they are scheduled
 */
class Cron {
public:
    /**
     * Task ID type
     */
    using TaskId = size_t;

    /**
     * Task function type
     */
    using TaskFunction = std::function<void()>;

    /**
     * Schedule a task to run at a fixed interval
     * @param intervalSeconds Interval in seconds between executions
     * @param task Function to execute
     * @param immediate If true, task runs immediately; otherwise waits for first interval
     * @return Task ID that can be used to cancel the task
     */
    static TaskId scheduleEverySeconds(size_t intervalSeconds, TaskFunction task, bool immediate = false);

    /**
     * Schedule a task to run every N minutes
     * @param intervalMinutes Interval in minutes between executions
     * @param task Function to execute
     * @param immediate If true, task runs immediately; otherwise waits for first interval
     * @return Task ID that can be used to cancel the task
     */
    static TaskId scheduleEveryMinutes(size_t intervalMinutes, TaskFunction task, bool immediate = false);

    /**
     * Schedule a task to run every N hours
     * @param intervalHours Interval in hours between executions
     * @param task Function to execute
     * @param immediate If true, task runs immediately; otherwise waits for first interval
     * @return Task ID that can be used to cancel the task
     */
    static TaskId scheduleEveryHours(size_t intervalHours, TaskFunction task, bool immediate = false);

    /**
     * Schedule a task to run once after a delay
     * @param delaySeconds Delay in seconds before execution
     * @param task Function to execute
     * @return Task ID that can be used to cancel the task
     */
    static TaskId scheduleOnce(size_t delaySeconds, TaskFunction task);

    /**
     * Cancel a scheduled task
     * @param taskId Task ID returned from schedule methods
     * @return true if task was found and cancelled, false otherwise
     */
    static bool cancel(TaskId taskId);

    /**
     * Check if the scheduler is running
     * @return true if running, false otherwise
     */
    static bool isRunning();

    /**
     * Shutdown the cron scheduler (stops all tasks and background thread)
     * Should be called during application shutdown
     */
    static void shutdown();

private:
    struct ScheduledTask {
        TaskId id;
        TaskFunction task;
        std::chrono::steady_clock::time_point nextExecution;
        std::chrono::seconds interval;
        bool recurring;
        bool cancelled;

        ScheduledTask(TaskId id, TaskFunction task, std::chrono::seconds interval, bool recurring, bool immediate)
            : id(id), task(std::move(task)), interval(interval), recurring(recurring), cancelled(false) {
            auto now = std::chrono::steady_clock::now();
            if (immediate) {
                nextExecution = now;
            } else {
                nextExecution = now + interval;
            }
        }
    };

    /**
     * Get the singleton instance
     */
    static Cron& getInstance();

    /**
     * Constructor (private for singleton)
     */
    Cron();

    /**
     * Destructor
     */
    ~Cron();

    /**
     * Delete copy constructor and assignment operator
     */
    Cron(const Cron&) = delete;
    Cron& operator=(const Cron&) = delete;

    /**
     * Start the cron scheduler (starts the background thread)
     * Called automatically when first task is scheduled
     */
    void start();

    /**
     * Stop the cron scheduler (stops all tasks and background thread)
     */
    void stop();

    void schedulerLoop();
    TaskId getNextTaskId();

    std::atomic<bool> running_;
    std::atomic<TaskId> nextTaskId_;
    std::vector<std::unique_ptr<ScheduledTask>> tasks_;
    std::mutex tasksMutex_;
    std::mutex startStopMutex_;  // Protects start/stop operations
    std::condition_variable condition_;
    std::thread schedulerThread_;
};

} // namespace common

