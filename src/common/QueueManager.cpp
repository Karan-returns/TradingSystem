#ifndef QUEUEMANAGER_CPP
#define QUEUEMANAGER_CPP

#include "QueueManager.h"
#include <nlohmann/json.hpp>

namespace orchestrator::common {

//=============================================================================
// Template method implementations
//=============================================================================

template<typename T>
QueueManager<T>::QueueManager(size_t maxSize) 
    : maxSize_(maxSize) {
}

template<typename T>
QueueManager<T>::~QueueManager() = default;

template<typename T>
bool QueueManager<T>::push(const T& item) {
    std::unique_lock<std::mutex> lock(mutex_);
    
    if (maxSize_ > 0 && queue_.size() >= maxSize_) {
        return false; // Queue is full
    }
    
    queue_.push(item);
    lock.unlock();
    condition_.notify_one();
    return true;
}

template<typename T>
bool QueueManager<T>::push(T&& item) {
    std::unique_lock<std::mutex> lock(mutex_);
    
    if (maxSize_ > 0 && queue_.size() >= maxSize_) {
        return false; // Queue is full
    }
    
    queue_.push(std::move(item));
    lock.unlock();
    condition_.notify_one();
    return true;
}

template<typename T>
std::optional<T> QueueManager<T>::tryPop() {
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (queue_.empty()) {
        return std::nullopt;
    }
    
    T item = std::move(queue_.front());
    queue_.pop();
    return item;
}

template<typename T>
T QueueManager<T>::pop() {
    std::unique_lock<std::mutex> lock(mutex_);
    
    // Wait until queue is not empty
    condition_.wait(lock, [this] { return !queue_.empty(); });
    
    T item = std::move(queue_.front());
    queue_.pop();
    return item;
}

template<typename T>
template<typename Rep, typename Period>
std::optional<T> QueueManager<T>::popWithTimeout(const std::chrono::duration<Rep, Period>& timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    
    if (condition_.wait_for(lock, timeout, [this] { return !queue_.empty(); })) {
        T item = std::move(queue_.front());
        queue_.pop();
        return item;
    }
    
    return std::nullopt; // Timeout
}

template<typename T>
size_t QueueManager<T>::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return queue_.size();
}

template<typename T>
bool QueueManager<T>::empty() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return queue_.empty();
}

template<typename T>
void QueueManager<T>::clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    while (!queue_.empty()) {
        queue_.pop();
    }
}

template<typename T>
size_t QueueManager<T>::maxSize() const {
    return maxSize_;
}

//=============================================================================
// Explicit template instantiations for commonly used types
//=============================================================================

// Explicit instantiation for nlohmann::json (used in Pipeline)
template class QueueManager<nlohmann::json>;

// Add more explicit instantiations here as needed
// template class QueueManager<YourType>;

} // namespace orchestrator::common

#endif // QUEUEMANAGER_CPP
