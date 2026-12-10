/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#include <Sources/ErrorQueue.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <utility>
#include <Identifiers/Identifiers.hpp>
#include <Util/Strings.hpp>
#include <folly/Synchronized.h>
#include <ErrorHandling.hpp>
#include <TaskContext.hpp>
#include <Thread.hpp>

namespace NES
{

namespace
{
/// Keyed by the raw worker id with a transparent comparator, so that a lookup with Host::view() does not copy the string
/// (std::hash<Host> would). A process holds few workers, so an ordered map costs nothing.
using Registry = folly::Synchronized<std::map<std::string, std::weak_ptr<ErrorQueue>, std::less<>>, std::mutex>;

/// Leaked on purpose: exceptions can be constructed during static destruction (e.g. on Rust network threads), after a
/// static registry would be gone.
Registry& registry()
{
    static auto* const Instance = new Registry(); /// NOLINT(cppcoreguidelines-owning-memory)
    return *Instance;
}
}

ErrorQueue::ErrorQueue() : ErrorQueue(DEFAULT_CAPACITY)
{
}

ErrorQueue::ErrorQueue(const size_t capacity) : queue(capacity)
{
}

void ErrorQueue::write(ErrorRecord record) noexcept
{
    /// Another writer can take the slot that this one freed, hence more than one attempt. The bound keeps the exception
    /// constructor from spinning while many threads throw at once.
    constexpr auto attempts = 4;
    for (auto attempt = 0; attempt < attempts; ++attempt)
    {
        /// NOLINTNEXTLINE(bugprone-use-after-move) a failed write does not move from its argument
        if (queue.write(std::move(record)))
        {
            return;
        }
        if (ErrorRecord oldest{}; queue.read(oldest))
        {
            dropped.fetch_add(1, std::memory_order_relaxed);
        }
    }
    dropped.fetch_add(1, std::memory_order_relaxed);
}

std::optional<ErrorRecord> ErrorQueue::read(const std::stop_token& stopToken)
{
    /// The queue cannot be woken by a stop request, so the wait is cut into intervals (cf. TaskQueue).
    constexpr std::chrono::milliseconds stopCheckInterval{100};
    ErrorRecord record{};
    while (!stopToken.stop_requested())
    {
        if (queue.tryReadUntil(std::chrono::steady_clock::now() + stopCheckInterval, record))
        {
            return record;
        }
    }
    return std::nullopt;
}

std::optional<ErrorRecord> ErrorQueue::tryRead()
{
    if (ErrorRecord record{}; queue.read(record))
    {
        return record;
    }
    return std::nullopt;
}

ErrorQueue::Registration::Registration(Host worker, std::shared_ptr<ErrorQueue> queue) : worker(std::move(worker)), queue(std::move(queue))
{
}

ErrorQueue::Registration& ErrorQueue::Registration::operator=(Registration&& other) noexcept
{
    if (this != &other)
    {
        unregister();
        worker = std::move(other.worker);
        queue = std::move(other.queue);
    }
    return *this;
}

ErrorQueue::Registration::~Registration()
{
    unregister();
}

void ErrorQueue::Registration::unregister() noexcept
{
    if (!queue)
    {
        return;
    }
    const auto queues = registry().lock();
    if (const auto entry = queues->find(worker.view()); entry != queues->end())
    {
        queues->erase(entry);
    }
    if (queues->empty())
    {
        setExceptionObserver(nullptr);
    }
    queue.reset();
}

ErrorQueue::Registration ErrorQueue::registerForWorker(const Host& worker, std::shared_ptr<ErrorQueue> queue)
{
    const auto queues = registry().lock();
    const auto [entry, inserted] = queues->try_emplace(std::string(worker.view()), queue);
    INVARIANT(inserted, "Worker {} already has an error queue", worker);
    /// Under the registry lock, so that the observer is installed exactly while the registry holds a queue.
    setExceptionObserver(&ErrorQueue::recordException);
    return Registration{worker, std::move(queue)};
}

bool ErrorQueue::anyRegistered()
{
    return !registry().lock()->empty();
}

std::shared_ptr<ErrorQueue> ErrorQueue::forThisThread()
{
    const auto queues = registry().lock();
    if (const auto entry = queues->find(Thread::getThisWorkerNodeId().view()); entry != queues->end())
    {
        return entry->second.lock();
    }
    return nullptr;
}

void ErrorQueue::recordException(const Exception& exception) noexcept
{
    try
    {
        if (const auto queue = forThisThread())
        {
            auto [queryId, distributedQueryId, pipelineId] = currentTaskContext();
            queue->write(
                ErrorRecord{
                    .code = exception.code(),
                    /// Factories with a message end it in '\n' (ErrorHandling.hpp); it is not part of the error.
                    .message = std::string(trimCharsRight(exception.what(), '\n')),
                    .queryId = std::move(queryId),
                    .distributedQueryId = std::move(distributedQueryId),
                    .pipelineId = pipelineId,
                    /// Taken here and not in Exception, so that an exception costs nothing more while no queue is registered.
                    .timestamp = std::chrono::system_clock::now()});
        }
    }
    /// Dropping the record is the only safe option: reporting would itself construct an Exception and recurse.
    /// NOLINTNEXTLINE(bugprone-empty-catch)
    catch (...) /// NOLINT(no-raw-catch-all)
    {
    }
}

}
