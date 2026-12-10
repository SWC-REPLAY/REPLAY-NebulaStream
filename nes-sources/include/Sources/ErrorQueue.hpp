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

#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <Identifiers/Identifiers.hpp>
#include <folly/MPMCQueue.h>
#include <ErrorHandling.hpp>

namespace NES
{

/// One exception as written to the ErrorQueue.
struct ErrorRecord
{
    /// ErrorCode has no enumerator for 0, so an empty record needs a code that exists.
    ErrorCode code = ErrorCode::UnknownException;
    /// The factory message at construction, without its trailing newline. Context that a catch site appends later is not included.
    std::string message;
    /// Parsed from the `Task` or `queryId` LogContext of the throwing thread (TaskContext.hpp); empty outside a query task,
    /// e.g. on source threads.
    std::optional<std::string> queryId;
    std::optional<std::string> distributedQueryId;
    std::optional<PipelineId> pipelineId;
    std::chrono::system_clock::time_point timestamp;
};

/// The errors of one worker (discussion #153): the exceptions constructed on the worker's threads are written to it, the
/// worker's Error source reads them.
///
/// The queue is bounded and a writer never waits, because it runs inside the exception constructor: a full queue gives up
/// its oldest record. folly::MPMCQueue has no such mode, so the writer removes that record itself.
///
/// A worker has one queue and a record is read once. Two sources that read at the same time split the errors.
/// Records stay until they are read or given up, so a source also sees errors from before its query started.
class ErrorQueue
{
public:
    static constexpr size_t DEFAULT_CAPACITY = 1024;

    ErrorQueue();
    explicit ErrorQueue(size_t capacity);

    void write(ErrorRecord record) noexcept;
    /// Waits until an error arrives; returns nothing if stop is requested.
    std::optional<ErrorRecord> read(const std::stop_token& stopToken);
    /// Returns nothing instead of waiting.
    std::optional<ErrorRecord> tryRead();

    /// Records given up for newer ones, and records lost after the last attempt to make room.
    [[nodiscard]] uint64_t droppedRecords() const noexcept { return dropped.load(std::memory_order_relaxed); }

    /// Keeps a queue registered for a worker; unregisters on destruction. A moved-from registration does nothing.
    class Registration
    {
    public:
        Registration(const Registration&) = delete;
        Registration& operator=(const Registration&) = delete;
        Registration(Registration&& other) noexcept = default;
        Registration& operator=(Registration&& other) noexcept;
        ~Registration();

    private:
        friend class ErrorQueue;
        Registration(Host worker, std::shared_ptr<ErrorQueue> queue);
        void unregister() noexcept;

        Host worker;
        std::shared_ptr<ErrorQueue> queue;
    };

    /// Exceptions constructed on threads whose worker id is `worker` are written to `queue` while the registration lives.
    /// Needed because the exception constructor knows only its thread's worker, and one process can hold several workers.
    static Registration registerForWorker(const Host& worker, std::shared_ptr<ErrorQueue> queue);

    /// True while a worker has an error queue, which is also while recordException is the exception observer.
    static bool anyRegistered();

    /// The queue of the worker this thread belongs to (Thread::getThisWorkerNodeId()), or nullptr.
    static std::shared_ptr<ErrorQueue> forThisThread();
    /// The exception observer (ErrorHandling.hpp) while a queue is registered, so it runs inside the Exception constructor.
    /// Never throws: reporting a failure would construct another Exception.
    static void recordException(const Exception& exception) noexcept;

private:
    folly::MPMCQueue<ErrorRecord> queue;
    std::atomic<uint64_t> dropped{0};
};

}
