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

#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongTypeFormat.hpp> /// NOLINT(misc-include-cleaner) the fmt formatter of PipelineId
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/UUID.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <ErrorHandling.hpp>
#include <QueryId.hpp>
#include <Thread.hpp>

namespace NES
{
namespace
{
ErrorRecord recordWithMessage(std::string message)
{
    return ErrorRecord{
        .code = ErrorCode::UnknownException,
        .message = std::move(message),
        .queryId = std::nullopt,
        .distributedQueryId = std::nullopt,
        .pipelineId = std::nullopt,
        .timestamp = std::chrono::system_clock::now()};
}

/// Long enough for a reader thread to reach its wait on the queue.
constexpr std::chrono::milliseconds timeForTheReaderToWait{50};

std::vector<std::string> readAvailable(ErrorQueue& queue)
{
    std::vector<std::string> messages;
    for (auto record = queue.tryRead(); record; record = queue.tryRead())
    {
        messages.push_back(std::move(record->message));
    }
    return messages;
}
}

/// NOLINTBEGIN(bugprone-unchecked-optional-access) each access follows an ASSERT_TRUE(has_value()), which tidy does not see through
TEST(ErrorQueueTest, RecordsAreReadInOrderAndOnce)
{
    ErrorQueue queue;
    queue.write(recordWithMessage("a"));
    queue.write(recordWithMessage("b"));

    const auto first = queue.read(std::stop_token{});
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->message, "a");
    EXPECT_EQ(readAvailable(queue), std::vector<std::string>{"b"});
    EXPECT_FALSE(queue.tryRead().has_value());
}

TEST(ErrorQueueTest, FullQueueGivesUpItsOldestRecords)
{
    ErrorQueue queue(2);
    for (const auto* message : {"a", "b", "c", "d"})
    {
        queue.write(recordWithMessage(message));
    }

    EXPECT_EQ(readAvailable(queue), (std::vector<std::string>{"c", "d"}));
    EXPECT_EQ(queue.droppedRecords(), 2);
}

TEST(ErrorQueueTest, WritersNeverWaitOnAFullQueue)
{
    constexpr size_t capacity = 8;
    constexpr size_t writers = 4;
    constexpr size_t recordsPerWriter = 1000;
    ErrorQueue queue(capacity);
    {
        std::vector<std::jthread> threads;
        threads.reserve(writers);
        for (size_t writer = 0; writer < writers; ++writer)
        {
            threads.emplace_back(
                [&queue]
                {
                    for (size_t i = 0; i < recordsPerWriter; ++i)
                    {
                        queue.write(recordWithMessage("x"));
                    }
                });
        }
    }

    /// Nobody read, so every record is either still in the queue or counted as dropped.
    const auto kept = readAvailable(queue).size();
    EXPECT_LE(kept, capacity);
    EXPECT_EQ(kept + queue.droppedRecords(), writers * recordsPerWriter);
}

TEST(ErrorQueueTest, RecordsWrittenBeforeAReaderExistsAreKept)
{
    ErrorQueue queue;
    queue.write(recordWithMessage("before"));
    EXPECT_EQ(readAvailable(queue), std::vector<std::string>{"before"});
}

TEST(ErrorQueueTest, ReadReturnsNothingWhenStopIsRequested)
{
    ErrorQueue queue;
    const std::stop_source stopSource;
    stopSource.request_stop();
    EXPECT_FALSE(queue.read(stopSource.get_token()).has_value());
}

TEST(ErrorQueueTest, WaitingReadIsEndedByAStopRequest)
{
    ErrorQueue queue;
    std::stop_source stopSource;
    std::optional<ErrorRecord> result = recordWithMessage("unset");
    std::jthread reader([&] { result = queue.read(stopSource.get_token()); });
    std::this_thread::sleep_for(timeForTheReaderToWait);
    stopSource.request_stop();
    reader.join();
    EXPECT_FALSE(result.has_value());
}

TEST(ErrorQueueTest, WaitingReadWakesUpOnWrite)
{
    ErrorQueue queue;
    std::optional<ErrorRecord> result;
    std::jthread reader([&] { result = queue.read(std::stop_token{}); });
    std::this_thread::sleep_for(timeForTheReaderToWait);
    queue.write(recordWithMessage("late"));
    reader.join();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->message, "late");
}

TEST(ErrorQueueTest, RegistryFindsTheQueueOfTheThreadsWorker)
{
    const auto queue = std::make_shared<ErrorQueue>();
    {
        const auto registration = ErrorQueue::registerForWorker(Host("registry-worker"), queue);
        EXPECT_TRUE(ErrorQueue::anyRegistered());
        const Thread sameWorker("same-worker", Host("registry-worker"), [&] { EXPECT_EQ(ErrorQueue::forThisThread(), queue); });
        const Thread otherWorker("other-worker", Host("other-worker"), [] { EXPECT_EQ(ErrorQueue::forThisThread(), nullptr); });
    }
    EXPECT_FALSE(ErrorQueue::anyRegistered());
}

TEST(ErrorQueueTest, MovedRegistrationUnregistersOnce)
{
    std::optional<ErrorQueue::Registration> moved;
    {
        auto registration = ErrorQueue::registerForWorker(Host("moved-worker"), std::make_shared<ErrorQueue>());
        moved.emplace(std::move(registration));
    }
    /// The moved-from registration went out of scope without unregistering.
    EXPECT_TRUE(ErrorQueue::anyRegistered());
    moved.reset();
    EXPECT_FALSE(ErrorQueue::anyRegistered());
}

TEST(ErrorQueueTest, MoveAssignmentUnregistersThePreviousQueue)
{
    const auto second = std::make_shared<ErrorQueue>();
    auto registration = ErrorQueue::registerForWorker(Host("first-worker"), std::make_shared<ErrorQueue>());
    registration = ErrorQueue::registerForWorker(Host("second-worker"), second);
    const Thread firstWorker("first-worker", Host("first-worker"), [] { EXPECT_EQ(ErrorQueue::forThisThread(), nullptr); });
    const Thread secondWorker("second-worker", Host("second-worker"), [&] { EXPECT_EQ(ErrorQueue::forThisThread(), second); });
}

TEST(ErrorQueueTest, ExceptionIsRecordedOnceWithTheQueryAndPipelineOfItsTask)
{
    const auto queue = std::make_shared<ErrorQueue>();
    const auto registration = ErrorQueue::registerForWorker(Host("hook-worker"), queue);
    const auto localQueryId = LocalQueryId(generateUUID());
    Thread worker(
        "hook-worker",
        Host("hook-worker"),
        [&]
        {
            /// The text that the query engine puts into the `Task` LogContext of a task (QueryEngine.cpp).
            const LogContext context(
                "Task", fmt::format("{}-{}", QueryId::create(localQueryId, DistributedQueryId("query-1")), PipelineId(7)));
            const auto exception = CannotOpenSource("test");
            const auto copy = exception; /// NOLINT(performance-unnecessary-copy-initialization) copies must not record again
        });
    worker = Thread{};

    const auto record = queue->tryRead();
    ASSERT_TRUE(record.has_value());
    EXPECT_FALSE(queue->tryRead().has_value());
    EXPECT_EQ(record->code, ErrorCode::CannotOpenSource);
    EXPECT_EQ(record->message, "failed to open a source; test");
    EXPECT_EQ(record->queryId, localQueryId.getRawValue());
    EXPECT_EQ(record->distributedQueryId, "query-1");
    EXPECT_EQ(record->pipelineId, PipelineId(7));
}

TEST(ErrorQueueTest, ExceptionOutsideAQueryHasNoQueryOrPipeline)
{
    const auto queue = std::make_shared<ErrorQueue>();
    const auto registration = ErrorQueue::registerForWorker(Host("idle-worker"), queue);
    Thread worker("idle-worker", Host("idle-worker"), [] { [[maybe_unused]] const auto exception = CannotOpenSource("test"); });
    worker = Thread{};

    const auto record = queue->tryRead();
    ASSERT_TRUE(record.has_value());
    EXPECT_FALSE(record->queryId.has_value());
    EXPECT_FALSE(record->distributedQueryId.has_value());
    EXPECT_FALSE(record->pipelineId.has_value());
}

TEST(ErrorQueueTest, ExceptionOnAnotherWorkerIsNotRecorded)
{
    const auto queue = std::make_shared<ErrorQueue>();
    const auto registration = ErrorQueue::registerForWorker(Host("recording-worker"), queue);
    Thread otherWorker(
        "other-worker", Host("unregistered-worker"), [] { [[maybe_unused]] const auto exception = CannotOpenSource("test"); });
    otherWorker = Thread{};
    EXPECT_FALSE(queue->tryRead().has_value());
}

/// NOLINTEND(bugprone-unchecked-optional-access)

}
