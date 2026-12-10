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

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <ostream>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>
#include <Configurations/ConfigField.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/ErrorQueue.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

class InstantiatedConfig;

struct ErrorSourceConfig
{
    /// Ends the stream after this many errors; lets a bounded query (e.g. a systest) finish. 0 = unlimited
    uint64_t maxRecords;

    static std::expected<ErrorSourceConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// A column of an error record; the logical source declares any of them, in any order, by these names.
enum class ErrorField : uint8_t
{
    ERROR_CODE, /// UINT64
    MESSAGE, /// VARSIZED
    QUERY_ID, /// VARSIZED, nullable: local query id (UUID) of the query whose task threw
    DISTRIBUTED_QUERY_ID, /// VARSIZED, nullable: the query's distributed id
    PIPELINE_ID, /// UINT64, nullable: pipeline whose task threw
    NODE, /// VARSIZED: the worker, as SQL names it (the source's HOST)
    TS, /// UINT64, unix milliseconds of the throw
};

/// Reads the errors of the worker it runs on (discussion #153); the worker needs `enable_error_source=true`.
/// It reads the worker's ErrorQueue: a bounded queue that keeps the latest errors until a source reads them. So the
/// source also sees errors from before its query started, and two sources on one worker split the errors.
/// Writes NATIVE row-layout tuples of the logical source's schema, so the physical source needs the input format NATIVE;
/// the textual format (CSV, JSON) is chosen by the sink.
class ErrorSource final : public Source
{
public:
    static constexpr std::string_view NAME = "Error";

    ErrorSource(const ErrorSourceConfig& config, const SourceDescriptor& sourceDescriptor);
    ~ErrorSource() override = default;

    ErrorSource(const ErrorSource&) = delete;
    ErrorSource& operator=(const ErrorSource&) = delete;
    ErrorSource(ErrorSource&&) = delete;
    ErrorSource& operator=(ErrorSource&&) = delete;

    /// Blocks until at least one error is available, then writes as many tuples as fit without waiting for more.
    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) override;

    void open(std::shared_ptr<AbstractBufferProvider> bufferProvider) override;
    void close() override;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

protected:
    [[nodiscard]] std::ostream& toString(std::ostream& str) const override;

private:
    struct Column
    {
        ErrorField field;
        /// Offset in the tuple, including the leading null byte of a nullable field.
        size_t offset;
        bool nullable;
    };

    void writeTuple(TupleBuffer& tupleBuffer, size_t tupleIndex, const ErrorRecord& record) const;

    /// In the order of the logical source's schema, which is the row layout the NATIVE scan reads.
    std::vector<Column> columns;
    size_t tupleSize = 0;
    /// 0 = unlimited
    uint64_t maxRecords;
    /// The worker as SQL names it; every error this source reads is raised on it.
    std::string node;
    /// The queue of the worker this source runs on. Looked up while the query is started: the source is constructed on a
    /// thread of the worker, the source thread that reads later is not known to belong to it.
    std::shared_ptr<ErrorQueue> queue;
    /// Drops of the queue that were already logged.
    uint64_t reportedDrops = 0;
    /// Provides the child buffers that hold the VARSIZED fields.
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    uint64_t numberOfEmittedRecords = 0;
};

}
