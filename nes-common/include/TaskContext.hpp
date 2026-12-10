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

#include <optional>
#include <string>
#include <string_view>
#include <Identifiers/Identifiers.hpp>
#include <QueryId.hpp>

namespace NES
{

struct ParsedTaskContext
{
    std::optional<std::string> localQueryId;
    std::optional<std::string> distributedQueryId;
    std::optional<PipelineId> pipelineId;
};

/// Reads the value of the `Task` LogContext that the query engine sets for a task (QueryEngine.cpp): `<queryId>` or
/// `<queryId>-<pipelineId>`, with the QueryId as it prints itself. Also accepts a QueryId alone (the `queryId` LogContext).
/// Parts it cannot find stay empty. The engine builds that text itself, so a change there has to be followed here.
ParsedTaskContext parseTaskContext(std::string_view value);

/// The task context of the calling thread, from its `Task` LogContext or else its `queryId` LogContext. Engine tasks set
/// the first, query start sets the second. Empty on a thread that works for no query.
ParsedTaskContext currentTaskContext();

}
