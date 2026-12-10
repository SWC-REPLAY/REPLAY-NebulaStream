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

#include <ErrorHandling.hpp>

#include <atomic>
#include <cstdint>
#include <stdexcept>
#include <gtest/gtest.h>

namespace NES
{
namespace
{
/// The observer is a plain function pointer, so what it sees is kept in file-local state.
std::atomic<uint64_t> observed{0}; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<ErrorCode> lastCode{ErrorCode::UnknownException}; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

void countException(const Exception& exception) noexcept
{
    lastCode.store(exception.code());
    observed.fetch_add(1);
}

class ExceptionObserverTest : public ::testing::Test
{
protected:
    void SetUp() override { observed.store(0); }

    /// The observer belongs to the process, so a test must not leave one behind.
    void TearDown() override { setExceptionObserver(nullptr); }
};
}

TEST_F(ExceptionObserverTest, ObserverSeesEachConstructedException)
{
    setExceptionObserver(&countException);
    const auto first = CannotOpenSource("first");
    EXPECT_EQ(observed.load(), 1);
    EXPECT_EQ(lastCode.load(), ErrorCode::CannotOpenSource);
    const auto second = UnknownException("second");
    EXPECT_EQ(observed.load(), 2);
    EXPECT_EQ(lastCode.load(), ErrorCode::UnknownException);
}

TEST_F(ExceptionObserverTest, NothingIsCalledWithoutAnObserver)
{
    const auto before = CannotOpenSource("before");
    EXPECT_EQ(observed.load(), 0);

    setExceptionObserver(&countException);
    setExceptionObserver(nullptr);
    const auto after = CannotOpenSource("after");
    EXPECT_EQ(observed.load(), 0);
}

/// Several workers of one process install the same observer.
TEST_F(ExceptionObserverTest, SameObserverMayBeInstalledAgain)
{
    setExceptionObserver(&countException);
    setExceptionObserver(&countException);
    const auto exception = CannotOpenSource("once");
    EXPECT_EQ(observed.load(), 1);
}

/// A copy is the same error, not a new one.
TEST_F(ExceptionObserverTest, CopyIsNotObservedAgain)
{
    setExceptionObserver(&countException);
    const auto original = CannotOpenSource("original");
    const auto copy = original; /// NOLINT(performance-unnecessary-copy-initialization)
    EXPECT_EQ(observed.load(), 1);
}

/// A foreign exception is wrapped through the constructor that takes a trace, which has no hook.
TEST_F(ExceptionObserverTest, WrappedForeignExceptionIsNotObserved)
{
    setExceptionObserver(&countException);
    try
    {
        throw std::runtime_error("foreign");
    }
    catch (...) /// NOLINT(no-raw-catch-all)
    {
        const auto wrapped = wrapExternalException();
        EXPECT_EQ(observed.load(), 0);
    }
}

}
