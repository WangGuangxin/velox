/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "velox/functions/lib/aggregates/MinMaxAggregateBase.h"

#include <cstring>
#include <limits>
#include "velox/functions/lib/CheckNestedNulls.h"
#include "velox/functions/lib/aggregates/Compare.h"
#include "velox/functions/lib/aggregates/SimpleNumericAggregate.h"
#include "velox/functions/lib/aggregates/SingleValueAccumulator.h"
#include "velox/type/FloatingPointUtil.h"
#include "velox/vector/AggregationHook.h"

namespace facebook::velox::functions::aggregate {

namespace {

template <typename T>
struct MinMaxTrait : public std::numeric_limits<T> {};

template <typename T>
class SimpleNumericMinMaxAggregate : public SimpleNumericAggregate<T, T, T> {
  using BaseAggregate = SimpleNumericAggregate<T, T, T>;

 public:
  explicit SimpleNumericMinMaxAggregate(
      TypePtr resultType,
      TimestampPrecision precision)
      : BaseAggregate(resultType), timestampPrecision_(precision) {}

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(T);
  }

  int32_t accumulatorAlignmentSize() const override {
    if constexpr (std::is_same_v<T, int128_t>) {
      // Override 'accumulatorAlignmentSize' for UnscaledLongDecimal values as
      // it uses int128_t type. Some CPUs don't support misaligned access to
      // int128_t type.
      return static_cast<int32_t>(sizeof(int128_t));
    } else {
      return 1;
    }
  }

  bool supportsToIntermediate() const override {
    return true;
  }

  bool supportsFillEmptyIntermediate() const override {
    return true;
  }

  void fillEmptyIntermediate(const SelectivityVector& rows, VectorPtr& result)
      const override {
    result->addNulls(rows);
  }

  void toIntermediate(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      VectorPtr& result) const override {
    this->singleInputAsIntermediate(rows, args, result);
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    if constexpr (std::is_same_v<T, Timestamp>) {
      // Truncate timestamps to corresponding precision.
      BaseAggregate::template doExtractValues<Timestamp>(
          groups, numGroups, result, [&](char* group) {
            auto ts =
                *BaseAggregate::Aggregate::template value<Timestamp>(group);
            return Timestamp::truncate(ts, timestampPrecision_);
          });
    } else {
      BaseAggregate::template doExtractValues<T>(
          groups, numGroups, result, [&](char* group) {
            return *BaseAggregate::Aggregate::template value<T>(group);
          });
    }
  }

  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    BaseAggregate::template doExtractValues<T>(
        groups, numGroups, result, [&](char* group) {
          return *BaseAggregate::Aggregate::template value<T>(group);
        });
  }

 private:
  const TimestampPrecision timestampPrecision_;
};

template <typename T>
class SimpleNumericMaxAggregate : public SimpleNumericMinMaxAggregate<T> {
  using BaseAggregate = SimpleNumericAggregate<T, T, T>;

 public:
  explicit SimpleNumericMaxAggregate(
      TypePtr resultType,
      TimestampPrecision precision = TimestampPrecision::kMilliseconds)
      : SimpleNumericMinMaxAggregate<T>(resultType, precision) {}

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    if constexpr (BaseAggregate::template kMayPushdown<T>) {
      if (!args[0]->type()->isDecimal()) {
        if (mayPushdown && args[0]->isLazy() &&
            args[0]->asChecked<const LazyVector>()->supportsHook()) {
          BaseAggregate::template pushdown<
              velox::aggregate::MinMaxHook<T, false>>(groups, rows, args[0]);
          return;
        }
      } else {
        mayPushdown = false;
      }
    } else {
      mayPushdown = false;
    }
    BaseAggregate::template updateGroups<true, T>(
        groups, rows, args[0], updateGroup, mayPushdown);
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addRawInput(groups, rows, args, mayPushdown);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    BaseAggregate::updateOneGroup(
        group,
        rows,
        args[0],
        updateGroup,
        [](T& result, T value, int /* unused */) { result = value; },
        mayPushdown,
        kInitialValue_);
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addSingleGroupRawInput(group, rows, args, mayPushdown);
  }

 protected:
  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    exec::Aggregate::setAllNulls(groups, indices);
    for (auto i : indices) {
      *exec::Aggregate::value<T>(groups[i]) = kInitialValue_;
    }
  }

  static inline void updateGroup(T& result, T value) {
    if constexpr (std::is_floating_point_v<T>) {
      if (util::floating_point::NaNAwareLessThan<T>{}(result, value)) {
        result = value;
      }
    } else {
      if (result < value) {
        result = value;
      }
    }
  }

 private:
  static const T kInitialValue_;
};

template <typename T>
const T SimpleNumericMaxAggregate<T>::kInitialValue_ = MinMaxTrait<T>::lowest();

// Negative INF is the smallest value of floating point type.
template <>
const float SimpleNumericMaxAggregate<float>::kInitialValue_ =
    -1 * MinMaxTrait<float>::infinity();

template <>
const double SimpleNumericMaxAggregate<double>::kInitialValue_ =
    -1 * MinMaxTrait<double>::infinity();

template <typename T>
class SimpleNumericMinAggregate : public SimpleNumericMinMaxAggregate<T> {
  using BaseAggregate = SimpleNumericAggregate<T, T, T>;

 public:
  explicit SimpleNumericMinAggregate(
      TypePtr resultType,
      TimestampPrecision precision = TimestampPrecision::kMilliseconds)
      : SimpleNumericMinMaxAggregate<T>(resultType, precision) {}

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    if constexpr (BaseAggregate::template kMayPushdown<T>) {
      if (!args[0]->type()->isDecimal()) {
        if (mayPushdown && args[0]->isLazy() &&
            args[0]->asChecked<const LazyVector>()->supportsHook()) {
          BaseAggregate::template pushdown<
              velox::aggregate::MinMaxHook<T, true>>(groups, rows, args[0]);
          return;
        }
      } else {
        mayPushdown = false;
      }
    } else {
      mayPushdown = false;
    }
    BaseAggregate::template updateGroups<true, T>(
        groups, rows, args[0], updateGroup, mayPushdown);
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addRawInput(groups, rows, args, mayPushdown);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    BaseAggregate::updateOneGroup(
        group,
        rows,
        args[0],
        updateGroup,
        [](T& result, T value, int /* unused */) { result = value; },
        mayPushdown,
        kInitialValue_);
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addSingleGroupRawInput(group, rows, args, mayPushdown);
  }

 protected:
  static inline void updateGroup(T& result, T value) {
    if constexpr (std::is_floating_point_v<T>) {
      if (util::floating_point::NaNAwareGreaterThan<T>{}(result, value)) {
        result = value;
      }
    } else {
      if (result > value) {
        result = value;
      }
    }
  }

  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    exec::Aggregate::setAllNulls(groups, indices);
    for (auto i : indices) {
      *exec::Aggregate::value<T>(groups[i]) = kInitialValue_;
    }
  }

 private:
  static const T kInitialValue_;
};

template <typename T>
const T SimpleNumericMinAggregate<T>::kInitialValue_ = MinMaxTrait<T>::max();

// In velox, NaN is considered larger than infinity for floating point types.
template <>
const float SimpleNumericMinAggregate<float>::kInitialValue_ =
    MinMaxTrait<float>::quiet_NaN();

template <>
const double SimpleNumericMinAggregate<double>::kInitialValue_ =
    MinMaxTrait<double>::quiet_NaN();

// Returns 'input' as the intermediate result for 'rows', with NULL in the rows
// that are not selected. Wraps 'input' in a dictionary instead of copying it,
// which would deep copy complex types.
VectorPtr maskedInputAsIntermediate(
    const SelectivityVector& rows,
    const VectorPtr& input,
    memory::MemoryPool* pool) {
  if (rows.isAllSelected()) {
    return input;
  }
  BufferPtr nulls = allocateNulls(rows.size(), pool, bits::kNull);
  rows.clearNulls(nulls);
  BufferPtr indices = allocateIndices(rows.size(), pool);
  auto* rawIndices = indices->asMutable<vector_size_t>();
  std::iota(rawIndices, rawIndices + rows.size(), 0);
  return BaseVector::wrapInDictionary(nulls, indices, rows.size(), input);
}

class MinMaxAggregateBase : public exec::Aggregate {
 public:
  explicit MinMaxAggregateBase(
      const TypePtr& resultType,
      bool throwOnNestedNulls)
      : exec::Aggregate(resultType), throwOnNestedNulls_(throwOnNestedNulls) {}

  bool isFixedSize() const override {
    // This path always stores the value in a SingleValueAccumulator, including
    // fixed-width types that provide custom comparison.
    return false;
  }

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(SingleValueAccumulator);
  }

  bool supportsToIntermediate() const override {
    return true;
  }

  bool supportsFillEmptyIntermediate() const override {
    return true;
  }

  void fillEmptyIntermediate(const SelectivityVector& rows, VectorPtr& result)
      const override {
    result->addNulls(rows);
  }

  void toIntermediate(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      VectorPtr& result) const override {
    const auto& input = args[0];

    if (throwOnNestedNulls_) {
      DecodedVector decoded(*input, rows, true);
      auto indices = decoded.indices();
      rows.applyToSelected([&](vector_size_t i) {
        velox::functions::checkNestedNulls(
            decoded, i, indices[i], throwOnNestedNulls_);
      });
    }

    result = maskedInputAsIntermediate(rows, input, allocator_->pool());
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    VELOX_CHECK(result);
    (*result)->resize(numGroups);

    uint64_t* rawNulls = nullptr;
    if ((*result)->mayHaveNulls()) {
      BufferPtr& nulls = (*result)->mutableNulls((*result)->size());
      rawNulls = nulls->asMutable<uint64_t>();
    }

    for (auto i = 0; i < numGroups; ++i) {
      char* group = groups[i];
      auto accumulator = value<SingleValueAccumulator>(group);
      if (!accumulator->hasValue()) {
        (*result)->setNull(i, true);
      } else {
        if (rawNulls) {
          bits::clearBit(rawNulls, i);
        }
        accumulator->read(*result, i);
      }
    }
  }

  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    // partial and final aggregations are the same
    extractValues(groups, numGroups, result);
  }

 protected:
  template <
      typename TCompareTest,
      CompareFlags::NullHandlingMode nullHandlingMode>
  void doUpdate(
      char** groups,
      const SelectivityVector& rows,
      const VectorPtr& arg,
      TCompareTest compareTest) {
    DecodedVector decoded(*arg, rows, true);
    auto indices = decoded.indices();
    auto baseVector = decoded.base();

    if (decoded.isConstantMapping() && decoded.isNullAt(0)) {
      // nothing to do; all values are nulls
      return;
    }

    const CompareFlags compareFlags{
        true, // nullsFirst
        true, // ascending
        false, // equalsOnly
        nullHandlingMode};

    rows.applyToSelected([&](vector_size_t i) {
      if (velox::functions::checkNestedNulls(
              decoded, i, indices[i], throwOnNestedNulls_)) {
        return;
      }

      auto* group = groups[i];
      auto accumulator = value<SingleValueAccumulator>(group);
      if (!accumulator->hasValue() ||
          compareTest(compare(accumulator, decoded, i, compareFlags))) {
        writeValue(group, baseVector, indices[i]);
      }
    });
  }

  template <
      typename TCompareTest,
      CompareFlags::NullHandlingMode nullHandlingMode>
  void doUpdateSingleGroup(
      char* group,
      const SelectivityVector& rows,
      const VectorPtr& arg,
      TCompareTest compareTest) {
    DecodedVector decoded(*arg, rows, true);
    auto baseVector = decoded.base();
    const CompareFlags compareFlags{
        true, // nullsFirst
        true, // ascending
        false, // equalsOnly
        nullHandlingMode};

    if (decoded.isConstantMapping()) {
      vector_size_t baseIndex = decoded.index(0);
      if (velox::functions::checkNestedNulls(
              decoded, 0, baseIndex, throwOnNestedNulls_)) {
        return;
      }

      auto accumulator = value<SingleValueAccumulator>(group);
      if (!accumulator->hasValue() ||
          compareTest(compare(accumulator, decoded, 0, compareFlags))) {
        writeValue(group, baseVector, baseIndex);
      }
      return;
    }

    auto accumulator = value<SingleValueAccumulator>(group);
    if (decoded.isIdentityMapping()) {
      rows.applyToSelected([&](vector_size_t i) {
        if (velox::functions::checkNestedNulls(
                decoded, i, i, throwOnNestedNulls_)) {
          return;
        }
        if (!accumulator->hasValue() ||
            compareTest(compare(accumulator, decoded, i, compareFlags))) {
          writeValue(group, baseVector, i);
        }
      });
      return;
    }

    auto indices = decoded.indices();
    rows.applyToSelected([&](vector_size_t i) {
      if (velox::functions::checkNestedNulls(
              decoded, i, indices[i], throwOnNestedNulls_)) {
        return;
      }
      if (!accumulator->hasValue() ||
          compareTest(compare(accumulator, decoded, i, compareFlags))) {
        writeValue(group, baseVector, indices[i]);
      }
    });
  }

  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    exec::Aggregate::setAllNulls(groups, indices);
    for (auto i : indices) {
      new (groups[i] + offset_) SingleValueAccumulator();
    }
  }

  void destroyInternal(folly::Range<char**> groups) override {
    for (auto group : groups) {
      if (isInitialized(group)) {
        value<SingleValueAccumulator>(group)->destroy(allocator_);
      }
    }
  }

 private:
  void writeValue(char* group, const BaseVector* vector, vector_size_t index) {
    auto tracker = trackRowSize(group);
    value<SingleValueAccumulator>(group)->write(vector, index, allocator_);
  }

  const bool throwOnNestedNulls_;
};

template <CompareFlags::NullHandlingMode nullHandlingMode>
class MaxAggregate : public MinMaxAggregateBase {
 public:
  explicit MaxAggregate(const TypePtr& resultType, bool throwOnNestedNulls)
      : MinMaxAggregateBase(resultType, throwOnNestedNulls) {}

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    doUpdate<std::function<bool(int32_t)>, nullHandlingMode>(
        groups, rows, args[0], [](int32_t compareResult) {
          return compareResult < 0;
        });
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addRawInput(groups, rows, args, mayPushdown);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    doUpdateSingleGroup<std::function<bool(int32_t)>, nullHandlingMode>(
        group, rows, args[0], [](int32_t compareResult) {
          return compareResult < 0;
        });
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addSingleGroupRawInput(group, rows, args, mayPushdown);
  }
};

template <CompareFlags::NullHandlingMode nullHandlingMode>
class MinAggregate : public MinMaxAggregateBase {
 public:
  explicit MinAggregate(const TypePtr& resultType, bool throwOnNestedNulls)
      : MinMaxAggregateBase(resultType, throwOnNestedNulls) {}

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    doUpdate<std::function<bool(int32_t)>, nullHandlingMode>(
        groups, rows, args[0], [](int32_t compareResult) {
          return compareResult > 0;
        });
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addRawInput(groups, rows, args, mayPushdown);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    doUpdateSingleGroup<std::function<bool(int32_t)>, nullHandlingMode>(
        group, rows, args[0], [](int32_t compareResult) {
          return compareResult > 0;
        });
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addSingleGroupRawInput(group, rows, args, mayPushdown);
  }
};

// The current min or max of a VARCHAR or VARBINARY group. A value longer than
// StringView::kInlineSize is copied into the HashStringAllocator: sizes up to
// HashStringAllocator::Header::kSizeMask use allocate() (and are recovered via
// headerOf() for in-place reuse when later values fit), while larger values use
// allocateFromPool() / freeToPool().
struct StringMinMaxAccumulator {
  StringView value;

  void write(StringView newValue, HashStringAllocator* allocator) {
    if (newValue.isInline()) {
      destroy(allocator);
      value = newValue;
      return;
    }

    const size_t newSize = newValue.size();
    if (newSize > HashStringAllocator::Header::kSizeMask) {
      if (!value.isInline() && value.size() == newSize) {
        auto* data = const_cast<char*>(value.data());
        std::memcpy(data, newValue.data(), newSize);
        value = StringView(data, static_cast<int32_t>(newSize));
        return;
      }
      auto* data = static_cast<char*>(allocator->allocateFromPool(newSize));
      std::memcpy(data, newValue.data(), newSize);
      destroy(allocator);
      value = StringView(data, static_cast<int32_t>(newSize));
      return;
    }

    const auto size = static_cast<int32_t>(newSize);
    if (!value.isInline() &&
        value.size() <= HashStringAllocator::Header::kSizeMask) {
      auto* header = HashStringAllocator::headerOf(value.data());
      const int32_t capacity = header->size();
      // Keep at least a fourfold gap between growing and shrinking a large
      // buffer to avoid reallocating on small changes in string length.
      if (size <= capacity &&
          !(capacity > HashStringAllocator::kMaxAlloc &&
            size <= capacity / 4)) {
        std::memcpy(header->begin(), newValue.data(), size);
        value = StringView(header->begin(), size);
        return;
      }
    }

    auto* newHeader = allocator->allocate(size);
    std::memcpy(newHeader->begin(), newValue.data(), size);
    destroy(allocator);
    value = StringView(newHeader->begin(), size);
  }

  void destroy(HashStringAllocator* allocator) {
    if (!value.isInline()) {
      if (value.size() > HashStringAllocator::Header::kSizeMask) {
        allocator->freeToPool(const_cast<char*>(value.data()), value.size());
      } else {
        allocator->free(HashStringAllocator::headerOf(value.data()));
      }
      value = StringView();
    }
  }
};

// min / max of VARCHAR and VARBINARY. Compares StringViews directly, without
// deserializing the current value for every input row.
template <bool isMax>
class StringMinMaxAggregate : public exec::Aggregate {
 public:
  explicit StringMinMaxAggregate(const TypePtr& resultType)
      : exec::Aggregate(resultType) {}

  // A value past the inline limit is held in the HashStringAllocator.
  bool isFixedSize() const override {
    return false;
  }

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(StringMinMaxAccumulator);
  }

  int32_t accumulatorAlignmentSize() const override {
    return alignof(StringMinMaxAccumulator);
  }

  bool supportsToIntermediate() const override {
    return true;
  }

  bool supportsFillEmptyIntermediate() const override {
    return true;
  }

  void fillEmptyIntermediate(const SelectivityVector& rows, VectorPtr& result)
      const override {
    result->addNulls(rows);
  }

  void toIntermediate(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      VectorPtr& result) const override {
    result = maskedInputAsIntermediate(rows, args[0], allocator_->pool());
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    VELOX_CHECK_NOT_NULL(result);
    VELOX_CHECK_NOT_NULL(*result);
    auto* flatResult = (*result)->asFlatVector<StringView>();
    VELOX_CHECK_NOT_NULL(flatResult);
    flatResult->resize(numGroups);
    for (auto i = 0; i < numGroups; ++i) {
      char* group = groups[i];
      if (isNull(group)) {
        flatResult->setNull(i, true);
      } else {
        flatResult->set(i, value<StringMinMaxAccumulator>(group)->value);
      }
    }
  }

  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    // Partial and final aggregations are the same.
    extractValues(groups, numGroups, result);
  }

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    decoded_.decode(*args[0], rows);
    if (decoded_.isConstantMapping()) {
      if (decoded_.isNullAt(0)) {
        return;
      }
      const auto value = decoded_.valueAt<StringView>(0);
      rows.applyToSelected([&](vector_size_t i) { update(groups[i], value); });
      return;
    }
    forEachNonConstant(rows, [&](vector_size_t i, StringView value) {
      update(groups[i], value);
    });
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addRawInput(groups, rows, args, mayPushdown);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    decoded_.decode(*args[0], rows);
    if (decoded_.isConstantMapping()) {
      if (!decoded_.isNullAt(0)) {
        update(group, decoded_.valueAt<StringView>(0));
      }
      return;
    }

    const bool groupIsNull = isNull(group);
    bool hasValue = !groupIsNull;
    StringView best =
        hasValue ? value<StringMinMaxAccumulator>(group)->value : StringView();
    bool updated{false};
    forEachNonConstant(rows, [&](vector_size_t /*i*/, StringView candidate) {
      if (!hasValue || (isMax ? candidate > best : candidate < best)) {
        best = candidate;
        hasValue = true;
        updated = true;
      }
    });
    if (updated) {
      writeValue(group, best, groupIsNull);
    }
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addSingleGroupRawInput(group, rows, args, mayPushdown);
  }

 protected:
  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    exec::Aggregate::setAllNulls(groups, indices);
    for (auto i : indices) {
      new (groups[i] + offset_) StringMinMaxAccumulator();
    }
  }

  void destroyInternal(folly::Range<char**> groups) override {
    for (auto group : groups) {
      if (isInitialized(group)) {
        value<StringMinMaxAccumulator>(group)->destroy(allocator_);
      }
    }
  }

 private:
  template <typename TCallback>
  void forEachNonConstant(const SelectivityVector& rows, TCallback&& callback) {
    if (decoded_.isIdentityMapping()) {
      const auto* data = decoded_.data<StringView>();
      if (data == nullptr) {
        return;
      }
      if (const auto* rawNulls = decoded_.nulls(&rows)) {
        rows.applyToSelected([&](vector_size_t i) {
          if (!bits::isBitNull(rawNulls, i)) {
            callback(i, data[i]);
          }
        });
      } else {
        rows.applyToSelected([&](vector_size_t i) { callback(i, data[i]); });
      }
      return;
    }

    if (decoded_.mayHaveNulls()) {
      rows.applyToSelected([&](vector_size_t i) {
        if (!decoded_.isNullAt(i)) {
          callback(i, decoded_.valueAt<StringView>(i));
        }
      });
    } else {
      rows.applyToSelected([&](vector_size_t i) {
        callback(i, decoded_.valueAt<StringView>(i));
      });
    }
  }

  void writeValue(char* group, StringView newValue, bool groupIsNull) {
    auto* accumulator = value<StringMinMaxAccumulator>(group);
    if (accumulator->value.isInline() && newValue.isInline()) {
      accumulator->value = newValue;
    } else {
      auto tracker = trackRowSize(group);
      accumulator->write(newValue, allocator_);
    }
    if (groupIsNull) {
      clearNull(group);
    }
  }

  void update(char* group, StringView newValue) {
    auto* accumulator = value<StringMinMaxAccumulator>(group);
    const bool groupIsNull = isNull(group);
    if (groupIsNull ||
        (isMax ? newValue > accumulator->value
               : newValue < accumulator->value)) {
      writeValue(group, newValue, groupIsNull);
    }
  }

  DecodedVector decoded_;
};

template <
    bool isMax,
    template <typename T> class TSimpleNumericAggregate,
    template <
        CompareFlags::NullHandlingMode nullHandlingMode> typename TAggregate>
exec::AggregateFunctionFactory getMinMaxFunctionFactoryInternal(
    const std::string& name,
    CompareFlags::NullHandlingMode nullHandlingMode,
    TimestampPrecision precision) {
  auto factory = [name, nullHandlingMode, precision](
                     core::AggregationNode::Step step,
                     std::vector<TypePtr> argTypes,
                     const TypePtr& resultType,
                     const core::QueryConfig& /*config*/)
      -> std::unique_ptr<exec::Aggregate> {
    auto inputType = argTypes[0];

    if (inputType->providesCustomComparison()) {
      return std::make_unique<
          TAggregate<CompareFlags::NullHandlingMode::kNullAsIndeterminate>>(
          inputType, false);
    }

    switch (inputType->kind()) {
      case TypeKind::BOOLEAN:
        return std::make_unique<TSimpleNumericAggregate<bool>>(resultType);
      case TypeKind::TINYINT:
        return std::make_unique<TSimpleNumericAggregate<int8_t>>(resultType);
      case TypeKind::SMALLINT:
        return std::make_unique<TSimpleNumericAggregate<int16_t>>(resultType);
      case TypeKind::INTEGER:
        return std::make_unique<TSimpleNumericAggregate<int32_t>>(resultType);
      case TypeKind::BIGINT:
        return std::make_unique<TSimpleNumericAggregate<int64_t>>(resultType);
      case TypeKind::REAL:
        return std::make_unique<TSimpleNumericAggregate<float>>(resultType);
      case TypeKind::DOUBLE:
        return std::make_unique<TSimpleNumericAggregate<double>>(resultType);
      case TypeKind::TIMESTAMP:
        return std::make_unique<TSimpleNumericAggregate<Timestamp>>(
            resultType, precision);
      case TypeKind::HUGEINT:
        return std::make_unique<TSimpleNumericAggregate<int128_t>>(resultType);
      case TypeKind::VARBINARY:
        [[fallthrough]];
      case TypeKind::VARCHAR:
        return std::make_unique<StringMinMaxAggregate<isMax>>(resultType);
      case TypeKind::ARRAY:
        [[fallthrough]];
      case TypeKind::ROW:
        if (nullHandlingMode == CompareFlags::NullHandlingMode::kNullAsValue) {
          return std::make_unique<
              TAggregate<CompareFlags::NullHandlingMode::kNullAsValue>>(
              inputType, false);
        } else {
          return std::make_unique<
              TAggregate<CompareFlags::NullHandlingMode::kNullAsIndeterminate>>(
              inputType, true);
        }
      case TypeKind::UNKNOWN:
        return std::make_unique<TSimpleNumericAggregate<UnknownValue>>(
            resultType);
      default:
        VELOX_UNREACHABLE(
            "Unknown input type for {} aggregation {}",
            name,
            inputType->kindName());
    }
  };
  return factory;
}

} // namespace

exec::AggregateFunctionFactory getMinFunctionFactory(
    const std::string& name,
    CompareFlags::NullHandlingMode nullHandlingMode,
    TimestampPrecision precision) {
  return getMinMaxFunctionFactoryInternal<
      /*isMax=*/false,
      SimpleNumericMinAggregate,
      MinAggregate>(name, nullHandlingMode, precision);
}

exec::AggregateFunctionFactory getMaxFunctionFactory(
    const std::string& name,
    CompareFlags::NullHandlingMode nullHandlingMode,
    TimestampPrecision precision) {
  return getMinMaxFunctionFactoryInternal<
      /*isMax=*/true,
      SimpleNumericMaxAggregate,
      MaxAggregate>(name, nullHandlingMode, precision);
}
} // namespace facebook::velox::functions::aggregate
