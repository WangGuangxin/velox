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

// Adapted from Apache Arrow.

#include "velox/dwio/parquet/common/LevelComparison.h"

#include <limits>

#if defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "folly/lang/Bits.h"

namespace facebook::velox::parquet {
namespace {
template <typename Predicate>
inline uint64_t
LevelsToBitmap(const int16_t* levels, int64_t numLevels, Predicate predicate) {
  // Both clang and GCC can vectorize this automatically with SSE4/AVX2.
  uint64_t mask = 0;
  for (int x = 0; x < numLevels; x++) {
    mask |= static_cast<uint64_t>(predicate(levels[x]) ? 1 : 0) << x;
  }
  return folly::Endian::little(mask);
}

} // namespace

uint64_t
GreaterThanBitmap(const int16_t* levels, int64_t numLevels, int16_t rhs) {
#if defined(__aarch64__)
  // Each successful comparison contributes its lane's bit weight. Pack
  // eight levels at a time and handle the remainder without overreading.
  const uint16x8_t weights{1, 2, 4, 8, 16, 32, 64, 128};
  const auto threshold = vdupq_n_s16(rhs);
  uint64_t mask = 0;
  int64_t offset = 0;
  for (; offset + 8 <= numLevels; offset += 8) {
    const auto selected = vcgtq_s16(vld1q_s16(levels + offset), threshold);
    const auto packed = vaddvq_u16(vandq_u16(selected, weights));
    mask |= static_cast<uint64_t>(packed) << offset;
  }
  for (; offset < numLevels; ++offset) {
    mask |= static_cast<uint64_t>(levels[offset] > rhs) << offset;
  }
  return folly::Endian::little(mask);
#else
  return LevelsToBitmap(
      levels, numLevels, [rhs](int16_t value) { return value > rhs; });
#endif
}

MinMax FindMinMax(const int16_t* levels, int64_t numLevels) {
  MinMax out{
      std::numeric_limits<int16_t>::max(), std::numeric_limits<int16_t>::min()};
  for (int x = 0; x < numLevels; x++) {
    out.min = std::min(levels[x], out.min);
    out.max = std::max(levels[x], out.max);
  }
  return out;
}

} // namespace facebook::velox::parquet
