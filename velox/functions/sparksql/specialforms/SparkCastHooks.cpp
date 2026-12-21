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

#include "velox/functions/sparksql/specialforms/SparkCastHooks.h"

#include <charconv>
#include <cmath>
#include <exception>
#include <iterator>

#include <fmt/compile.h>
#include <fmt/format.h>

#include "velox/common/EnumDefine.h"
#include "velox/common/base/VeloxException.h"
#include "velox/functions/lib/string/StringImpl.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"
#include "velox/functions/sparksql/TimestampUtils.h"
#include "velox/type/DecimalUtil.h"
#include "velox/type/TimestampConversion.h"
#include "velox/type/Type.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox::functions::sparksql {

namespace {

// Max DATE magnitude before TIMESTAMP_NTZ's microseconds-since-epoch range
// overflows. Spark throws here unconditionally, ANSI or not.
constexpr int64_t kMaxTimestampUtcDays = 106'751'991;

const auto& sparkCastModeNames() {
  static const folly::F14FastMap<SparkCastMode, std::string_view> kNames = {
      {SparkCastMode::kLegacy, "LEGACY"},
      {SparkCastMode::kAnsi, "ANSI"},
      {SparkCastMode::kTry, "TRY"},
  };
  return kNames;
}

} // namespace

VELOX_DEFINE_ENUM_NAME(SparkCastMode, sparkCastModeNames);

SparkCastHooks::SparkCastHooks(
    const velox::core::QueryConfig& config,
    SparkCastMode mode)
    : config_(config), mode_(mode) {
  const auto sessionTzName = config.sessionTimezone();
  if (!sessionTzName.empty()) {
    timestampToStringOptions_.timeZone = tz::locateZone(sessionTzName);
  }
}

TimestampToStringOptions SparkCastHooks::timestampUtcToStringOptions() const {
  auto options = timestampToStringOptions_;
  options.timeZone = nullptr;
  return options;
}

Expected<Timestamp> SparkCastHooks::castStringToTimestamp(
    const StringView& view,
    bool adjustTimezone) const {
  auto conversionResult = util::fromTimestampWithTimezoneString(
      view.data(), view.size(), util::TimestampParseMode::kSparkCast);
  if (conversionResult.hasError()) {
    return folly::makeUnexpected(conversionResult.error());
  }
  if (!adjustTimezone) {
    // For TIMESTAMP UTC, ignore any timezone suffix and store the parsed
    // timestamp fields as-is, not subject to session timezone adjustment.
    return conversionResult.value().timestamp;
  }
  auto sessionTimezone = config_.sessionTimezone().empty()
      ? nullptr
      : tz::locateZone(config_.sessionTimezone());
  return util::fromParsedTimestampWithTimeZone(
      conversionResult.value(), sessionTimezone);
}

template <typename T>
Expected<Timestamp> SparkCastHooks::castNumberToTimestamp(
    T value,
    bool allowOverflow) const {
  static constexpr long double kMaxTimestampMicros =
      static_cast<long double>(std::numeric_limits<int64_t>::max());
  static constexpr long double kMinTimestampMicros =
      static_cast<long double>(std::numeric_limits<int64_t>::min());

  const long double micros =
      static_cast<long double>(value) * Timestamp::kMicrosecondsInSecond;

  if (micros > kMaxTimestampMicros) {
    if (allowOverflow) {
      return Timestamp::fromMicrosNoError(std::numeric_limits<int64_t>::max());
    }
    return folly::makeUnexpected(
        Status::UserError(
            "The value cannot be cast to TIMESTAMP due to an overflow."));
  }

  if (micros < kMinTimestampMicros) {
    if (allowOverflow) {
      return Timestamp::fromMicrosNoError(std::numeric_limits<int64_t>::min());
    }
    return folly::makeUnexpected(
        Status::UserError(
            "The value cannot be cast to TIMESTAMP due to an overflow."));
  }

  return Timestamp::fromMicrosNoError(static_cast<int64_t>(micros));
}

Expected<Timestamp> SparkCastHooks::castIntToTimestamp(int64_t seconds) const {
  return castNumberToTimestamp(seconds, true);
}

Expected<int64_t> SparkCastHooks::castTimestampToBigint(
    Timestamp timestamp) const {
  auto micros = timestamp.toMicros();
  if (micros < 0) {
    return std::floor(
        static_cast<double>(micros) / Timestamp::kMicrosecondsInSecond);
  }
  return micros / Timestamp::kMicrosecondsInSecond;
}

Expected<std::optional<Timestamp>> SparkCastHooks::castDoubleToTimestamp(
    double value) const {
  if (mode_ == SparkCastMode::kLegacy) {
    if (std::isnan(value) || std::isinf(value)) [[unlikely]] {
      return std::nullopt;
    }

    auto result = castNumberToTimestamp(value, /*allowOverflow=*/true);
    VELOX_DCHECK(!result.hasError());
    return result.value();
  }

  if (std::isnan(value) || std::isinf(value)) [[unlikely]] {
    return folly::makeUnexpected(
        Status::UserError(
            "The value cannot be cast to TIMESTAMP because it is malformed."));
  }

  auto result = castNumberToTimestamp(value, /*allowOverflow=*/false);
  if (result.hasError()) {
    return folly::makeUnexpected(result.error());
  }
  return result.value();
}

Expected<Timestamp> SparkCastHooks::castBooleanToTimestamp(bool val) const {
  return Timestamp::fromMicrosNoError(val ? 1 : 0);
}

bool SparkCastHooks::decimalToFloatHighPrecisionCastEnabled() const {
  return SparkQueryConfig{config_}.decimalToFloatHighPrecisionCastEnabled();
}

Expected<int128_t> SparkCastHooks::castDoubleToDecimal(
    double value,
    int precision,
    int scale) const {
  if (!std::isfinite(value)) {
    return folly::makeUnexpected(
        Status::UserError("The input value should be finite."));
  }

  const auto overflow = [] {
    return folly::makeUnexpected(Status::UserError("Result overflows."));
  };

  const double magnitude = std::abs(value);
  if (magnitude < 1e-39) {
    // Strictly below half of 10^-38, so HALF_UP rounds to zero for every valid
    // decimal scale (<= 38). Also handles 0.0, -0.0, and subnormals.
    return int128_t{0};
  }
  if (magnitude >= 1e39) {
    // Strictly above 10^38, so it overflows every valid decimal precision
    // (<= 38).
    return overflow();
  }

  // Format with fmt's shortest round-trip representation (Dragonbox), which
  // matches Java 19+'s Double.toString (Schubfach) for every normal double.
  fmt::basic_memory_buffer<char, 32> buffer;
  fmt::format_to(std::back_inserter(buffer), FMT_COMPILE("{}"), magnitude);
  const std::string_view formatted{buffer.data(), buffer.size()};

  // Parse 'formatted' (digits[.digits][e[+-]digits]) as unscaled * 10^exponent.
  int128_t unscaled{0};
  int32_t exponent{0};
  int32_t numDigits{0};
  bool afterPoint{false};
  size_t position{0};
  for (; position < formatted.size() && formatted[position] != 'e';
       ++position) {
    const char character = formatted[position];
    if (character == '.') {
      afterPoint = true;
      continue;
    }
    if (afterPoint) {
      --exponent;
    }
    if (unscaled != 0 || character != '0') {
      ++numDigits;
    }
    VELOX_CHECK_LE(numDigits, LongDecimalType::kMaxPrecision, "{}", formatted);
    unscaled = unscaled * 10 + (character - '0');
  }
  if (position < formatted.size()) {
    ++position;
    if (formatted[position] == '+') {
      ++position;
    }
    int32_t explicitExponent{0};
    const auto* end = formatted.data() + formatted.size();
    const auto [parsedEnd, errorCode] =
        std::from_chars(formatted.data() + position, end, explicitExponent);
    VELOX_CHECK(
        errorCode == std::errc(), "Failed to parse exponent: {}", formatted);
    VELOX_CHECK_EQ(parsedEnd, end, "Failed to parse exponent: {}", formatted);
    exponent += explicitExponent;
  }

  constexpr int32_t kMaxPrecision = LongDecimalType::kMaxPrecision;
  const int32_t shift = scale + exponent;
  int128_t result{0};
  if (shift >= 0) {
    if (shift > kMaxPrecision ||
        __builtin_mul_overflow(
            unscaled, DecimalUtil::kPowersOfTen[shift], &result)) {
      return overflow();
    }
  } else if (-shift > kMaxPrecision) {
    // 'unscaled' has at most kMaxPrecision digits, so it is below half of
    // 10^-shift.
    result = 0;
  } else {
    const int128_t divisor = DecimalUtil::kPowersOfTen[-shift];
    result = unscaled / divisor;
    if (unscaled % divisor >= divisor / 2) {
      ++result;
    }
  }
  if (result >= DecimalUtil::kPowersOfTen[precision]) {
    return overflow();
  }
  return value < 0 ? -result : result;
}

Expected<int32_t> SparkCastHooks::castStringToDate(
    const StringView& dateString) const {
  // Allows all patterns supported by Spark:
  // `[+-]yyyy*`
  // `[+-]yyyy*-[m]m`
  // `[+-]yyyy*-[m]m-[d]d`
  // `[+-]yyyy*-[m]m-[d]d *`
  // `[+-]yyyy*-[m]m-[d]dT*`
  // The asterisk `*` in `yyyy*` stands for any numbers.
  // For the last two patterns, the trailing `*` can represent none or any
  // sequence of characters, e.g:
  //   "1970-01-01 123"
  //   "1970-01-01 (BC)"
  return util::fromDateString(
      removeWhiteSpaces(dateString), util::ParseMode::kSparkCast);
}

Expected<int64_t> SparkCastHooks::castStringToTime(
    StringView timeString,
    const tz::TimeZone* /*timeZone*/,
    int64_t /*sessionStartTimeMs*/) const {
  try {
    return TIME_MICRO_UTC()->valueToTime(timeString, /*requireSeconds=*/false);
  } catch (const VeloxException& e) {
    return folly::makeUnexpected(Status::UserError(e.message()));
  } catch (const std::exception& e) {
    return folly::makeUnexpected(Status::UserError(e.what()));
  }
}

Expected<float> SparkCastHooks::castStringToReal(const StringView& data) const {
  return util::Converter<TypeKind::REAL>::tryCast(data);
}

Expected<double> SparkCastHooks::castStringToDouble(
    const StringView& data) const {
  return util::Converter<TypeKind::DOUBLE>::tryCast(data);
}

StringView SparkCastHooks::removeWhiteSpaces(const StringView& view) const {
  StringView output;
  stringImpl::trimUnicodeWhiteSpace<true, true, StringView, StringView>(
      output, view);
  return output;
}

void SparkCastHooks::castDateTimestampToGMT(
    Timestamp& timestamp,
    const tz::TimeZone& timeZone) const {
  toGMTWithGapCorrection(timestamp, timeZone);
}

bool SparkCastHooks::isDateOverflowForTimestampUtc(int64_t days) const {
  return days > kMaxTimestampUtcDays || days < -kMaxTimestampUtcDays;
}

exec::PolicyType SparkCastHooks::getPolicy() const {
  if (mode_ == SparkCastMode::kLegacy) {
    return exec::PolicyType::SparkCastPolicy;
  }
  return exec::PolicyType::SparkAnsiCastPolicy;
}
} // namespace facebook::velox::functions::sparksql
