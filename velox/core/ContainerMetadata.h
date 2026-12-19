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
#pragma once

#include "velox/core/Expressions.h"

namespace facebook::velox::core {

/// Returns the input whose length or null status is read by a built-in.
/// These functions preserve their result when unused container children are
/// replaced by null constants and the container offsets and nulls are retained.
inline const ITypedExpr* containerMetadataInput(const ITypedExpr& expr) {
  const auto* call = dynamic_cast<const CallTypedExpr*>(&expr);
  if (!call) {
    return nullptr;
  }
  const auto& name = call->name();
  const auto& inputs = call->inputs();
  if (inputs.size() == 1 &&
      (name == "isnull" || name == "isnotnull" || name == "is_null" ||
       (name == "cardinality" && inputs[0]->type()->isArray()))) {
    return inputs[0].get();
  }
  if (name == "size" && inputs.size() == 2 && inputs[0]->type()->isArray() &&
      inputs[1]->type()->isBoolean() && inputs[1]->isConstantKind()) {
    return inputs[0].get();
  }
  return nullptr;
}

} // namespace facebook::velox::core
