import type { TopicMatchResult, TopicValidationResult } from "./types.ts";

const textEncoder = new TextEncoder();

export class MqttTopicError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "MqttTopicError";
  }
}

function checkCommonTopicConstraints(value: string, label: string): TopicValidationResult | null {
  if (typeof value !== "string" || value.length === 0) {
    return { valid: false, reason: `${label} must be a non-empty UTF-8 string` };
  }
  if (value.includes("\u0000")) {
    return { valid: false, reason: `${label} must not contain null character U+0000` };
  }
  const byteLength = textEncoder.encode(value).byteLength;
  if (byteLength === 0 || byteLength > 65535) {
    return {
      valid: false,
      reason: `${label} UTF-8 byte length must be between 1 and 65535 (got ${byteLength})`,
    };
  }
  return null;
}

export function validateTopicName(topic: string): TopicValidationResult {
  const common = checkCommonTopicConstraints(topic, "Topic Name");
  if (common) return common;

  if (topic.includes("+") || topic.includes("#")) {
    return {
      valid: false,
      reason: "Topic Name must not contain wildcard characters '+' or '#'",
    };
  }
  return { valid: true };
}

export function validateTopicFilter(filter: string): TopicValidationResult {
  const common = checkCommonTopicConstraints(filter, "Topic Filter");
  if (common) return common;

  const levels = filter.split("/");
  for (let i = 0; i < levels.length; i += 1) {
    const level = levels[i];
    if (level.includes("#")) {
      if (level !== "#") {
        return {
          valid: false,
          reason: "Multi-level wildcard '#' must occupy an entire topic level",
        };
      }
      if (i !== levels.length - 1) {
        return {
          valid: false,
          reason: "Multi-level wildcard '#' must be the last level of the Topic Filter",
        };
      }
    }
    if (level.includes("+") && level !== "+") {
      return {
        valid: false,
        reason: "Single-level wildcard '+' must occupy an entire topic level",
      };
    }
  }

  return { valid: true };
}

export function evaluateTopicMatch(filter: string, topic: string): TopicMatchResult {
  const filterValidation = validateTopicFilter(filter);
  if (!filterValidation.valid) {
    return { matched: false, valid: false, reason: filterValidation.reason };
  }

  const topicValidation = validateTopicName(topic);
  if (!topicValidation.valid) {
    return { matched: false, valid: false, reason: topicValidation.reason };
  }

  // MQTT §4.7.2: Wildcard filters starting with '+' or '#' MUST NOT match topics starting with '$'.
  if (topic.startsWith("$") && (filter.startsWith("+") || filter.startsWith("#"))) {
    return {
      matched: false,
      valid: true,
      reason: "System topics starting with '$' do not match leading wildcard filters",
    };
  }

  const filterLevels = filter.split("/");
  const topicLevels = topic.split("/");

  for (let i = 0; i < filterLevels.length; i += 1) {
    const fLevel = filterLevels[i];
    if (fLevel === "#") {
      return { matched: true, valid: true };
    }
    if (i >= topicLevels.length) {
      return { matched: false, valid: true };
    }
    if (fLevel === "+") {
      continue;
    }
    if (fLevel !== topicLevels[i]) {
      return { matched: false, valid: true };
    }
  }

  return {
    matched: filterLevels.length === topicLevels.length,
    valid: true,
  };
}

export function matchTopic(filter: string, topic: string): boolean {
  const result = evaluateTopicMatch(filter, topic);
  if (!result.valid) {
    throw new MqttTopicError(result.reason ?? "Invalid MQTT topic or filter");
  }
  return result.matched;
}
