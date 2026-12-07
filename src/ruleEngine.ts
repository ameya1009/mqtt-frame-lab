import { decodePacket } from "./packetCodec.ts";
import { evaluateTopicMatch, validateTopicFilter } from "./topicMatcher.ts";
import type {
  PacketCodecOptions,
  PacketEvaluationOutcome,
  PublishPacket,
  RuleCondition,
  RuleEngineSummary,
  RuleMatchEvent,
  RuleSeverity,
  TelemetryPayload,
  TelemetryRule,
  WindowAggregation,
} from "./types.ts";

const textDecoder = new TextDecoder("utf-8", { fatal: true });
const DEFAULT_MAX_WINDOW_SAMPLES = 1000;

export class MqttRuleError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "MqttRuleError";
  }
}

interface WindowSample {
  ts: number;
  value: number;
}

interface RuleSeriesState {
  samples: WindowSample[];
  maxTs: number;
  lastTriggeredTs?: number;
}

export function parseTelemetryPayload(
  raw: Uint8Array | string | Record<string, unknown>,
): { ok: true; value: TelemetryPayload } | { ok: false; error: string } {
  let obj: unknown;

  try {
    if (raw instanceof Uint8Array) {
      const text = textDecoder.decode(raw);
      obj = JSON.parse(text);
    } else if (typeof raw === "string") {
      obj = JSON.parse(raw);
    } else if (typeof raw === "object" && raw !== null) {
      obj = raw;
    } else {
      return { ok: false, error: "Telemetry payload must be JSON object, string, or Uint8Array" };
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return { ok: false, error: `Invalid telemetry JSON payload: ${msg}` };
  }

  if (typeof obj !== "object" || obj === null || Array.isArray(obj)) {
    return { ok: false, error: "Telemetry payload must be a JSON object" };
  }

  const record = obj as Record<string, unknown>;
  if (typeof record.sensorId !== "string" || record.sensorId.trim().length === 0) {
    return { ok: false, error: "Telemetry payload missing non-empty string 'sensorId'" };
  }
  if (typeof record.metric !== "string" || record.metric.trim().length === 0) {
    return { ok: false, error: "Telemetry payload missing non-empty string 'metric'" };
  }
  if (typeof record.value !== "number" || !Number.isFinite(record.value)) {
    return { ok: false, error: "Telemetry payload missing finite numeric 'value'" };
  }

  let ts: number;
  if (typeof record.ts === "number" && Number.isFinite(record.ts)) {
    ts = record.ts;
  } else if (typeof record.ts === "string") {
    const parsedTs = Date.parse(record.ts);
    if (!Number.isFinite(parsedTs)) {
      return { ok: false, error: "Telemetry payload has unparseable string 'ts'" };
    }
    ts = parsedTs;
  } else {
    return { ok: false, error: "Telemetry payload missing valid numeric or ISO-8601 'ts'" };
  }

  const payload: TelemetryPayload = {
    sensorId: record.sensorId,
    metric: record.metric,
    value: record.value,
    ts,
  };

  if (typeof record.unit === "string") {
    payload.unit = record.unit;
  }
  if (typeof record.tags === "object" && record.tags !== null && !Array.isArray(record.tags)) {
    const cleanTags: Record<string, string> = {};
    for (const [k, v] of Object.entries(record.tags as Record<string, unknown>)) {
      if (typeof v === "string") {
        cleanTags[k] = v;
      }
    }
    payload.tags = cleanTags;
  }

  return { ok: true, value: payload };
}

function validateRule(rule: TelemetryRule): void {
  if (!rule.id || typeof rule.id !== "string") {
    throw new MqttRuleError("Rule must have a non-empty string 'id'");
  }
  const filterCheck = validateTopicFilter(rule.topicFilter);
  if (!filterCheck.valid) {
    throw new MqttRuleError(`Rule '${rule.id}' has invalid topicFilter: ${filterCheck.reason}`);
  }
  const cond = rule.condition;
  if (!cond) {
    throw new MqttRuleError(`Rule '${rule.id}' is missing 'condition'`);
  }
  if (cond.operator === "between" || cond.operator === "outside") {
    if (
      typeof cond.min !== "number" ||
      !Number.isFinite(cond.min) ||
      typeof cond.max !== "number" ||
      !Number.isFinite(cond.max) ||
      cond.min > cond.max
    ) {
      throw new MqttRuleError(
        `Rule '${rule.id}' operator '${cond.operator}' requires finite min <= max`,
      );
    }
  } else if (typeof cond.value !== "number" || !Number.isFinite(cond.value)) {
    throw new MqttRuleError(
      `Rule '${rule.id}' operator '${cond.operator}' requires finite numeric 'value'`,
    );
  }
  if (rule.window) {
    if (!Number.isFinite(rule.window.sizeMs) || rule.window.sizeMs < 0) {
      throw new MqttRuleError(`Rule '${rule.id}' window.sizeMs must be >= 0`);
    }
    if (
      rule.window.minSamples !== undefined &&
      (!Number.isInteger(rule.window.minSamples) || rule.window.minSamples < 1)
    ) {
      throw new MqttRuleError(`Rule '${rule.id}' window.minSamples must be >= 1`);
    }
    if (
      rule.window.maxSamples !== undefined &&
      (!Number.isInteger(rule.window.maxSamples) || rule.window.maxSamples < 1)
    ) {
      throw new MqttRuleError(`Rule '${rule.id}' window.maxSamples must be >= 1`);
    }
  }
}

function matchesSelector(selector: string | string[] | undefined, actual: string): boolean {
  if (selector === undefined) return true;
  if (Array.isArray(selector)) return selector.includes(actual);
  return selector === actual;
}

export function evaluateCondition(
  condition: RuleCondition,
  actual: number,
): { passed: boolean; description: string } {
  switch (condition.operator) {
    case "gt": {
      const target = condition.value!;
      return { passed: actual > target, description: `${actual} > ${target}` };
    }
    case "gte": {
      const target = condition.value!;
      return { passed: actual >= target, description: `${actual} >= ${target}` };
    }
    case "lt": {
      const target = condition.value!;
      return { passed: actual < target, description: `${actual} < ${target}` };
    }
    case "lte": {
      const target = condition.value!;
      return { passed: actual <= target, description: `${actual} <= ${target}` };
    }
    case "eq": {
      const target = condition.value!;
      return { passed: actual === target, description: `${actual} == ${target}` };
    }
    case "neq": {
      const target = condition.value!;
      return { passed: actual !== target, description: `${actual} != ${target}` };
    }
    case "between": {
      const min = condition.min!;
      const max = condition.max!;
      return {
        passed: actual >= min && actual <= max,
        description: `${actual} in [${min}, ${max}]`,
      };
    }
    case "outside": {
      const min = condition.min!;
      const max = condition.max!;
      return {
        passed: actual < min || actual > max,
        description: `${actual} outside [${min}, ${max}]`,
      };
    }
  }
}

function computeAggregate(samples: WindowSample[], aggregation: WindowAggregation): number {
  if (samples.length === 0) return 0;

  switch (aggregation) {
    case "count":
      return samples.length;
    case "sum": {
      let total = 0;
      for (const s of samples) total += s.value;
      return total;
    }
    case "avg": {
      let total = 0;
      for (const s of samples) total += s.value;
      return total / samples.length;
    }
    case "min": {
      let m = samples[0].value;
      for (let i = 1; i < samples.length; i += 1) {
        if (samples[i].value < m) m = samples[i].value;
      }
      return m;
    }
    case "max": {
      let m = samples[0].value;
      for (let i = 1; i < samples.length; i += 1) {
        if (samples[i].value > m) m = samples[i].value;
      }
      return m;
    }
    case "delta":
      return samples[samples.length - 1].value - samples[0].value;
    case "rateOfChange": {
      const first = samples[0];
      const last = samples[samples.length - 1];
      const dtMs = last.ts - first.ts;
      if (dtMs <= 0) return 0;
      return (last.value - first.value) / (dtMs / 1000);
    }
  }
}

export type PublishInput =
  | PublishPacket
  | {
      topic: string;
      payload: Uint8Array | string | Record<string, unknown>;
    };

export class TelemetryRuleEngine {
  private readonly rules: TelemetryRule[];
  private readonly series = new Map<string, RuleSeriesState>();

  constructor(rules: TelemetryRule[]) {
    for (const rule of rules) {
      validateRule(rule);
    }
    this.rules = rules.slice();
  }

  reset(): void {
    this.series.clear();
  }

  evaluatePacket(input: PublishInput): PacketEvaluationOutcome {
    const parsed = parseTelemetryPayload(input.payload);
    if (!parsed.ok) {
      return {
        topic: input.topic,
        parsed: false,
        parseError: parsed.error,
        matches: [],
        triggeredCount: 0,
      };
    }

    const telemetry = parsed.value;
    const matches: RuleMatchEvent[] = [];
    let triggeredCount = 0;

    for (const rule of this.rules) {
      if (rule.enabled === false) continue;

      const topicCheck = evaluateTopicMatch(rule.topicFilter, input.topic);
      if (!topicCheck.valid || !topicCheck.matched) continue;
      if (!matchesSelector(rule.sensorId, telemetry.sensorId)) continue;
      if (!matchesSelector(rule.metric, telemetry.metric)) continue;

      const severity: RuleSeverity = rule.severity ?? "warning";
      const seriesKey = `${rule.id}::${telemetry.sensorId}::${telemetry.metric}`;
      let state = this.series.get(seriesKey);
      if (!state) {
        state = { samples: [], maxTs: telemetry.ts };
        this.series.set(seriesKey, state);
      }

      let evaluatedValue = telemetry.value;
      let sampleCount = 1;
      let aggregation: WindowAggregation | undefined;

      if (rule.window) {
        aggregation = rule.window.aggregation;
        state.samples.push({ ts: telemetry.ts, value: telemetry.value });
        if (telemetry.ts > state.maxTs) {
          state.maxTs = telemetry.ts;
        } else if (state.samples.length > 1) {
          state.samples.sort((a, b) => a.ts - b.ts);
        }

        const cutoff = state.maxTs - rule.window.sizeMs;
        while (state.samples.length > 0 && state.samples[0].ts < cutoff) {
          state.samples.shift();
        }
        const maxSamples = rule.window.maxSamples ?? DEFAULT_MAX_WINDOW_SAMPLES;
        if (state.samples.length > maxSamples) {
          state.samples.splice(0, state.samples.length - maxSamples);
        }

        sampleCount = state.samples.length;
        const minSamples = rule.window.minSamples ?? 1;
        if (sampleCount < minSamples) {
          matches.push({
            ruleId: rule.id,
            ...(rule.name ? { ruleName: rule.name } : {}),
            severity,
            triggered: false,
            topic: input.topic,
            sensorId: telemetry.sensorId,
            metric: telemetry.metric,
            rawValue: telemetry.value,
            evaluatedValue,
            aggregation,
            sampleCount,
            ts: telemetry.ts,
            reason: `Insufficient window samples (${sampleCount}/${minSamples})`,
          });
          continue;
        }

        evaluatedValue = computeAggregate(state.samples, aggregation);
      }

      const condResult = evaluateCondition(rule.condition, evaluatedValue);
      let triggered = condResult.passed;
      let reason = condResult.passed
        ? `Condition met: ${condResult.description}`
        : `Condition not met: ${condResult.description}`;

      if (triggered && rule.cooldownMs !== undefined && rule.cooldownMs > 0) {
        if (
          state.lastTriggeredTs !== undefined &&
          telemetry.ts - state.lastTriggeredTs < rule.cooldownMs
        ) {
          triggered = false;
          reason = `Suppressed by cooldown (${rule.cooldownMs}ms)`;
        }
      }

      if (triggered) {
        state.lastTriggeredTs = telemetry.ts;
        triggeredCount += 1;
      }

      matches.push({
        ruleId: rule.id,
        ...(rule.name ? { ruleName: rule.name } : {}),
        severity,
        triggered,
        topic: input.topic,
        sensorId: telemetry.sensorId,
        metric: telemetry.metric,
        rawValue: telemetry.value,
        evaluatedValue,
        ...(aggregation ? { aggregation } : {}),
        sampleCount,
        ts: telemetry.ts,
        reason,
      });
    }

    return {
      topic: input.topic,
      parsed: true,
      payload: telemetry,
      matches,
      triggeredCount,
    };
  }

  evaluateFrame(
    frame: Uint8Array,
    options?: PacketCodecOptions,
  ): PacketEvaluationOutcome | null {
    const packet = decodePacket(frame, options);
    if (packet.type !== "PUBLISH") {
      return null;
    }
    return this.evaluatePacket(packet);
  }

  evaluateBatch(inputs: PublishInput[]): RuleEngineSummary {
    const outcomes: PacketEvaluationOutcome[] = [];
    let parsedPackets = 0;
    let invalidPackets = 0;
    let triggeredAlerts = 0;

    for (const item of inputs) {
      const outcome = this.evaluatePacket(item);
      outcomes.push(outcome);
      if (outcome.parsed) {
        parsedPackets += 1;
      } else {
        invalidPackets += 1;
      }
      triggeredAlerts += outcome.triggeredCount;
    }

    return {
      totalPackets: inputs.length,
      parsedPackets,
      invalidPackets,
      evaluatedRules: this.rules.filter((r) => r.enabled !== false).length,
      triggeredAlerts,
      outcomes,
    };
  }
}

export function createRuleEngine(rules: TelemetryRule[]): TelemetryRuleEngine {
  return new TelemetryRuleEngine(rules);
}

export function evaluateRules(
  rules: TelemetryRule[],
  inputs: PublishInput[],
): RuleEngineSummary {
  const engine = new TelemetryRuleEngine(rules);
  return engine.evaluateBatch(inputs);
}
