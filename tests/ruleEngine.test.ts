import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { encodePacket } from "../src/packetCodec.ts";
import { createRuleEngine, evaluateRules } from "../src/ruleEngine.ts";
import type { TelemetryRule } from "../src/types.ts";

const utf8 = (obj: unknown): Uint8Array =>
  new TextEncoder().encode(JSON.stringify(obj));

describe("ruleEngine — telemetry filter, threshold & window evaluation", () => {
  it("evaluates decoded binary PUBLISH frames against topic filters and threshold rules", () => {
    const rules: TelemetryRule[] = [
      {
        id: "high-temp",
        name: "High Temperature Alert",
        topicFilter: "plant/+/telemetry/#",
        metric: "temperature",
        condition: { operator: "gt", value: 75 },
        severity: "critical",
      },
      {
        id: "wildcard-sys-guard",
        topicFilter: "#",
        condition: { operator: "gt", value: 0 },
        severity: "info",
      },
    ];

    const engine = createRuleEngine(rules);

    const frame1 = encodePacket({
      type: "PUBLISH",
      dup: false,
      qos: 1,
      retain: false,
      topic: "plant/boiler-2/telemetry/core",
      packetId: 101,
      payload: utf8({
        sensorId: "th-02",
        metric: "temperature",
        value: 82.4,
        ts: 1_700_000_000_000,
      }),
    });

    const outcome1 = engine.evaluateFrame(frame1);
    assert.ok(outcome1 !== null);
    assert.equal(outcome1.parsed, true);
    assert.equal(outcome1.triggeredCount, 2);
    assert.equal(outcome1.matches[0].ruleId, "high-temp");
    assert.equal(outcome1.matches[0].triggered, true);
    assert.equal(outcome1.matches[0].severity, "critical");

    // $SYS topic must NOT trigger the "#" rule due to MQTT $SYS separation
    const sysFrame = encodePacket({
      type: "PUBLISH",
      dup: false,
      qos: 0,
      retain: false,
      topic: "$SYS/broker/load",
      payload: utf8({
        sensorId: "broker",
        metric: "cpu",
        value: 55,
        ts: 1_700_000_001_000,
      }),
    });
    const sysOutcome = engine.evaluateFrame(sysFrame);
    assert.ok(sysOutcome !== null);
    assert.equal(sysOutcome.triggeredCount, 0);
    assert.equal(sysOutcome.matches.length, 0);

    // Non-PUBLISH packet returns null cleanly
    const pingFrame = encodePacket({ type: "PINGREQ" });
    assert.equal(engine.evaluateFrame(pingFrame), null);
  });

  it("evaluates sliding-window averages, rateOfChange, minSamples, and cooldown suppression", () => {
    const rules: TelemetryRule[] = [
      {
        id: "avg-vibration",
        topicFilter: "machines/+/vibration",
        metric: "rms",
        window: { sizeMs: 10_000, aggregation: "avg", minSamples: 3 },
        condition: { operator: "gte", value: 5.0 },
        cooldownMs: 15_000,
        severity: "warning",
      },
      {
        id: "rapid-rise",
        topicFilter: "machines/+/vibration",
        metric: "rms",
        window: { sizeMs: 10_000, aggregation: "rateOfChange", minSamples: 2 },
        condition: { operator: "gt", value: 1.0 },
        severity: "critical",
      },
    ];

    const summary = evaluateRules(rules, [
      {
        topic: "machines/cnc-1/vibration",
        payload: { sensorId: "vib-1", metric: "rms", value: 2.0, ts: 1_000 },
      },
      {
        topic: "machines/cnc-1/vibration",
        payload: { sensorId: "vib-1", metric: "rms", value: 6.0, ts: 2_000 },
      },
      {
        topic: "machines/cnc-1/vibration",
        payload: { sensorId: "vib-1", metric: "rms", value: 7.0, ts: 3_000 },
      },
      {
        // Within 15_000ms cooldown for avg-vibration, should be suppressed
        topic: "machines/cnc-1/vibration",
        payload: { sensorId: "vib-1", metric: "rms", value: 9.0, ts: 4_000 },
      },
    ]);

    assert.equal(summary.totalPackets, 4);
    assert.equal(summary.parsedPackets, 4);

    // Sample 1: avg-vibration insufficient (1/3), rapid-rise insufficient (1/2)
    assert.equal(summary.outcomes[0].triggeredCount, 0);

    // Sample 2: avg-vibration insufficient (2/3), rapid-rise = (6-2)/1s = 4.0 > 1.0 -> triggered
    assert.equal(summary.outcomes[1].triggeredCount, 1);
    assert.equal(summary.outcomes[1].matches[1].ruleId, "rapid-rise");
    assert.equal(summary.outcomes[1].matches[1].evaluatedValue, 4);

    // Sample 3: avg-vibration = (2+6+7)/3 = 5.0 >= 5.0 -> triggered; rapid-rise = (7-2)/2s = 2.5 -> triggered
    assert.equal(summary.outcomes[2].triggeredCount, 2);
    assert.equal(summary.outcomes[2].matches[0].evaluatedValue, 5);

    // Sample 4: avg-vibration suppressed by cooldownMs=15000, rapid-rise triggers again
    assert.equal(summary.outcomes[3].matches[0].triggered, false);
    assert.match(summary.outcomes[3].matches[0].reason, /cooldown/i);
    assert.equal(summary.outcomes[3].matches[1].triggered, true);
  });

  it("reports malformed telemetry payloads cleanly without crashing batch evaluation", () => {
    const summary = evaluateRules(
      [
        {
          id: "voltage-out-of-range",
          topicFilter: "grid/+/voltage",
          condition: { operator: "outside", min: 210, max: 250 },
        },
      ],
      [
        { topic: "grid/sub-1/voltage", payload: "{bad json" },
        { topic: "grid/sub-1/voltage", payload: { sensorId: "v1", metric: "vac", value: "bad", ts: 10 } },
        { topic: "grid/sub-1/voltage", payload: { sensorId: "v1", metric: "vac", value: 198.5, ts: 20 } },
      ],
    );

    assert.equal(summary.totalPackets, 3);
    assert.equal(summary.parsedPackets, 1);
    assert.equal(summary.invalidPackets, 2);
    assert.equal(summary.triggeredAlerts, 1);
    assert.equal(summary.outcomes[0].parsed, false);
    assert.match(summary.outcomes[0].parseError ?? "", /Invalid telemetry JSON/i);
    assert.equal(summary.outcomes[2].matches[0].triggered, true);
  });
});
