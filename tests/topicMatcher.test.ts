import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  evaluateTopicMatch,
  matchTopic,
  MqttTopicError,
  validateTopicFilter,
  validateTopicName,
} from "../src/topicMatcher.ts";

describe("topicMatcher — topic name and filter validation", () => {
  it("validates well-formed topic names and rejects wildcards or null characters", () => {
    assert.equal(validateTopicName("sensors/pune/node1/temp").valid, true);
    assert.equal(validateTopicName("/leading/slash").valid, true);
    assert.equal(validateTopicName("trailing/slash/").valid, true);

    assert.equal(validateTopicName("").valid, false);
    assert.equal(validateTopicName("sensors/+/temp").valid, false);
    assert.equal(validateTopicName("sensors/#").valid, false);
    assert.equal(validateTopicName("sensors/\u0000temp").valid, false);
  });

  it("validates spec-compliant topic filters and rejects malformed wildcards", () => {
    assert.equal(validateTopicFilter("#").valid, true);
    assert.equal(validateTopicFilter("sport/tennis/player1/#").valid, true);
    assert.equal(validateTopicFilter("+").valid, true);
    assert.equal(validateTopicFilter("+/+").valid, true);
    assert.equal(validateTopicFilter("/+").valid, true);
    assert.equal(validateTopicFilter("sport/+/player1/+").valid, true);

    // Malformed '#' positions
    assert.equal(validateTopicFilter("sport/tennis#").valid, false);
    assert.equal(validateTopicFilter("sport/#/ranking").valid, false);
    // Malformed '+' partial-level wildcards
    assert.equal(validateTopicFilter("sport/+tennis").valid, false);
    assert.equal(validateTopicFilter("sport/tennis+").valid, false);
    assert.equal(validateTopicFilter("++").valid, false);
    assert.equal(validateTopicFilter("").valid, false);
  });
});

describe("topicMatcher — MQTT matching & $SYS separation", () => {
  it("matches exact, '+', and '#' wildcards including parent level and leading slashes", () => {
    // Exact match
    assert.equal(matchTopic("a/b/c", "a/b/c"), true);
    assert.equal(matchTopic("a/b/c", "a/b/d"), false);

    // '#' includes parent level and arbitrary sub-levels (MQTT §4.7.1.2)
    assert.equal(matchTopic("sport/tennis/player1/#", "sport/tennis/player1"), true);
    assert.equal(matchTopic("sport/tennis/player1/#", "sport/tennis/player1/ranking"), true);
    assert.equal(
      matchTopic("sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon"),
      true,
    );
    assert.equal(matchTopic("sport/tennis/player1/#", "sport/tennis/player2"), false);

    // '+' single level & leading slash empty level (MQTT §4.7.1.3)
    assert.equal(matchTopic("sport/tennis/+", "sport/tennis/player1"), true);
    assert.equal(matchTopic("sport/tennis/+", "sport/tennis/player1/ranking"), false);
    assert.equal(matchTopic("+/+", "/finance"), true);
    assert.equal(matchTopic("/+", "/finance"), true);
    assert.equal(matchTopic("+", "/finance"), false);
    assert.equal(matchTopic("/+", "finance"), false);
  });

  it("enforces $SYS / leading-'$' system-topic separation rules", () => {
    // Leading wildcard filters MUST NOT match topics starting with '$'
    assert.equal(matchTopic("#", "$SYS/broker/clients/connected"), false);
    assert.equal(matchTopic("+/monitor/Clients", "$SYS/monitor/Clients"), false);
    assert.equal(matchTopic("+/+/Clients", "$SYS/monitor/Clients"), false);

    // Explicit '$SYS' prefix filters DO match '$SYS' topics
    assert.equal(matchTopic("$SYS/#", "$SYS/broker/clients/connected"), true);
    assert.equal(matchTopic("$SYS/monitor/+", "$SYS/monitor/Clients"), true);
    assert.equal(matchTopic("$SYS/#", "$SYS"), true);
  });

  it("throws MqttTopicError on invalid filter/topic in matchTopic and reports reason in evaluateTopicMatch", () => {
    assert.throws(() => matchTopic("sensors/#/temp", "sensors/a/temp"), MqttTopicError);
    assert.throws(() => matchTopic("sensors/#", "sensors/+/temp"), MqttTopicError);

    const invalid = evaluateTopicMatch("sensors/+temp", "sensors/room1");
    assert.equal(invalid.valid, false);
    assert.equal(invalid.matched, false);
    assert.match(invalid.reason ?? "", /entire topic level/i);
  });
});
