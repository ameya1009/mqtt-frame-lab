import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  decodePacket,
  decodeVarInt,
  encodePacket,
  encodeVarInt,
  fromHex,
  MAX_VARINT,
  MqttCodecError,
  toHex,
} from "../src/packetCodec.ts";
import type { MqttPacket } from "../src/types.ts";

const utf8 = (text: string): Uint8Array => new TextEncoder().encode(text);

describe("packetCodec — variable-byte integers", () => {
  it("encodes and decodes canonical 1..4 byte boundary values", () => {
    const cases: Array<[number, string]> = [
      [0, "00"],
      [127, "7f"],
      [128, "8001"],
      [16_383, "ff7f"],
      [16_384, "808001"],
      [2_097_151, "ffff7f"],
      [2_097_152, "80808001"],
      [MAX_VARINT, "ffffff7f"],
    ];
    for (const [value, expectedHex] of cases) {
      const encoded = encodeVarInt(value);
      assert.equal(toHex(encoded), expectedHex);
      const decoded = decodeVarInt(encoded, 0);
      assert.equal(decoded.value, value);
      assert.equal(decoded.bytesRead, encoded.length);
    }
  });

  it("rejects out-of-bounds, overlong, >4-byte, and truncated varints", () => {
    assert.throws(() => encodeVarInt(-1), MqttCodecError);
    assert.throws(() => encodeVarInt(MAX_VARINT + 1), MqttCodecError);
    assert.throws(() => encodeVarInt(1.5), MqttCodecError);

    // Overlong non-canonical encodings (0 encoded as 2 bytes, 1 encoded as 2 bytes)
    assert.throws(() => decodeVarInt(fromHex("8000")), /non-canonical|overlong/i);
    assert.throws(() => decodeVarInt(fromHex("8100")), /non-canonical|overlong/i);

    // >4 bytes (continuation bit set on 4th byte)
    assert.throws(() => decodeVarInt(fromHex("8080808001")), /exceeds maximum 4 bytes/i);

    // Truncated varint
    assert.throws(() => decodeVarInt(fromHex("80")), /Truncated/i);
  });
});

describe("packetCodec — MQTT v3.1.1 (protocolVersion 4) round-trips", () => {
  it("round-trips CONNECT v3.1.1 reading protocolLevel 4 directly from wire", () => {
    const pkt: MqttPacket = {
      type: "CONNECT",
      protocolName: "MQTT",
      protocolVersion: 4,
      cleanStart: true,
      keepAlive: 60,
      clientId: "esp32-node-01",
      will: {
        topic: "devices/esp32-node-01/status",
        payload: utf8("offline"),
        qos: 1,
        retain: true,
      },
      username: "telemetry",
      password: utf8("secret"),
    };
    const wire = encodePacket(pkt);
    // Decode without passing protocolVersion option; CONNECT reads byte 4 from wire
    const decoded = decodePacket(wire);
    assert.equal(decoded.type, "CONNECT");
    if (decoded.type !== "CONNECT") throw new Error("unreachable");
    assert.equal(decoded.protocolVersion, 4);
    assert.equal(decoded.cleanStart, true);
    assert.equal(decoded.keepAlive, 60);
    assert.equal(decoded.clientId, "esp32-node-01");
    assert.equal(decoded.will?.topic, "devices/esp32-node-01/status");
    assert.deepEqual(decoded.will?.payload, utf8("offline"));
    assert.equal(decoded.will?.qos, 1);
    assert.equal(decoded.will?.retain, true);
    assert.equal(decoded.username, "telemetry");
    assert.deepEqual(decoded.password, utf8("secret"));
  });

  it("round-trips CONNACK, PUBLISH QoS 0/1/2, PUBACK, SUBSCRIBE, SUBACK, PINGREQ, PINGRESP, DISCONNECT in v3.1.1", () => {
    const packets: MqttPacket[] = [
      { type: "CONNACK", protocolVersion: 4, sessionPresent: true, reasonCode: 0 },
      {
        type: "PUBLISH",
        protocolVersion: 4,
        dup: false,
        qos: 0,
        retain: true,
        topic: "sensors/temp/room1",
        payload: utf8('{"value":24.5}'),
      },
      {
        type: "PUBLISH",
        protocolVersion: 4,
        dup: true,
        qos: 1,
        retain: false,
        topic: "sensors/temp/room1",
        packetId: 42,
        payload: utf8("alert"),
      },
      { type: "PUBACK", protocolVersion: 4, packetId: 42 },
      {
        type: "SUBSCRIBE",
        protocolVersion: 4,
        packetId: 7,
        subscriptions: [
          { topicFilter: "sensors/+/room1", qos: 1 },
          { topicFilter: "alerts/#", qos: 2 },
        ],
      },
      { type: "SUBACK", protocolVersion: 4, packetId: 7, reasonCodes: [0x01, 0x02] },
      { type: "PINGREQ", protocolVersion: 4 },
      { type: "PINGRESP", protocolVersion: 4 },
      { type: "DISCONNECT", protocolVersion: 4 },
    ];

    for (const pkt of packets) {
      const wire = encodePacket(pkt);
      // Default decodePacket without options defaults to protocolVersion 4
      const decoded = decodePacket(wire);
      assert.deepEqual(decoded, pkt);
    }

    // Verify exact PINGREQ / PINGRESP wire bytes
    assert.equal(toHex(encodePacket({ type: "PINGREQ" })), "c000");
    assert.equal(toHex(encodePacket({ type: "PINGRESP" })), "d000");
  });

  it("enforces QoS 0 vs QoS 1/2 Packet Identifier rules on PUBLISH", () => {
    // QoS 0 with packetId must fail encode
    assert.throws(
      () =>
        encodePacket({
          type: "PUBLISH",
          dup: false,
          qos: 0,
          retain: false,
          topic: "a/b",
          packetId: 10,
          payload: utf8("x"),
        }),
      /QoS 0 must not include a Packet Identifier/i,
    );

    // QoS 1 without packetId must fail encode
    assert.throws(
      () =>
        encodePacket({
          type: "PUBLISH",
          dup: false,
          qos: 1,
          retain: false,
          topic: "a/b",
          payload: utf8("x"),
        }),
      /Packet Identifier/i,
    );

    // QoS 0 wire frame must NOT consume 2 bytes as packetId before payload
    const wire = encodePacket({
      type: "PUBLISH",
      dup: false,
      qos: 0,
      retain: false,
      topic: "a/b",
      payload: utf8("hi"),
    });
    // 0x30 (PUBLISH qos=0), remLen=7 (2 + 3 topic + 2 payload), 00 03 'a/b', 'hi'
    assert.equal(toHex(wire), "30070003612f626869");
    const decoded = decodePacket(wire);
    assert.equal(decoded.type, "PUBLISH");
    if (decoded.type !== "PUBLISH") throw new Error("unreachable");
    assert.equal(decoded.packetId, undefined);
    assert.deepEqual(decoded.payload, utf8("hi"));
  });
});

describe("packetCodec — MQTT v5.0 (protocolVersion 5) properties & reason codes", () => {
  it("round-trips CONNECT v5.0 with properties and Will properties", () => {
    const pkt: MqttPacket = {
      type: "CONNECT",
      protocolName: "MQTT",
      protocolVersion: 5,
      cleanStart: true,
      keepAlive: 30,
      clientId: "gw-v5-01",
      properties: {
        sessionExpiryInterval: 3600,
        receiveMaximum: 16,
        maximumPacketSize: 65_536,
        userProperties: [{ key: "region", value: "pune-west" }],
      },
      will: {
        topic: "gw/gw-v5-01/lwt",
        payload: utf8("disconnected"),
        qos: 1,
        retain: false,
        properties: {
          willDelayInterval: 15,
          contentType: "text/plain",
        },
      },
    };

    const wire = encodePacket(pkt);
    // CONNECT inspects wire level byte 5 directly even without options
    const decoded = decodePacket(wire);
    assert.deepEqual(decoded, pkt);
  });

  it("round-trips v5.0 CONNACK, PUBLISH, PUBACK (omitted & explicit reason codes), SUBSCRIBE, SUBACK, DISCONNECT", () => {
    const v5Packets: MqttPacket[] = [
      {
        type: "CONNACK",
        protocolVersion: 5,
        sessionPresent: false,
        reasonCode: 0x00,
        properties: {
          assignedClientIdentifier: "auto-123",
          serverKeepAlive: 45,
          retainAvailable: 1,
        },
      },
      {
        type: "PUBLISH",
        protocolVersion: 5,
        dup: false,
        qos: 2,
        retain: false,
        topic: "telemetry/lora/node7",
        packetId: 1024,
        properties: {
          payloadFormatIndicator: 1,
          messageExpiryInterval: 120,
          contentType: "application/json",
          responseTopic: "telemetry/lora/ack",
          correlationData: Uint8Array.from([0xde, 0xad, 0xbe, 0xef]),
          userProperties: [
            { key: "band", value: "433MHz" },
            { key: "rssi", value: "-78" },
          ],
        },
        payload: utf8('{"sensorId":"n7","metric":"temp","value":31.2,"ts":1700000000000}'),
      },
      {
        type: "PUBACK",
        protocolVersion: 5,
        packetId: 1024,
        reasonCode: 0x00,
      },
      {
        type: "PUBACK",
        protocolVersion: 5,
        packetId: 1025,
        reasonCode: 0x10,
        properties: { reasonString: "No matching subscribers" },
      },
      {
        type: "SUBSCRIBE",
        protocolVersion: 5,
        packetId: 88,
        properties: { subscriptionIdentifier: [42] },
        subscriptions: [
          {
            topicFilter: "telemetry/#",
            qos: 1,
            noLocal: true,
            retainAsPublished: true,
            retainHandling: 2,
          },
        ],
      },
      {
        type: "SUBACK",
        protocolVersion: 5,
        packetId: 88,
        properties: { reasonString: "Granted QoS 1" },
        reasonCodes: [0x01],
      },
      {
        type: "DISCONNECT",
        protocolVersion: 5,
        reasonCode: 0x04,
        properties: {
          sessionExpiryInterval: 0,
          reasonString: "Disconnect with Will",
        },
      },
    ];

    for (const pkt of v5Packets) {
      const wire = encodePacket(pkt, { protocolVersion: 5 });
      const decoded = decodePacket(wire, { protocolVersion: 5 });
      assert.deepEqual(decoded, pkt);
    }

    // Verify compact v5 PUBACK with reasonCode 0x00 omits reasonCode on wire (RemLen = 2)
    const compactPuback = encodePacket(
      { type: "PUBACK", protocolVersion: 5, packetId: 9, reasonCode: 0x00 },
      { protocolVersion: 5 },
    );
    assert.equal(toHex(compactPuback), "40020009");
    assert.deepEqual(decodePacket(compactPuback, { protocolVersion: 5 }), {
      type: "PUBACK",
      protocolVersion: 5,
      packetId: 9,
      reasonCode: 0x00,
    });
  });
});

describe("packetCodec — malformed & truncated packet rejection", () => {
  it("rejects truncated frames, trailing bytes, invalid flags, and non-zero PINGREQ length", () => {
    // Empty / 1-byte buffer
    assert.throws(() => decodePacket(new Uint8Array(0)), MqttCodecError);
    assert.throws(() => decodePacket(Uint8Array.from([0xc0])), MqttCodecError);

    // PINGREQ with non-zero Remaining Length
    assert.throws(() => decodePacket(fromHex("c00100")), /Remaining Length must be 0/i);
    assert.throws(() => decodePacket(fromHex("d00100")), /Remaining Length must be 0/i);

    // Truncated PUBLISH (declares 10 bytes, provides 4)
    assert.throws(() => decodePacket(fromHex("300a0003612f")), /Truncated/i);

    // Trailing garbage after valid PINGREQ
    assert.throws(() => decodePacket(fromHex("c000ff")), /Unexpected trailing bytes/i);

    // SUBSCRIBE with invalid fixed-header flags 0x00 (must be 0x02)
    assert.throws(() => decodePacket(fromHex("8006000100016100")), /Invalid fixed header flags/i);

    // PUBLISH with QoS 3 (reserved)
    assert.throws(() => decodePacket(fromHex("36050001616263")), /QoS 3 is reserved/i);

    // Invalid protocol level 3 in CONNECT
    assert.throws(
      () => decodePacket(fromHex("100c00044d5154540302003c0000")),
      /Unsupported MQTT protocol level/i,
    );
  });
});
