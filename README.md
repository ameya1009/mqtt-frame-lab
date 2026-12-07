# mqtt-frame-lab

Clean-room **Node.js v26.14.0 + TypeScript** MQTT v3.1.1 / v5.0 binary control packet codec, spec-compliant topic filter/name matcher, and IoT telemetry rule evaluation engine with **zero runtime npm dependencies**.

## Features

- **Binary MQTT Packet Codec (`src/packetCodec.ts`):**
  - Encodes and decodes 9 MQTT control packet types over `Uint8Array`: `CONNECT`, `CONNACK`, `PUBLISH`, `PUBACK`, `SUBSCRIBE`, `SUBACK`, `PINGREQ`, `PINGRESP`, `DISCONNECT`.
  - Supports explicit `protocolVersion: 4 | 5` (MQTT v3.1.1 defaults to `4` for non-`CONNECT` decoding; `CONNECT` reads `protocolLevel` byte `4` or `5` directly from wire).
  - Canonical variable-byte integer codec (`0..268,435,455`) that rejects overlong/non-canonical encodings, `>4`-byte varints, and truncated buffers.
  - MQTT v5.0 variable-byte Properties encoding/decoding (`contentType`, `messageExpiryInterval`, `responseTopic`, `correlationData`, `sessionExpiryInterval`, `assignedClientIdentifier`, `receiveMaximum`, `reasonString`, `userProperties`, `subscriptionIdentifier`, etc.) and conditional reason codes on `PUBACK` and `DISCONNECT`.
  - Enforces QoS 0 (no Packet Identifier, `DUP=0`) vs QoS 1/2 (required 2-byte Packet Identifier `1..65535`) on `PUBLISH`, fixed `0` Remaining Length on `PINGREQ`/`PINGRESP`, and UTF-8 / fixed-header flag validation.
- **MQTT Topic Validator & Matcher (`src/topicMatcher.ts`):**
  - Validates MQTT Topic Names (rejects wildcards `+`/`#`, null `\u0000`, and empty or `>65535`-byte names) and Topic Filters (`+` single-level and `#` multi-level terminal wildcard rules).
  - Enforces MQTT §4.7.2 `$SYS/` system-topic separation (`#` and leading `+/...` do not match topics beginning with `$`).
- **Telemetry Rule Evaluator (`src/ruleEngine.ts`):**
  - Evaluates JSON telemetry payloads (`sensorId`, `metric`, `value`, `ts`) from decoded `PUBLISH` frames or JSON batches.
  - Supports threshold operators (`gt`, `gte`, `lt`, `lte`, `eq`, `neq`, `between`, `outside`), bounded sliding-window aggregations (`avg`, `min`, `max`, `sum`, `count`, `delta`, `rateOfChange`), `minSamples`, and `cooldownMs` suppression.
- **CLI (`src/cli.ts`):**
  - `decode`, `encode`, `match`, and `eval-rules` subcommands runnable directly on Node.js via native TypeScript type-stripping (`amaro`).

## Project Layout

```text
mqtt-frame-lab/
├── .gitattributes
├── .gitignore
├── package.json
├── tsconfig.json
├── README.md
├── src/
│   ├── types.ts
│   ├── packetCodec.ts
│   ├── topicMatcher.ts
│   ├── ruleEngine.ts
│   └── cli.ts
└── tests/
    ├── packetCodec.test.ts
    ├── topicMatcher.test.ts
    └── ruleEngine.test.ts
```

## Quick Start & CLI Usage

Requires **Node.js `>=24.0.0`** (verified on **Node.js `v26.14.0`**). Zero `npm install` needed.

```powershell
# Run full test suite
node --test tests/*.test.ts

# Encode an MQTT PUBLISH packet
node src/cli.ts encode --type PUBLISH --topic "plant/unit-1/temp" --payload '{"sensorId":"s-101","metric":"temperature","value":86.5,"ts":1700000000000}' --qos 1 --packet-id 12 --version 5

# Decode a hex MQTT frame
node src/cli.ts decode 30070003612f626869 --json

# Match a topic filter against a topic name
node src/cli.ts match "plant/+/temp" "plant/unit-1/temp"

# Evaluate telemetry rules against a JSON packet batch
node src/cli.ts eval-rules --rules rules.json --packets packets.json
```

## Verification Results

Observed on **Node.js `v26.14.0`**:

- `node --test tests/*.test.ts`: **16 tests, 7 suites, 16 passed, 0 failed** (`packetCodec.test.ts`, `topicMatcher.test.ts`, `ruleEngine.test.ts`).
- `node src/cli.ts decode 30070003612f626869 --json`: decoded QoS 0 `PUBLISH` on topic `"a/b"` with payload `"hi"` (`6869`).
- `node src/cli.ts match "plant/+/temp" "plant/unit-1/temp"`: `MATCH: 'plant/+/temp' matches 'plant/unit-1/temp'` (exit code `0`).
- `node src/cli.ts eval-rules`: evaluated 2 packets (`plant/unit-1/temp` and `$SYS/broker/temp`) against 1 rule (`plant/+/temp`), triggering 1 `[CRITICAL]` alert on `plant/unit-1/temp` while excluding `$SYS/broker/temp`.
