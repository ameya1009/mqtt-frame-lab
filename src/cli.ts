import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { decodePacket, encodePacket, fromHex, toHex } from "./packetCodec.ts";
import { createRuleEngine } from "./ruleEngine.ts";
import type { PublishInput } from "./ruleEngine.ts";
import { evaluateTopicMatch } from "./topicMatcher.ts";
import type {
  MqttPacket,
  MqttProperties,
  PacketType,
  ProtocolVersion,
  QoSLevel,
  SubscriptionTopic,
  TelemetryRule,
} from "./types.ts";

const utf8Decoder = new TextDecoder("utf-8", { fatal: false });
const utf8Encoder = new TextEncoder();

interface ParsedArgs {
  command?: string;
  positionals: string[];
  flags: Map<string, string | boolean>;
}

function parseArgs(argv: string[]): ParsedArgs {
  const positionals: string[] = [];
  const flags = new Map<string, string | boolean>();

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") {
      for (let j = i + 1; j < argv.length; j += 1) {
        positionals.push(argv[j]);
      }
      break;
    }
    if (token.startsWith("--")) {
      const eqIdx = token.indexOf("=");
      if (eqIdx !== -1) {
        flags.set(token.slice(2, eqIdx), token.slice(eqIdx + 1));
      } else {
        const key = token.slice(2);
        const next = argv[i + 1];
        if (next !== undefined && !next.startsWith("-")) {
          flags.set(key, next);
          i += 1;
        } else {
          flags.set(key, true);
        }
      }
    } else if (token === "-h") {
      flags.set("help", true);
    } else {
      positionals.push(token);
    }
  }

  return {
    command: positionals[0],
    positionals: positionals.slice(1),
    flags,
  };
}

function parseProtocolVersionFlag(flags: Map<string, string | boolean>): ProtocolVersion | undefined {
  const raw = flags.get("version");
  if (raw === undefined || raw === false) return undefined;
  if (raw === true) {
    throw new Error("--version requires value 4 or 5");
  }
  const num = Number(raw);
  if (num !== 4 && num !== 5) {
    throw new Error(`Invalid --version '${raw}': expected 4 or 5`);
  }
  return num;
}

function serializeForJson(value: unknown): unknown {
  if (value instanceof Uint8Array) {
    return {
      hex: toHex(value),
      utf8: utf8Decoder.decode(value),
      byteLength: value.byteLength,
    };
  }
  if (Array.isArray(value)) {
    return value.map(serializeForJson);
  }
  if (typeof value === "object" && value !== null) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      if (v !== undefined) {
        out[k] = serializeForJson(v);
      }
    }
    return out;
  }
  return value;
}

function coerceBytes(val: unknown): Uint8Array {
  if (val instanceof Uint8Array) return val;
  if (typeof val === "string") return utf8Encoder.encode(val);
  if (Array.isArray(val)) return Uint8Array.from(val.map((n) => Number(n)));
  if (typeof val === "object" && val !== null) {
    const rec = val as Record<string, unknown>;
    if (typeof rec.hex === "string") return fromHex(rec.hex);
    if (typeof rec.utf8 === "string") return utf8Encoder.encode(rec.utf8);
  }
  throw new Error("Unable to convert field into Uint8Array bytes");
}

function hydratePacketFromJson(raw: Record<string, unknown>, versionFlag?: ProtocolVersion): MqttPacket {
  const type = String(raw.type ?? "").toUpperCase() as PacketType;
  const version = (raw.protocolVersion as ProtocolVersion | undefined) ?? versionFlag ?? 4;

  switch (type) {
    case "CONNECT": {
      const willRaw = raw.will as Record<string, unknown> | undefined;
      return {
        type: "CONNECT",
        protocolName: "MQTT",
        protocolVersion: version,
        cleanStart: Boolean(raw.cleanStart ?? true),
        keepAlive: Number(raw.keepAlive ?? 60),
        clientId: String(raw.clientId ?? "mqtt-frame-lab-client"),
        ...(willRaw
          ? {
              will: {
                topic: String(willRaw.topic),
                payload: coerceBytes(willRaw.payload ?? ""),
                qos: Number(willRaw.qos ?? 0) as QoSLevel,
                retain: Boolean(willRaw.retain ?? false),
                ...(willRaw.properties ? { properties: willRaw.properties as MqttProperties } : {}),
              },
            }
          : {}),
        ...(raw.username !== undefined ? { username: String(raw.username) } : {}),
        ...(raw.password !== undefined ? { password: coerceBytes(raw.password) } : {}),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
      };
    }
    case "CONNACK":
      return {
        type: "CONNACK",
        protocolVersion: version,
        sessionPresent: Boolean(raw.sessionPresent ?? false),
        reasonCode: Number(raw.reasonCode ?? 0),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
      };
    case "PUBLISH":
      return {
        type: "PUBLISH",
        protocolVersion: version,
        dup: Boolean(raw.dup ?? false),
        qos: Number(raw.qos ?? 0) as QoSLevel,
        retain: Boolean(raw.retain ?? false),
        topic: String(raw.topic ?? ""),
        ...(raw.packetId !== undefined ? { packetId: Number(raw.packetId) } : {}),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
        payload: coerceBytes(raw.payload ?? ""),
      };
    case "PUBACK":
      return {
        type: "PUBACK",
        protocolVersion: version,
        packetId: Number(raw.packetId),
        ...(raw.reasonCode !== undefined ? { reasonCode: Number(raw.reasonCode) } : {}),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
      };
    case "SUBSCRIBE":
      return {
        type: "SUBSCRIBE",
        protocolVersion: version,
        packetId: Number(raw.packetId),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
        subscriptions: Array.isArray(raw.subscriptions)
          ? (raw.subscriptions as SubscriptionTopic[])
          : [],
      };
    case "SUBACK":
      return {
        type: "SUBACK",
        protocolVersion: version,
        packetId: Number(raw.packetId),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
        reasonCodes: Array.isArray(raw.reasonCodes) ? raw.reasonCodes.map(Number) : [],
      };
    case "PINGREQ":
      return { type: "PINGREQ", protocolVersion: version };
    case "PINGRESP":
      return { type: "PINGRESP", protocolVersion: version };
    case "DISCONNECT":
      return {
        type: "DISCONNECT",
        protocolVersion: version,
        ...(raw.reasonCode !== undefined ? { reasonCode: Number(raw.reasonCode) } : {}),
        ...(raw.properties ? { properties: raw.properties as MqttProperties } : {}),
      };
    default:
      throw new Error(`Unsupported packet type '${String(raw.type)}'`);
  }
}

function handleDecode(args: ParsedArgs): number {
  const hexArg = args.positionals[0];
  if (!hexArg) {
    console.error("Usage: mqtt-frame-lab decode <hex> [--version 4|5] [--json]");
    return 1;
  }
  const version = parseProtocolVersionFlag(args.flags);
  const bytes = fromHex(hexArg);
  const packet = decodePacket(bytes, version ? { protocolVersion: version } : undefined);
  const asJson = Boolean(args.flags.get("json"));

  if (asJson) {
    console.log(JSON.stringify(serializeForJson(packet), null, 2));
  } else {
    console.log(`Packet: ${packet.type} (MQTT v${packet.protocolVersion === 5 ? "5.0" : "3.1.1"})`);
    console.log(JSON.stringify(serializeForJson(packet), null, 2));
  }
  return 0;
}

function handleEncode(args: ParsedArgs): number {
  const version = parseProtocolVersionFlag(args.flags);
  const asJson = Boolean(args.flags.get("json"));
  const inputFile = args.flags.get("input");
  const jsonInline = args.flags.get("json-payload");

  let rawPacket: Record<string, unknown>;
  if (typeof inputFile === "string") {
    rawPacket = JSON.parse(readFileSync(inputFile, "utf8")) as Record<string, unknown>;
  } else if (typeof jsonInline === "string") {
    rawPacket = JSON.parse(jsonInline) as Record<string, unknown>;
  } else {
    const typeFlag = args.flags.get("type");
    if (typeof typeFlag !== "string") {
      console.error(
        "Usage: mqtt-frame-lab encode --type <TYPE> [--topic <t> --payload <str> --qos 0|1|2 --packet-id <n>] | [--input <file.json>] [--version 4|5] [--json]",
      );
      return 1;
    }
    rawPacket = { type: typeFlag.toUpperCase() };
    if (typeof args.flags.get("topic") === "string") rawPacket.topic = args.flags.get("topic");
    if (typeof args.flags.get("payload") === "string") rawPacket.payload = args.flags.get("payload");
    if (typeof args.flags.get("qos") === "string") rawPacket.qos = Number(args.flags.get("qos"));
    if (typeof args.flags.get("packet-id") === "string") {
      rawPacket.packetId = Number(args.flags.get("packet-id"));
    }
    if (typeof args.flags.get("client-id") === "string") {
      rawPacket.clientId = args.flags.get("client-id");
    }
    if (typeof args.flags.get("reason-code") === "string") {
      rawPacket.reasonCode = Number(args.flags.get("reason-code"));
    }
    if (args.flags.get("retain") === true) rawPacket.retain = true;
    if (args.flags.get("dup") === true) rawPacket.dup = true;
    if (args.flags.get("clean-start") !== undefined) {
      rawPacket.cleanStart = args.flags.get("clean-start") !== "false";
    }
  }

  const packet = hydratePacketFromJson(rawPacket, version);
  const frame = encodePacket(packet, version ? { protocolVersion: version } : undefined);
  const hex = toHex(frame);

  if (asJson) {
    console.log(
      JSON.stringify(
        {
          type: packet.type,
          protocolVersion: packet.protocolVersion ?? version ?? 4,
          byteLength: frame.byteLength,
          hex,
        },
        null,
        2,
      ),
    );
  } else {
    console.log(hex);
  }
  return 0;
}

function handleMatch(args: ParsedArgs): number {
  const [filter, topic] = args.positionals;
  if (!filter || !topic) {
    console.error("Usage: mqtt-frame-lab match <filter> <topic> [--json]");
    return 1;
  }
  const result = evaluateTopicMatch(filter, topic);
  const asJson = Boolean(args.flags.get("json"));

  if (asJson) {
    console.log(JSON.stringify({ filter, topic, ...result }, null, 2));
  } else if (!result.valid) {
    console.error(`INVALID: ${result.reason}`);
  } else {
    console.log(result.matched ? `MATCH: '${filter}' matches '${topic}'` : `NO MATCH: '${filter}' does not match '${topic}'`);
  }

  return result.valid && result.matched ? 0 : 1;
}

function handleEvalRules(args: ParsedArgs): number {
  const rulesPath = args.flags.get("rules");
  const packetsPath = args.flags.get("packets");
  const version = parseProtocolVersionFlag(args.flags) ?? 4;
  const asJson = Boolean(args.flags.get("json"));

  if (typeof rulesPath !== "string" || typeof packetsPath !== "string") {
    console.error(
      "Usage: mqtt-frame-lab eval-rules --rules <rules.json> --packets <packets.json> [--version 4|5] [--json]",
    );
    return 1;
  }

  const rulesRaw = JSON.parse(readFileSync(rulesPath, "utf8")) as TelemetryRule[];
  const packetsRaw = JSON.parse(readFileSync(packetsPath, "utf8")) as Array<
    string | { hex?: string; topic?: string; payload?: unknown }
  >;

  const engine = createRuleEngine(rulesRaw);
  const inputs: PublishInput[] = [];

  for (const entry of packetsRaw) {
    if (typeof entry === "string") {
      const decoded = decodePacket(fromHex(entry), { protocolVersion: version });
      if (decoded.type === "PUBLISH") {
        inputs.push(decoded);
      }
    } else if (typeof entry === "object" && entry !== null) {
      if (typeof entry.hex === "string") {
        const decoded = decodePacket(fromHex(entry.hex), { protocolVersion: version });
        if (decoded.type === "PUBLISH") {
          inputs.push(decoded);
        }
      } else if (typeof entry.topic === "string" && entry.payload !== undefined) {
        inputs.push({
          topic: entry.topic,
          payload:
            entry.payload instanceof Uint8Array ||
            typeof entry.payload === "string" ||
            (typeof entry.payload === "object" && entry.payload !== null)
              ? (entry.payload as Uint8Array | string | Record<string, unknown>)
              : String(entry.payload),
        });
      } else {
        throw new Error("Packet entry must be hex string, { hex }, or { topic, payload }");
      }
    }
  }

  const summary = engine.evaluateBatch(inputs);

  if (asJson) {
    console.log(JSON.stringify(serializeForJson(summary), null, 2));
  } else {
    console.log(
      `Evaluated ${summary.totalPackets} packets (${summary.parsedPackets} valid, ${summary.invalidPackets} invalid) against ${summary.evaluatedRules} rules -> ${summary.triggeredAlerts} alert(s) triggered`,
    );
    for (const outcome of summary.outcomes) {
      for (const m of outcome.matches) {
        if (m.triggered) {
          console.log(
            `[${m.severity.toUpperCase()}] ${m.ruleId} | ${m.topic} | ${m.sensorId}.${m.metric}=${m.evaluatedValue} (${m.reason})`,
          );
        }
      }
    }
  }
  return 0;
}

function printHelp(): void {
  console.log(`mqtt-frame-lab — Clean-room MQTT v3.1.1 / v5.0 frame codec, topic matcher & rule engine

Commands:
  decode <hex> [--version 4|5] [--json]
  encode --type <TYPE> [--topic <t> --payload <str> --qos 0|1|2 --packet-id <n>] [--input <file.json>] [--version 4|5] [--json]
  match <filter> <topic> [--json]
  eval-rules --rules <rules.json> --packets <packets.json> [--version 4|5] [--json]`);
}

export function runCli(argv: string[]): number {
  const parsed = parseArgs(argv);
  if (parsed.flags.get("help") === true || !parsed.command) {
    printHelp();
    return parsed.command ? 0 : 1;
  }

  try {
    switch (parsed.command) {
      case "decode":
        return handleDecode(parsed);
      case "encode":
        return handleEncode(parsed);
      case "match":
        return handleMatch(parsed);
      case "eval-rules":
        return handleEvalRules(parsed);
      default:
        console.error(`Unknown command '${parsed.command}'. Run with --help for usage.`);
        return 1;
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    console.error(`Error: ${msg}`);
    return 1;
  }
}

const isEntrypoint =
  process.argv[1] !== undefined &&
  import.meta.url === pathToFileURL(process.argv[1]).href;

if (isEntrypoint) {
  process.exitCode = runCli(process.argv.slice(2));
}
