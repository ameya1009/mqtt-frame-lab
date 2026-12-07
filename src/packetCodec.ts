import { validateTopicFilter, validateTopicName } from "./topicMatcher.ts";
import type {
  ConnackPacket,
  ConnectPacket,
  DisconnectPacket,
  MqttPacket,
  MqttProperties,
  PacketCodecOptions,
  PacketType,
  ProtocolVersion,
  PubackPacket,
  PublishPacket,
  QoSLevel,
  RetainHandling,
  SubackPacket,
  SubscribePacket,
  SubscriptionTopic,
  UserProperty,
} from "./types.ts";

export const MAX_VARINT = 268_435_455; // 0x0FFFFFFF

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

export class MqttCodecError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "MqttCodecError";
  }
}

const PACKET_TYPE_TO_CODE: Record<PacketType, number> = {
  CONNECT: 1,
  CONNACK: 2,
  PUBLISH: 3,
  PUBACK: 4,
  SUBSCRIBE: 8,
  SUBACK: 9,
  PINGREQ: 12,
  PINGRESP: 13,
  DISCONNECT: 14,
};

const CODE_TO_PACKET_TYPE: Record<number, PacketType> = {
  1: "CONNECT",
  2: "CONNACK",
  3: "PUBLISH",
  4: "PUBACK",
  8: "SUBSCRIBE",
  9: "SUBACK",
  12: "PINGREQ",
  13: "PINGRESP",
  14: "DISCONNECT",
};

export function toHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i += 1) {
    out += bytes[i].toString(16).padStart(2, "0");
  }
  return out;
}

export function fromHex(hex: string): Uint8Array {
  const cleaned = hex.replace(/\s+/g, "");
  if (cleaned.length === 0 || cleaned.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(cleaned)) {
    throw new MqttCodecError("Invalid hex string: expected even-length hexadecimal characters");
  }
  const out = new Uint8Array(cleaned.length / 2);
  for (let i = 0; i < out.length; i += 1) {
    out[i] = Number.parseInt(cleaned.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

export function encodeVarInt(value: number): Uint8Array {
  if (!Number.isInteger(value) || value < 0 || value > MAX_VARINT) {
    throw new MqttCodecError(
      `Variable byte integer out of bounds: expected integer 0..${MAX_VARINT}, got ${value}`,
    );
  }
  const bytes: number[] = [];
  let x = value;
  do {
    let encodedByte = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) {
      encodedByte |= 0x80;
    }
    bytes.push(encodedByte);
  } while (x > 0);
  return Uint8Array.from(bytes);
}

export function decodeVarInt(
  buffer: Uint8Array,
  offset = 0,
): { value: number; bytesRead: number } {
  let multiplier = 1;
  let value = 0;
  let bytesRead = 0;

  while (true) {
    if (offset + bytesRead >= buffer.length) {
      throw new MqttCodecError("Truncated variable byte integer");
    }
    const encodedByte = buffer[offset + bytesRead];
    bytesRead += 1;

    if (bytesRead > 1 && encodedByte === 0x00) {
      throw new MqttCodecError(
        "Malformed variable byte integer: non-canonical overlong encoding",
      );
    }

    value += (encodedByte & 0x7f) * multiplier;
    if ((encodedByte & 0x80) === 0) {
      break;
    }
    if (bytesRead >= 4) {
      throw new MqttCodecError(
        "Malformed variable byte integer: exceeds maximum 4 bytes",
      );
    }
    multiplier *= 128;
  }

  return { value, bytesRead };
}

class ByteWriter {
  private readonly chunks: number[] = [];

  writeByte(value: number): void {
    if (!Number.isInteger(value) || value < 0 || value > 0xff) {
      throw new MqttCodecError(`Byte value out of range 0..255: ${value}`);
    }
    this.chunks.push(value);
  }

  writeUint16(value: number): void {
    if (!Number.isInteger(value) || value < 0 || value > 0xffff) {
      throw new MqttCodecError(`Uint16 value out of range 0..65535: ${value}`);
    }
    this.chunks.push((value >>> 8) & 0xff, value & 0xff);
  }

  writeUint32(value: number): void {
    if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff) {
      throw new MqttCodecError(`Uint32 value out of range 0..4294967295: ${value}`);
    }
    this.chunks.push(
      (value >>> 24) & 0xff,
      (value >>> 16) & 0xff,
      (value >>> 8) & 0xff,
      value & 0xff,
    );
  }

  writeBytes(bytes: Uint8Array): void {
    for (let i = 0; i < bytes.length; i += 1) {
      this.chunks.push(bytes[i]);
    }
  }

  writeVarInt(value: number): void {
    this.writeBytes(encodeVarInt(value));
  }

  writeUtf8String(value: string): void {
    if (typeof value !== "string") {
      throw new MqttCodecError("Expected UTF-8 string");
    }
    if (value.includes("\u0000")) {
      throw new MqttCodecError("MQTT UTF-8 string must not contain null character U+0000");
    }
    if (/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(value)) {
      throw new MqttCodecError("MQTT UTF-8 string must not contain unpaired surrogates");
    }
    const encoded = textEncoder.encode(value);
    if (encoded.byteLength > 0xffff) {
      throw new MqttCodecError(
        `UTF-8 string exceeds 65535 byte limit (got ${encoded.byteLength})`,
      );
    }
    this.writeUint16(encoded.byteLength);
    this.writeBytes(encoded);
  }

  writeBinaryData(bytes: Uint8Array): void {
    if (!(bytes instanceof Uint8Array)) {
      throw new MqttCodecError("Expected Uint8Array for binary data");
    }
    if (bytes.byteLength > 0xffff) {
      throw new MqttCodecError(
        `Binary data exceeds 65535 byte limit (got ${bytes.byteLength})`,
      );
    }
    this.writeUint16(bytes.byteLength);
    this.writeBytes(bytes);
  }

  toUint8Array(): Uint8Array {
    return Uint8Array.from(this.chunks);
  }
}

class ByteReader {
  private readonly buffer: Uint8Array;
  private readonly limit: number;
  public offset: number;

  constructor(buffer: Uint8Array, offset = 0, limit = buffer.length) {
    this.buffer = buffer;
    this.offset = offset;
    this.limit = limit;
  }

  get remaining(): number {
    return this.limit - this.offset;
  }

  ensureAvailable(count: number, context: string): void {
    if (this.remaining < count) {
      throw new MqttCodecError(
        `Truncated ${context}: needed ${count} bytes, found ${this.remaining}`,
      );
    }
  }

  readByte(context = "byte"): number {
    this.ensureAvailable(1, context);
    const val = this.buffer[this.offset];
    this.offset += 1;
    return val;
  }

  readUint16(context = "uint16"): number {
    this.ensureAvailable(2, context);
    const val = (this.buffer[this.offset] << 8) | this.buffer[this.offset + 1];
    this.offset += 2;
    return val;
  }

  readUint32(context = "uint32"): number {
    this.ensureAvailable(4, context);
    const val =
      ((this.buffer[this.offset] << 24) >>> 0) +
      (this.buffer[this.offset + 1] << 16) +
      (this.buffer[this.offset + 2] << 8) +
      this.buffer[this.offset + 3];
    this.offset += 4;
    return val;
  }

  readBytes(count: number, context = "bytes"): Uint8Array {
    this.ensureAvailable(count, context);
    const slice = this.buffer.slice(this.offset, this.offset + count);
    this.offset += count;
    return slice;
  }

  readVarInt(): number {
    const view = this.buffer.subarray(0, this.limit);
    const { value, bytesRead } = decodeVarInt(view, this.offset);
    this.offset += bytesRead;
    return value;
  }

  readUtf8String(context = "UTF-8 string"): string {
    const len = this.readUint16(`${context} length`);
    const bytes = this.readBytes(len, context);
    let str: string;
    try {
      str = textDecoder.decode(bytes);
    } catch {
      throw new MqttCodecError(`Invalid UTF-8 encoding in ${context}`);
    }
    if (str.includes("\u0000")) {
      throw new MqttCodecError(`Invalid null character U+0000 in ${context}`);
    }
    return str;
  }

  readBinaryData(context = "binary data"): Uint8Array {
    const len = this.readUint16(`${context} length`);
    return this.readBytes(len, context);
  }
}

function assertPacketId(packetId: number | undefined, context: string): number {
  if (packetId === undefined || !Number.isInteger(packetId) || packetId < 1 || packetId > 0xffff) {
    throw new MqttCodecError(
      `${context} requires a valid Packet Identifier (1..65535), got ${packetId}`,
    );
  }
  return packetId;
}

function assertProtocolVersion(version: number | undefined): ProtocolVersion {
  if (version === undefined) return 4;
  if (version !== 4 && version !== 5) {
    throw new MqttCodecError(`Unsupported MQTT protocolVersion: ${version} (expected 4 or 5)`);
  }
  return version;
}

function resolveEncodeVersion(
  packetVersion: ProtocolVersion | undefined,
  optionsVersion: ProtocolVersion | undefined,
): ProtocolVersion {
  if (packetVersion !== undefined && optionsVersion !== undefined && packetVersion !== optionsVersion) {
    throw new MqttCodecError(
      `Conflicting protocolVersion: packet specifies ${packetVersion}, options specifies ${optionsVersion}`,
    );
  }
  return assertProtocolVersion(packetVersion ?? optionsVersion);
}

function hasAnyProperties(props?: MqttProperties): boolean {
  if (!props) return false;
  for (const key of Object.keys(props) as Array<keyof MqttProperties>) {
    const val = props[key];
    if (val === undefined) continue;
    if (Array.isArray(val) && val.length === 0) continue;
    return true;
  }
  return false;
}

function assertBinaryFlagValue(value: number, name: string): 0 | 1 {
  if (value !== 0 && value !== 1) {
    throw new MqttCodecError(`Property ${name} must be 0 or 1, got ${value}`);
  }
  return value;
}

function encodeProperties(props?: MqttProperties): Uint8Array {
  const body = new ByteWriter();
  if (props) {
    if (props.payloadFormatIndicator !== undefined) {
      body.writeByte(0x01);
      body.writeByte(assertBinaryFlagValue(props.payloadFormatIndicator, "payloadFormatIndicator"));
    }
    if (props.messageExpiryInterval !== undefined) {
      body.writeByte(0x02);
      body.writeUint32(props.messageExpiryInterval);
    }
    if (props.contentType !== undefined) {
      body.writeByte(0x03);
      body.writeUtf8String(props.contentType);
    }
    if (props.responseTopic !== undefined) {
      body.writeByte(0x08);
      body.writeUtf8String(props.responseTopic);
    }
    if (props.correlationData !== undefined) {
      body.writeByte(0x09);
      body.writeBinaryData(props.correlationData);
    }
    if (props.subscriptionIdentifier !== undefined) {
      for (const subId of props.subscriptionIdentifier) {
        if (!Number.isInteger(subId) || subId < 1 || subId > MAX_VARINT) {
          throw new MqttCodecError(`Invalid subscriptionIdentifier: ${subId}`);
        }
        body.writeByte(0x0b);
        body.writeVarInt(subId);
      }
    }
    if (props.sessionExpiryInterval !== undefined) {
      body.writeByte(0x11);
      body.writeUint32(props.sessionExpiryInterval);
    }
    if (props.assignedClientIdentifier !== undefined) {
      body.writeByte(0x12);
      body.writeUtf8String(props.assignedClientIdentifier);
    }
    if (props.serverKeepAlive !== undefined) {
      body.writeByte(0x13);
      body.writeUint16(props.serverKeepAlive);
    }
    if (props.authenticationMethod !== undefined) {
      body.writeByte(0x15);
      body.writeUtf8String(props.authenticationMethod);
    }
    if (props.authenticationData !== undefined) {
      body.writeByte(0x16);
      body.writeBinaryData(props.authenticationData);
    }
    if (props.requestProblemInformation !== undefined) {
      body.writeByte(0x17);
      body.writeByte(assertBinaryFlagValue(props.requestProblemInformation, "requestProblemInformation"));
    }
    if (props.willDelayInterval !== undefined) {
      body.writeByte(0x18);
      body.writeUint32(props.willDelayInterval);
    }
    if (props.requestResponseInformation !== undefined) {
      body.writeByte(0x19);
      body.writeByte(assertBinaryFlagValue(props.requestResponseInformation, "requestResponseInformation"));
    }
    if (props.responseInformation !== undefined) {
      body.writeByte(0x1a);
      body.writeUtf8String(props.responseInformation);
    }
    if (props.serverReference !== undefined) {
      body.writeByte(0x1c);
      body.writeUtf8String(props.serverReference);
    }
    if (props.reasonString !== undefined) {
      body.writeByte(0x1f);
      body.writeUtf8String(props.reasonString);
    }
    if (props.receiveMaximum !== undefined) {
      if (!Number.isInteger(props.receiveMaximum) || props.receiveMaximum < 1 || props.receiveMaximum > 0xffff) {
        throw new MqttCodecError(`Property receiveMaximum must be 1..65535, got ${props.receiveMaximum}`);
      }
      body.writeByte(0x21);
      body.writeUint16(props.receiveMaximum);
    }
    if (props.topicAliasMaximum !== undefined) {
      body.writeByte(0x22);
      body.writeUint16(props.topicAliasMaximum);
    }
    if (props.topicAlias !== undefined) {
      if (!Number.isInteger(props.topicAlias) || props.topicAlias < 1 || props.topicAlias > 0xffff) {
        throw new MqttCodecError(`Property topicAlias must be 1..65535, got ${props.topicAlias}`);
      }
      body.writeByte(0x23);
      body.writeUint16(props.topicAlias);
    }
    if (props.maximumQoS !== undefined) {
      body.writeByte(0x24);
      body.writeByte(assertBinaryFlagValue(props.maximumQoS, "maximumQoS"));
    }
    if (props.retainAvailable !== undefined) {
      body.writeByte(0x25);
      body.writeByte(assertBinaryFlagValue(props.retainAvailable, "retainAvailable"));
    }
    if (props.userProperties !== undefined) {
      for (const pair of props.userProperties) {
        body.writeByte(0x26);
        body.writeUtf8String(pair.key);
        body.writeUtf8String(pair.value);
      }
    }
    if (props.maximumPacketSize !== undefined) {
      if (!Number.isInteger(props.maximumPacketSize) || props.maximumPacketSize < 1 || props.maximumPacketSize > 0xffff_ffff) {
        throw new MqttCodecError(`Property maximumPacketSize must be >= 1, got ${props.maximumPacketSize}`);
      }
      body.writeByte(0x27);
      body.writeUint32(props.maximumPacketSize);
    }
    if (props.wildcardSubscriptionAvailable !== undefined) {
      body.writeByte(0x28);
      body.writeByte(assertBinaryFlagValue(props.wildcardSubscriptionAvailable, "wildcardSubscriptionAvailable"));
    }
    if (props.subscriptionIdentifiersAvailable !== undefined) {
      body.writeByte(0x29);
      body.writeByte(assertBinaryFlagValue(props.subscriptionIdentifiersAvailable, "subscriptionIdentifiersAvailable"));
    }
    if (props.sharedSubscriptionAvailable !== undefined) {
      body.writeByte(0x2a);
      body.writeByte(assertBinaryFlagValue(props.sharedSubscriptionAvailable, "sharedSubscriptionAvailable"));
    }
  }

  const propBytes = body.toUint8Array();
  const wrapper = new ByteWriter();
  wrapper.writeVarInt(propBytes.length);
  wrapper.writeBytes(propBytes);
  return wrapper.toUint8Array();
}

function decodeProperties(reader: ByteReader): MqttProperties {
  const propLen = reader.readVarInt();
  reader.ensureAvailable(propLen, "MQTT v5.0 properties");
  const propEnd = reader.offset + propLen;
  const subReader = new ByteReader(
    reader.readBytes(propLen, "MQTT v5.0 properties"),
    0,
    propLen,
  );
  const props: MqttProperties = {};
  const seen = new Set<number>();

  while (subReader.remaining > 0) {
    const propId = subReader.readVarInt();
    if (propId !== 0x0b && propId !== 0x26 && seen.has(propId)) {
      throw new MqttCodecError(`Duplicate MQTT v5.0 property identifier: 0x${propId.toString(16)}`);
    }
    seen.add(propId);

    switch (propId) {
      case 0x01:
        props.payloadFormatIndicator = assertBinaryFlagValue(
          subReader.readByte("payloadFormatIndicator"),
          "payloadFormatIndicator",
        );
        break;
      case 0x02:
        props.messageExpiryInterval = subReader.readUint32("messageExpiryInterval");
        break;
      case 0x03:
        props.contentType = subReader.readUtf8String("contentType");
        break;
      case 0x08:
        props.responseTopic = subReader.readUtf8String("responseTopic");
        break;
      case 0x09:
        props.correlationData = subReader.readBinaryData("correlationData");
        break;
      case 0x0b: {
        const subId = subReader.readVarInt();
        if (subId < 1) {
          throw new MqttCodecError("subscriptionIdentifier must be >= 1");
        }
        if (!props.subscriptionIdentifier) {
          props.subscriptionIdentifier = [];
        }
        props.subscriptionIdentifier.push(subId);
        break;
      }
      case 0x11:
        props.sessionExpiryInterval = subReader.readUint32("sessionExpiryInterval");
        break;
      case 0x12:
        props.assignedClientIdentifier = subReader.readUtf8String("assignedClientIdentifier");
        break;
      case 0x13:
        props.serverKeepAlive = subReader.readUint16("serverKeepAlive");
        break;
      case 0x15:
        props.authenticationMethod = subReader.readUtf8String("authenticationMethod");
        break;
      case 0x16:
        props.authenticationData = subReader.readBinaryData("authenticationData");
        break;
      case 0x17:
        props.requestProblemInformation = assertBinaryFlagValue(
          subReader.readByte("requestProblemInformation"),
          "requestProblemInformation",
        );
        break;
      case 0x18:
        props.willDelayInterval = subReader.readUint32("willDelayInterval");
        break;
      case 0x19:
        props.requestResponseInformation = assertBinaryFlagValue(
          subReader.readByte("requestResponseInformation"),
          "requestResponseInformation",
        );
        break;
      case 0x1a:
        props.responseInformation = subReader.readUtf8String("responseInformation");
        break;
      case 0x1c:
        props.serverReference = subReader.readUtf8String("serverReference");
        break;
      case 0x1f:
        props.reasonString = subReader.readUtf8String("reasonString");
        break;
      case 0x21: {
        const val = subReader.readUint16("receiveMaximum");
        if (val === 0) {
          throw new MqttCodecError("receiveMaximum property must be >= 1");
        }
        props.receiveMaximum = val;
        break;
      }
      case 0x22:
        props.topicAliasMaximum = subReader.readUint16("topicAliasMaximum");
        break;
      case 0x23: {
        const val = subReader.readUint16("topicAlias");
        if (val === 0) {
          throw new MqttCodecError("topicAlias property must be >= 1");
        }
        props.topicAlias = val;
        break;
      }
      case 0x24:
        props.maximumQoS = assertBinaryFlagValue(subReader.readByte("maximumQoS"), "maximumQoS");
        break;
      case 0x25:
        props.retainAvailable = assertBinaryFlagValue(
          subReader.readByte("retainAvailable"),
          "retainAvailable",
        );
        break;
      case 0x26: {
        const key = subReader.readUtf8String("userProperty.key");
        const value = subReader.readUtf8String("userProperty.value");
        const pair: UserProperty = { key, value };
        if (!props.userProperties) {
          props.userProperties = [];
        }
        props.userProperties.push(pair);
        break;
      }
      case 0x27: {
        const val = subReader.readUint32("maximumPacketSize");
        if (val === 0) {
          throw new MqttCodecError("maximumPacketSize property must be >= 1");
        }
        props.maximumPacketSize = val;
        break;
      }
      case 0x28:
        props.wildcardSubscriptionAvailable = assertBinaryFlagValue(
          subReader.readByte("wildcardSubscriptionAvailable"),
          "wildcardSubscriptionAvailable",
        );
        break;
      case 0x29:
        props.subscriptionIdentifiersAvailable = assertBinaryFlagValue(
          subReader.readByte("subscriptionIdentifiersAvailable"),
          "subscriptionIdentifiersAvailable",
        );
        break;
      case 0x2a:
        props.sharedSubscriptionAvailable = assertBinaryFlagValue(
          subReader.readByte("sharedSubscriptionAvailable"),
          "sharedSubscriptionAvailable",
        );
        break;
      default:
        throw new MqttCodecError(
          `Unknown or unsupported MQTT v5.0 property identifier: 0x${propId.toString(16)}`,
        );
    }
  }

  if (reader.offset !== propEnd) {
    throw new MqttCodecError("MQTT v5.0 properties length mismatch");
  }
  return props;
}

function wrapFixedHeader(type: PacketType, flags: number, body: Uint8Array): Uint8Array {
  const typeCode = PACKET_TYPE_TO_CODE[type];
  const headerByte = ((typeCode & 0x0f) << 4) | (flags & 0x0f);
  const remLenBytes = encodeVarInt(body.length);
  const out = new Uint8Array(1 + remLenBytes.length + body.length);
  out[0] = headerByte;
  out.set(remLenBytes, 1);
  out.set(body, 1 + remLenBytes.length);
  return out;
}

function encodeConnect(packet: ConnectPacket, version: ProtocolVersion): Uint8Array {
  const writer = new ByteWriter();
  writer.writeUtf8String("MQTT");
  writer.writeByte(version);

  let connectFlags = 0;
  if (packet.cleanStart) connectFlags |= 0x02;
  if (packet.will) {
    if (packet.will.qos !== 0 && packet.will.qos !== 1 && packet.will.qos !== 2) {
      throw new MqttCodecError(`Invalid Will QoS level: ${packet.will.qos}`);
    }
    const topicCheck = validateTopicName(packet.will.topic);
    if (!topicCheck.valid) {
      throw new MqttCodecError(`Invalid Will topic: ${topicCheck.reason}`);
    }
    connectFlags |= 0x04;
    connectFlags |= (packet.will.qos & 0x03) << 3;
    if (packet.will.retain) connectFlags |= 0x20;
  }
  if (packet.username !== undefined) connectFlags |= 0x80;
  if (packet.password !== undefined) connectFlags |= 0x40;

  writer.writeByte(connectFlags);
  writer.writeUint16(packet.keepAlive);

  if (version === 5) {
    writer.writeBytes(encodeProperties(packet.properties));
  }

  writer.writeUtf8String(packet.clientId);

  if (packet.will) {
    if (version === 5) {
      writer.writeBytes(encodeProperties(packet.will.properties));
    }
    writer.writeUtf8String(packet.will.topic);
    writer.writeBinaryData(packet.will.payload);
  }

  if (packet.username !== undefined) {
    writer.writeUtf8String(packet.username);
  }
  if (packet.password !== undefined) {
    writer.writeBinaryData(packet.password);
  }

  return wrapFixedHeader("CONNECT", 0x00, writer.toUint8Array());
}

function encodeConnack(packet: ConnackPacket, version: ProtocolVersion): Uint8Array {
  const writer = new ByteWriter();
  writer.writeByte(packet.sessionPresent ? 0x01 : 0x00);
  writer.writeByte(packet.reasonCode);
  if (version === 5) {
    writer.writeBytes(encodeProperties(packet.properties));
  }
  return wrapFixedHeader("CONNACK", 0x00, writer.toUint8Array());
}

function encodePublish(packet: PublishPacket, version: ProtocolVersion): Uint8Array {
  if (packet.qos !== 0 && packet.qos !== 1 && packet.qos !== 2) {
    throw new MqttCodecError(`Invalid PUBLISH QoS level: ${packet.qos}`);
  }
  if (packet.qos === 0 && packet.dup) {
    throw new MqttCodecError("PUBLISH with QoS 0 must not have DUP flag set");
  }
  if (packet.qos === 0 && packet.packetId !== undefined) {
    throw new MqttCodecError("PUBLISH with QoS 0 must not include a Packet Identifier");
  }
  const topicCheck = validateTopicName(packet.topic);
  if (!topicCheck.valid) {
    throw new MqttCodecError(`Invalid PUBLISH topic: ${topicCheck.reason}`);
  }

  let flags = 0;
  if (packet.dup) flags |= 0x08;
  flags |= (packet.qos & 0x03) << 1;
  if (packet.retain) flags |= 0x01;

  const writer = new ByteWriter();
  writer.writeUtf8String(packet.topic);
  if (packet.qos > 0) {
    writer.writeUint16(assertPacketId(packet.packetId, "PUBLISH (QoS > 0)"));
  }
  if (version === 5) {
    writer.writeBytes(encodeProperties(packet.properties));
  }
  writer.writeBytes(packet.payload);

  return wrapFixedHeader("PUBLISH", flags, writer.toUint8Array());
}

function encodePuback(packet: PubackPacket, version: ProtocolVersion): Uint8Array {
  const writer = new ByteWriter();
  writer.writeUint16(assertPacketId(packet.packetId, "PUBACK"));
  if (version === 5) {
    const hasProps = hasAnyProperties(packet.properties);
    const reasonCode = packet.reasonCode ?? 0x00;
    if (hasProps || reasonCode !== 0x00) {
      writer.writeByte(reasonCode);
      if (hasProps) {
        writer.writeBytes(encodeProperties(packet.properties));
      }
    }
  }
  return wrapFixedHeader("PUBACK", 0x00, writer.toUint8Array());
}

function encodeSubscribe(packet: SubscribePacket, version: ProtocolVersion): Uint8Array {
  if (!packet.subscriptions || packet.subscriptions.length === 0) {
    throw new MqttCodecError("SUBSCRIBE must contain at least one topic subscription");
  }
  const writer = new ByteWriter();
  writer.writeUint16(assertPacketId(packet.packetId, "SUBSCRIBE"));
  if (version === 5) {
    writer.writeBytes(encodeProperties(packet.properties));
  }

  for (const sub of packet.subscriptions) {
    const filterCheck = validateTopicFilter(sub.topicFilter);
    if (!filterCheck.valid) {
      throw new MqttCodecError(`Invalid SUBSCRIBE topicFilter '${sub.topicFilter}': ${filterCheck.reason}`);
    }
    if (sub.qos !== 0 && sub.qos !== 1 && sub.qos !== 2) {
      throw new MqttCodecError(`Invalid subscription QoS: ${sub.qos}`);
    }
    writer.writeUtf8String(sub.topicFilter);
    let opt = sub.qos & 0x03;
    if (version === 5) {
      if (sub.noLocal) opt |= 0x04;
      if (sub.retainAsPublished) opt |= 0x08;
      const rh = sub.retainHandling ?? 0;
      if (rh !== 0 && rh !== 1 && rh !== 2) {
        throw new MqttCodecError(`Invalid retainHandling option: ${rh}`);
      }
      opt |= (rh & 0x03) << 4;
    }
    writer.writeByte(opt);
  }

  return wrapFixedHeader("SUBSCRIBE", 0x02, writer.toUint8Array());
}

function encodeSuback(packet: SubackPacket, version: ProtocolVersion): Uint8Array {
  if (!packet.reasonCodes || packet.reasonCodes.length === 0) {
    throw new MqttCodecError("SUBACK must contain at least one return/reason code");
  }
  const writer = new ByteWriter();
  writer.writeUint16(assertPacketId(packet.packetId, "SUBACK"));
  if (version === 5) {
    writer.writeBytes(encodeProperties(packet.properties));
  }
  for (const code of packet.reasonCodes) {
    if (version === 4 && code !== 0x00 && code !== 0x01 && code !== 0x02 && code !== 0x80) {
      throw new MqttCodecError(`Invalid MQTT v3.1.1 SUBACK return code: 0x${code.toString(16)}`);
    }
    writer.writeByte(code);
  }
  return wrapFixedHeader("SUBACK", 0x00, writer.toUint8Array());
}

function encodePingreq(): Uint8Array {
  return wrapFixedHeader("PINGREQ", 0x00, new Uint8Array(0));
}

function encodePingresp(): Uint8Array {
  return wrapFixedHeader("PINGRESP", 0x00, new Uint8Array(0));
}

function encodeDisconnect(packet: DisconnectPacket, version: ProtocolVersion): Uint8Array {
  const writer = new ByteWriter();
  if (version === 5) {
    const hasProps = hasAnyProperties(packet.properties);
    const reasonCode = packet.reasonCode ?? 0x00;
    if (hasProps || reasonCode !== 0x00) {
      writer.writeByte(reasonCode);
      if (hasProps) {
        writer.writeBytes(encodeProperties(packet.properties));
      }
    }
  } else if (packet.reasonCode !== undefined && packet.reasonCode !== 0) {
    throw new MqttCodecError("MQTT v3.1.1 DISCONNECT cannot include a non-zero reasonCode");
  }
  return wrapFixedHeader("DISCONNECT", 0x00, writer.toUint8Array());
}

export function encodePacket(
  packet: MqttPacket,
  options?: PacketCodecOptions,
): Uint8Array {
  const version = resolveEncodeVersion(packet.protocolVersion, options?.protocolVersion);

  switch (packet.type) {
    case "CONNECT":
      return encodeConnect(packet, version);
    case "CONNACK":
      return encodeConnack(packet, version);
    case "PUBLISH":
      return encodePublish(packet, version);
    case "PUBACK":
      return encodePuback(packet, version);
    case "SUBSCRIBE":
      return encodeSubscribe(packet, version);
    case "SUBACK":
      return encodeSuback(packet, version);
    case "PINGREQ":
      return encodePingreq();
    case "PINGRESP":
      return encodePingresp();
    case "DISCONNECT":
      return encodeDisconnect(packet, version);
    default: {
      const exhaustive: never = packet;
      throw new MqttCodecError(`Unsupported packet type: ${String(exhaustive)}`);
    }
  }
}

function assertReservedFlags(type: PacketType, flags: number, expected: number): void {
  if (flags !== expected) {
    throw new MqttCodecError(
      `Invalid fixed header flags for ${type}: expected 0x${expected.toString(16)}, got 0x${flags.toString(16)}`,
    );
  }
}

function decodeConnect(flags: number, reader: ByteReader): ConnectPacket {
  assertReservedFlags("CONNECT", flags, 0x00);
  const protocolName = reader.readUtf8String("CONNECT protocolName");
  if (protocolName !== "MQTT") {
    throw new MqttCodecError(`Unsupported protocol name '${protocolName}' (expected 'MQTT')`);
  }
  const level = reader.readByte("CONNECT protocolLevel");
  if (level !== 4 && level !== 5) {
    throw new MqttCodecError(`Unsupported MQTT protocol level ${level} (expected 4 or 5)`);
  }
  const protocolVersion: ProtocolVersion = level;

  const connectFlags = reader.readByte("CONNECT flags");
  if ((connectFlags & 0x01) !== 0) {
    throw new MqttCodecError("Malformed CONNECT flags: reserved bit 0 must be 0");
  }
  const cleanStart = (connectFlags & 0x02) !== 0;
  const willFlag = (connectFlags & 0x04) !== 0;
  const willQoSRaw = (connectFlags >> 3) & 0x03;
  const willRetain = (connectFlags & 0x20) !== 0;
  const passwordFlag = (connectFlags & 0x40) !== 0;
  const usernameFlag = (connectFlags & 0x80) !== 0;

  if (!willFlag && (willQoSRaw !== 0 || willRetain)) {
    throw new MqttCodecError(
      "Malformed CONNECT flags: Will QoS and Will Retain must be 0 when Will Flag is 0",
    );
  }
  if (willQoSRaw === 3) {
    throw new MqttCodecError("Malformed CONNECT flags: Will QoS cannot be 3");
  }

  const keepAlive = reader.readUint16("CONNECT keepAlive");
  const properties = protocolVersion === 5 ? decodeProperties(reader) : undefined;
  const clientId = reader.readUtf8String("CONNECT clientId");

  let will: ConnectPacket["will"];
  if (willFlag) {
    const willProperties = protocolVersion === 5 ? decodeProperties(reader) : undefined;
    const willTopic = reader.readUtf8String("CONNECT willTopic");
    const topicCheck = validateTopicName(willTopic);
    if (!topicCheck.valid) {
      throw new MqttCodecError(`Invalid CONNECT willTopic: ${topicCheck.reason}`);
    }
    const willPayload = reader.readBinaryData("CONNECT willPayload");
    will = {
      topic: willTopic,
      payload: willPayload,
      qos: willQoSRaw as QoSLevel,
      retain: willRetain,
      ...(willProperties && hasAnyProperties(willProperties) ? { properties: willProperties } : {}),
    };
  }

  const username = usernameFlag ? reader.readUtf8String("CONNECT username") : undefined;
  const password = passwordFlag ? reader.readBinaryData("CONNECT password") : undefined;

  if (reader.remaining !== 0) {
    throw new MqttCodecError(`Trailing ${reader.remaining} unparsed bytes in CONNECT packet`);
  }

  return {
    type: "CONNECT",
    protocolName: "MQTT",
    protocolVersion,
    cleanStart,
    keepAlive,
    clientId,
    ...(will ? { will } : {}),
    ...(username !== undefined ? { username } : {}),
    ...(password !== undefined ? { password } : {}),
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
  };
}

function decodeConnack(
  flags: number,
  reader: ByteReader,
  version: ProtocolVersion,
): ConnackPacket {
  assertReservedFlags("CONNACK", flags, 0x00);
  const ackFlags = reader.readByte("CONNACK ackFlags");
  if ((ackFlags & 0xfe) !== 0) {
    throw new MqttCodecError(
      `Malformed CONNACK acknowledge flags: reserved bits 7..1 must be 0 (got 0x${ackFlags.toString(16)})`,
    );
  }
  const sessionPresent = (ackFlags & 0x01) !== 0;
  const reasonCode = reader.readByte("CONNACK reasonCode");

  let properties: MqttProperties | undefined;
  if (version === 5) {
    properties = decodeProperties(reader);
  }

  if (reader.remaining !== 0) {
    throw new MqttCodecError(
      `Malformed CONNACK: unexpected ${reader.remaining} trailing bytes for v${version === 5 ? "5.0" : "3.1.1"}`,
    );
  }

  return {
    type: "CONNACK",
    protocolVersion: version,
    sessionPresent,
    reasonCode,
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
  };
}

function decodePublish(
  flags: number,
  reader: ByteReader,
  version: ProtocolVersion,
): PublishPacket {
  const dup = (flags & 0x08) !== 0;
  const qosRaw = (flags >> 1) & 0x03;
  const retain = (flags & 0x01) !== 0;

  if (qosRaw === 3) {
    throw new MqttCodecError("Malformed PUBLISH fixed header: QoS 3 is reserved and invalid");
  }
  const qos = qosRaw as QoSLevel;
  if (qos === 0 && dup) {
    throw new MqttCodecError("Malformed PUBLISH fixed header: DUP flag must be 0 when QoS is 0");
  }

  const topic = reader.readUtf8String("PUBLISH topic");
  const topicCheck = validateTopicName(topic);
  if (!topicCheck.valid) {
    throw new MqttCodecError(`Invalid PUBLISH topic '${topic}': ${topicCheck.reason}`);
  }

  let packetId: number | undefined;
  if (qos > 0) {
    packetId = assertPacketId(reader.readUint16("PUBLISH packetId"), "PUBLISH (QoS > 0)");
  }

  const properties = version === 5 ? decodeProperties(reader) : undefined;
  const payload = reader.readBytes(reader.remaining, "PUBLISH payload");

  return {
    type: "PUBLISH",
    protocolVersion: version,
    dup,
    qos,
    retain,
    topic,
    ...(packetId !== undefined ? { packetId } : {}),
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
    payload,
  };
}

function decodePuback(
  flags: number,
  reader: ByteReader,
  version: ProtocolVersion,
): PubackPacket {
  assertReservedFlags("PUBACK", flags, 0x00);
  const packetId = assertPacketId(reader.readUint16("PUBACK packetId"), "PUBACK");

  if (version === 4) {
    if (reader.remaining !== 0) {
      throw new MqttCodecError(
        `Malformed MQTT v3.1.1 PUBACK: expected Remaining Length 2, found ${2 + reader.remaining}`,
      );
    }
    return {
      type: "PUBACK",
      protocolVersion: 4,
      packetId,
    };
  }

  let reasonCode = 0x00;
  let properties: MqttProperties | undefined;
  if (reader.remaining > 0) {
    reasonCode = reader.readByte("PUBACK reasonCode");
    if (reader.remaining > 0) {
      properties = decodeProperties(reader);
    }
  }
  if (reader.remaining !== 0) {
    throw new MqttCodecError(`Trailing ${reader.remaining} bytes in MQTT v5.0 PUBACK`);
  }

  return {
    type: "PUBACK",
    protocolVersion: 5,
    packetId,
    reasonCode,
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
  };
}

function decodeSubscribe(
  flags: number,
  reader: ByteReader,
  version: ProtocolVersion,
): SubscribePacket {
  assertReservedFlags("SUBSCRIBE", flags, 0x02);
  const packetId = assertPacketId(reader.readUint16("SUBSCRIBE packetId"), "SUBSCRIBE");
  const properties = version === 5 ? decodeProperties(reader) : undefined;

  const subscriptions: SubscriptionTopic[] = [];
  while (reader.remaining > 0) {
    const topicFilter = reader.readUtf8String("SUBSCRIBE topicFilter");
    const filterCheck = validateTopicFilter(topicFilter);
    if (!filterCheck.valid) {
      throw new MqttCodecError(`Invalid SUBSCRIBE topicFilter '${topicFilter}': ${filterCheck.reason}`);
    }
    const opt = reader.readByte("SUBSCRIBE options");
    const qosRaw = opt & 0x03;
    if (qosRaw === 3) {
      throw new MqttCodecError("Malformed SUBSCRIBE options: QoS 3 is invalid");
    }

    if (version === 4) {
      if ((opt & 0xfc) !== 0) {
        throw new MqttCodecError(
          `Malformed MQTT v3.1.1 SUBSCRIBE options: reserved bits 7..2 must be 0 (got 0x${opt.toString(16)})`,
        );
      }
      subscriptions.push({
        topicFilter,
        qos: qosRaw as QoSLevel,
      });
    } else {
      if ((opt & 0xc0) !== 0) {
        throw new MqttCodecError(
          `Malformed MQTT v5.0 SUBSCRIBE options: reserved bits 7..6 must be 0 (got 0x${opt.toString(16)})`,
        );
      }
      const noLocal = (opt & 0x04) !== 0;
      const retainAsPublished = (opt & 0x08) !== 0;
      const rhRaw = (opt >> 4) & 0x03;
      if (rhRaw === 3) {
        throw new MqttCodecError("Malformed MQTT v5.0 SUBSCRIBE options: retainHandling 3 is reserved");
      }
      subscriptions.push({
        topicFilter,
        qos: qosRaw as QoSLevel,
        noLocal,
        retainAsPublished,
        retainHandling: rhRaw as RetainHandling,
      });
    }
  }

  if (subscriptions.length === 0) {
    throw new MqttCodecError("Malformed SUBSCRIBE packet: payload must contain at least one topic filter");
  }

  return {
    type: "SUBSCRIBE",
    protocolVersion: version,
    packetId,
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
    subscriptions,
  };
}

function decodeSuback(
  flags: number,
  reader: ByteReader,
  version: ProtocolVersion,
): SubackPacket {
  assertReservedFlags("SUBACK", flags, 0x00);
  const packetId = assertPacketId(reader.readUint16("SUBACK packetId"), "SUBACK");
  const properties = version === 5 ? decodeProperties(reader) : undefined;

  const reasonCodes: number[] = [];
  while (reader.remaining > 0) {
    const code = reader.readByte("SUBACK reasonCode");
    if (version === 4 && code !== 0x00 && code !== 0x01 && code !== 0x02 && code !== 0x80) {
      throw new MqttCodecError(`Invalid MQTT v3.1.1 SUBACK return code: 0x${code.toString(16)}`);
    }
    reasonCodes.push(code);
  }

  if (reasonCodes.length === 0) {
    throw new MqttCodecError("Malformed SUBACK packet: must contain at least one reason code");
  }

  return {
    type: "SUBACK",
    protocolVersion: version,
    packetId,
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
    reasonCodes,
  };
}

function decodePingreq(flags: number, reader: ByteReader, version: ProtocolVersion): PingreqPacket {
  assertReservedFlags("PINGREQ", flags, 0x00);
  if (reader.remaining !== 0) {
    throw new MqttCodecError(
      `Malformed PINGREQ: Remaining Length must be 0, got ${reader.remaining}`,
    );
  }
  return {
    type: "PINGREQ",
    protocolVersion: version,
  };
}

function decodePingresp(flags: number, reader: ByteReader, version: ProtocolVersion): PingrespPacket {
  assertReservedFlags("PINGRESP", flags, 0x00);
  if (reader.remaining !== 0) {
    throw new MqttCodecError(
      `Malformed PINGRESP: Remaining Length must be 0, got ${reader.remaining}`,
    );
  }
  return {
    type: "PINGRESP",
    protocolVersion: version,
  };
}

function decodeDisconnect(
  flags: number,
  reader: ByteReader,
  version: ProtocolVersion,
): DisconnectPacket {
  assertReservedFlags("DISCONNECT", flags, 0x00);
  if (version === 4) {
    if (reader.remaining !== 0) {
      throw new MqttCodecError(
        `Malformed MQTT v3.1.1 DISCONNECT: Remaining Length must be 0, got ${reader.remaining}`,
      );
    }
    return {
      type: "DISCONNECT",
      protocolVersion: 4,
    };
  }

  let reasonCode = 0x00;
  let properties: MqttProperties | undefined;
  if (reader.remaining > 0) {
    reasonCode = reader.readByte("DISCONNECT reasonCode");
    if (reader.remaining > 0) {
      properties = decodeProperties(reader);
    }
  }
  if (reader.remaining !== 0) {
    throw new MqttCodecError(`Trailing ${reader.remaining} bytes in MQTT v5.0 DISCONNECT`);
  }

  return {
    type: "DISCONNECT",
    protocolVersion: 5,
    reasonCode,
    ...(properties && hasAnyProperties(properties) ? { properties } : {}),
  };
}

export function decodePacket(
  buffer: Uint8Array,
  options?: PacketCodecOptions,
): MqttPacket {
  if (!(buffer instanceof Uint8Array)) {
    throw new MqttCodecError("Expected Uint8Array input buffer");
  }
  if (buffer.length < 2) {
    throw new MqttCodecError(
      `Truncated MQTT packet: expected at least 2 bytes, got ${buffer.length}`,
    );
  }

  const fixedByte = buffer[0];
  const typeCode = (fixedByte >> 4) & 0x0f;
  const flags = fixedByte & 0x0f;
  const packetType = CODE_TO_PACKET_TYPE[typeCode];
  if (!packetType) {
    throw new MqttCodecError(`Unsupported or reserved MQTT packet type code: ${typeCode}`);
  }

  const { value: remainingLength, bytesRead: varintBytes } = decodeVarInt(buffer, 1);
  const bodyStart = 1 + varintBytes;
  const expectedTotalLength = bodyStart + remainingLength;

  if (buffer.length < expectedTotalLength) {
    throw new MqttCodecError(
      `Truncated ${packetType} packet: Remaining Length declares ${remainingLength} bytes, only ${buffer.length - bodyStart} available`,
    );
  }
  if (buffer.length > expectedTotalLength) {
    throw new MqttCodecError(
      `Unexpected trailing bytes after ${packetType} packet: expected ${expectedTotalLength} bytes, got ${buffer.length}`,
    );
  }

  const defaultVersion = assertProtocolVersion(options?.protocolVersion);
  const reader = new ByteReader(buffer, bodyStart, expectedTotalLength);

  switch (packetType) {
    case "CONNECT":
      return decodeConnect(flags, reader);
    case "CONNACK":
      return decodeConnack(flags, reader, defaultVersion);
    case "PUBLISH":
      return decodePublish(flags, reader, defaultVersion);
    case "PUBACK":
      return decodePuback(flags, reader, defaultVersion);
    case "SUBSCRIBE":
      return decodeSubscribe(flags, reader, defaultVersion);
    case "SUBACK":
      return decodeSuback(flags, reader, defaultVersion);
    case "PINGREQ":
      return decodePingreq(flags, reader, defaultVersion);
    case "PINGRESP":
      return decodePingresp(flags, reader, defaultVersion);
    case "DISCONNECT":
      return decodeDisconnect(flags, reader, defaultVersion);
  }
}
