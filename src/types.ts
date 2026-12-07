export type ProtocolVersion = 4 | 5;

export type QoSLevel = 0 | 1 | 2;

export type PacketType =
  | "CONNECT"
  | "CONNACK"
  | "PUBLISH"
  | "PUBACK"
  | "SUBSCRIBE"
  | "SUBACK"
  | "PINGREQ"
  | "PINGRESP"
  | "DISCONNECT";

export type UserProperty = {
  key: string;
  value: string;
};

export interface MqttProperties {
  payloadFormatIndicator?: 0 | 1;
  messageExpiryInterval?: number;
  contentType?: string;
  responseTopic?: string;
  correlationData?: Uint8Array;
  subscriptionIdentifier?: number[];
  sessionExpiryInterval?: number;
  assignedClientIdentifier?: string;
  serverKeepAlive?: number;
  authenticationMethod?: string;
  authenticationData?: Uint8Array;
  requestProblemInformation?: 0 | 1;
  willDelayInterval?: number;
  requestResponseInformation?: 0 | 1;
  responseInformation?: string;
  serverReference?: string;
  reasonString?: string;
  receiveMaximum?: number;
  topicAliasMaximum?: number;
  topicAlias?: number;
  maximumQoS?: 0 | 1;
  retainAvailable?: 0 | 1;
  userProperties?: UserProperty[];
  maximumPacketSize?: number;
  wildcardSubscriptionAvailable?: 0 | 1;
  subscriptionIdentifiersAvailable?: 0 | 1;
  sharedSubscriptionAvailable?: 0 | 1;
}

export interface ConnectWill {
  topic: string;
  payload: Uint8Array;
  qos: QoSLevel;
  retain: boolean;
  properties?: MqttProperties;
}

export interface ConnectPacket {
  type: "CONNECT";
  protocolName: "MQTT";
  protocolVersion: ProtocolVersion;
  cleanStart: boolean;
  keepAlive: number;
  clientId: string;
  will?: ConnectWill;
  username?: string;
  password?: Uint8Array;
  properties?: MqttProperties;
}

export interface ConnackPacket {
  type: "CONNACK";
  protocolVersion?: ProtocolVersion;
  sessionPresent: boolean;
  reasonCode: number;
  properties?: MqttProperties;
}

export interface PublishPacket {
  type: "PUBLISH";
  protocolVersion?: ProtocolVersion;
  dup: boolean;
  qos: QoSLevel;
  retain: boolean;
  topic: string;
  packetId?: number;
  properties?: MqttProperties;
  payload: Uint8Array;
}

export interface PubackPacket {
  type: "PUBACK";
  protocolVersion?: ProtocolVersion;
  packetId: number;
  reasonCode?: number;
  properties?: MqttProperties;
}

export type RetainHandling = 0 | 1 | 2;

export interface SubscriptionTopic {
  topicFilter: string;
  qos: QoSLevel;
  noLocal?: boolean;
  retainAsPublished?: boolean;
  retainHandling?: RetainHandling;
}

export interface SubscribePacket {
  type: "SUBSCRIBE";
  protocolVersion?: ProtocolVersion;
  packetId: number;
  properties?: MqttProperties;
  subscriptions: SubscriptionTopic[];
}

export interface SubackPacket {
  type: "SUBACK";
  protocolVersion?: ProtocolVersion;
  packetId: number;
  properties?: MqttProperties;
  reasonCodes: number[];
}

export interface PingreqPacket {
  type: "PINGREQ";
  protocolVersion?: ProtocolVersion;
}

export interface PingrespPacket {
  type: "PINGRESP";
  protocolVersion?: ProtocolVersion;
}

export interface DisconnectPacket {
  type: "DISCONNECT";
  protocolVersion?: ProtocolVersion;
  reasonCode?: number;
  properties?: MqttProperties;
}

export type MqttPacket =
  | ConnectPacket
  | ConnackPacket
  | PublishPacket
  | PubackPacket
  | SubscribePacket
  | SubackPacket
  | PingreqPacket
  | PingrespPacket
  | DisconnectPacket;

export interface PacketCodecOptions {
  protocolVersion?: ProtocolVersion;
}

export interface TopicValidationResult {
  valid: boolean;
  reason?: string;
}

export interface TopicMatchResult {
  matched: boolean;
  valid: boolean;
  reason?: string;
}

export interface TelemetryPayload {
  sensorId: string;
  metric: string;
  value: number;
  ts: number;
  unit?: string;
  tags?: Record<string, string>;
}

export type ThresholdOperator =
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "eq"
  | "neq"
  | "between"
  | "outside";

export type WindowAggregation =
  | "avg"
  | "min"
  | "max"
  | "sum"
  | "count"
  | "delta"
  | "rateOfChange";

export interface RuleWindowSpec {
  sizeMs: number;
  aggregation: WindowAggregation;
  minSamples?: number;
  maxSamples?: number;
}

export interface RuleCondition {
  operator: ThresholdOperator;
  value?: number;
  min?: number;
  max?: number;
}

export type RuleSeverity = "info" | "warning" | "critical";

export interface TelemetryRule {
  id: string;
  name?: string;
  topicFilter: string;
  sensorId?: string | string[];
  metric?: string | string[];
  condition: RuleCondition;
  window?: RuleWindowSpec;
  severity?: RuleSeverity;
  cooldownMs?: number;
  enabled?: boolean;
}

export interface RuleMatchEvent {
  ruleId: string;
  ruleName?: string;
  severity: RuleSeverity;
  triggered: boolean;
  topic: string;
  sensorId: string;
  metric: string;
  rawValue: number;
  evaluatedValue: number;
  aggregation?: WindowAggregation;
  sampleCount: number;
  ts: number;
  reason: string;
}

export interface PacketEvaluationOutcome {
  topic: string;
  parsed: boolean;
  parseError?: string;
  payload?: TelemetryPayload;
  matches: RuleMatchEvent[];
  triggeredCount: number;
}

export interface RuleEngineSummary {
  totalPackets: number;
  parsedPackets: number;
  invalidPackets: number;
  evaluatedRules: number;
  triggeredAlerts: number;
  outcomes: PacketEvaluationOutcome[];
}
