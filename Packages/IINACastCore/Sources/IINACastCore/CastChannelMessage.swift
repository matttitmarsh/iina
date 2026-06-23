import Foundation

/// Well-known Cast V2 control namespaces and default channel endpoints.
public enum CastChannelNamespace {
  /// Virtual-connection control namespace (CONNECT/CLOSE live here).
  public static let connection = "urn:x-cast:com.google.cast.tp.connection"
  /// Heartbeat namespace carrying PING/PONG keepalive traffic.
  public static let heartbeat = "urn:x-cast:com.google.cast.tp.heartbeat"
}

/// Default sender/receiver endpoint identifiers for a platform channel.
public enum CastChannelEndpoint {
  public static let sender = "sender-0"
  public static let receiver = "receiver-0"
}

/// Errors surfaced to channel callers.
///
/// `transportFailed` preserves the underlying transport failure where the
/// disconnect path can observe it; otherwise the channel reports its own state.
public enum CastChannelError: Error, Equatable, Sendable {
  case invalidState
  case requestTimedOut
  case disconnected
  case transportFailed(CastTransportFailure)
  case encodingFailed
  case decodingFailed
}

/// The minimal routing header decoded from every inbound STRING payload.
///
/// Only the discriminator and request id are read for routing; the full
/// payload is decoded into a caller-provided type for typed responses.
struct CastChannelHeader: Decodable {
  let type: String?
  let requestId: Int?
}

/// An unsolicited (no-request-id) inbound control message for one namespace.
public struct CastInboundMessage: Sendable {
  /// The namespace the message arrived on.
  public let namespace: String
  /// The `type` discriminator, when the payload carried one.
  public let type: String?
  /// The request id, when present (non-positive ids are normalized to `nil`).
  public let requestId: Int?
  /// The raw STRING payload exactly as received.
  public let payload: String

  public init(
    namespace: String,
    type: String?,
    requestId: Int?,
    payload: String
  ) {
    self.namespace = namespace
    self.type = type
    self.requestId = requestId
    self.payload = payload
  }
}

/// A minimal Codable JSON tree used only to inject `requestId` into an encoded
/// request object without resorting to `Any` or `JSONSerialization`.
///
/// The channel encodes a caller payload to JSON, decodes it into this tree,
/// sets the `requestId` member on the top-level object, and re-encodes. This
/// keeps the entire request-id injection path type-checked and force-unwrap
/// free.
enum JSONValue: Codable, Equatable {
  case null
  case bool(Bool)
  case int(Int)
  case double(Double)
  case string(String)
  case array([JSONValue])
  case object([String: JSONValue])

  init(from decoder: Decoder) throws {
    let container = try decoder.singleValueContainer()
    if container.decodeNil() {
      self = .null
    } else if let value = try? container.decode(Bool.self) {
      self = .bool(value)
    } else if let value = try? container.decode(Int.self) {
      self = .int(value)
    } else if let value = try? container.decode(Double.self) {
      self = .double(value)
    } else if let value = try? container.decode(String.self) {
      self = .string(value)
    } else if let value = try? container.decode([JSONValue].self) {
      self = .array(value)
    } else if let value = try? container.decode([String: JSONValue].self) {
      self = .object(value)
    } else {
      throw DecodingError.dataCorruptedError(
        in: container,
        debugDescription: "Unsupported JSON value"
      )
    }
  }

  func encode(to encoder: Encoder) throws {
    var container = encoder.singleValueContainer()
    switch self {
    case .null:
      try container.encodeNil()
    case let .bool(value):
      try container.encode(value)
    case let .int(value):
      try container.encode(value)
    case let .double(value):
      try container.encode(value)
    case let .string(value):
      try container.encode(value)
    case let .array(value):
      try container.encode(value)
    case let .object(value):
      try container.encode(value)
    }
  }
}
