import Foundation

/// Errors produced while encoding or incrementally decoding Cast V2 frames.
public enum CastV2FramingError: Error, Equatable, Sendable {
  /// The configured maximum is outside the range representable by Cast V2.
  case invalidMaximumPayloadSize(Int)

  /// A declared or encoded payload exceeds the configured maximum.
  case payloadTooLarge(length: Int, maximum: Int)

  /// A complete frame contained bytes that are not a valid Cast V2 message.
  case malformedFrame

  /// The input ended before the four-byte length prefix was complete.
  case truncatedHeader(receivedByteCount: Int)

  /// The input ended before all bytes in the declared payload arrived.
  case truncatedPayload(expectedByteCount: Int, receivedByteCount: Int)
}

/// Encodes and incrementally decodes Cast V2 protobuf frames.
///
/// Each frame is a four-byte unsigned big-endian payload length followed by
/// one serialized `CastV2Message`. The codec retains only an incomplete suffix
/// between `decode(_:)` calls and has no transport or concurrency dependency.
public struct CastV2FramingCodec: Sendable {
  /// A conservative default bound for receiver control messages.
  public static let defaultMaximumPayloadSize = 1_048_576

  public let maximumPayloadSize: Int

  private var buffer = Data()

  /// Creates a codec with a payload-size bound in bytes.
  public init(
    maximumPayloadSize: Int = Self.defaultMaximumPayloadSize
  ) throws {
    guard maximumPayloadSize > 0,
          maximumPayloadSize <= Int(UInt32.max) else {
      throw CastV2FramingError.invalidMaximumPayloadSize(maximumPayloadSize)
    }

    self.maximumPayloadSize = maximumPayloadSize
  }

  /// Serializes one typed message with its Cast V2 length prefix.
  public func encode(_ message: CastV2Message) throws -> Data {
    let payload: Data

    do {
      payload = try message.serializedData()
    } catch {
      throw CastV2FramingError.malformedFrame
    }

    guard payload.count <= maximumPayloadSize else {
      throw CastV2FramingError.payloadTooLarge(
        length: payload.count,
        maximum: maximumPayloadSize
      )
    }

    var bigEndianLength = UInt32(payload.count).bigEndian
    var frame = withUnsafeBytes(of: &bigEndianLength) { Data($0) }
    frame.append(payload)
    return frame
  }

  /// Consumes any fragment or group of coalesced frames available now.
  ///
  /// Complete messages are returned in wire order. An incomplete trailing
  /// frame remains buffered until more bytes arrive or `finish()` is called.
  public mutating func decode(_ input: Data) throws -> [CastV2Message] {
    buffer.append(input)

    var messages: [CastV2Message] = []
    var frameStart = buffer.startIndex

    while buffer.distance(from: frameStart, to: buffer.endIndex) >= 4 {
      let payloadLength = decodedLength(at: frameStart)

      guard payloadLength <= maximumPayloadSize else {
        buffer.removeAll(keepingCapacity: false)
        throw CastV2FramingError.payloadTooLarge(
          length: payloadLength,
          maximum: maximumPayloadSize
        )
      }

      let payloadStart = buffer.index(frameStart, offsetBy: 4)
      let availablePayloadSize = buffer.distance(
        from: payloadStart,
        to: buffer.endIndex
      )

      guard availablePayloadSize >= payloadLength else {
        break
      }

      let frameEnd = buffer.index(payloadStart, offsetBy: payloadLength)
      let payload = buffer[payloadStart..<frameEnd]

      do {
        messages.append(try CastV2Message(serializedBytes: payload))
      } catch {
        buffer.removeAll(keepingCapacity: false)
        throw CastV2FramingError.malformedFrame
      }

      frameStart = frameEnd
    }

    if frameStart != buffer.startIndex {
      buffer.removeSubrange(buffer.startIndex..<frameStart)
    }

    return messages
  }

  /// Marks the byte stream complete and rejects a buffered partial frame.
  ///
  /// The buffered suffix is cleared whether completion succeeds or fails, so
  /// the codec can be reused for a new byte stream after the caller handles
  /// the result.
  public mutating func finish() throws {
    defer { buffer.removeAll(keepingCapacity: false) }

    guard !buffer.isEmpty else {
      return
    }

    guard buffer.count >= 4 else {
      throw CastV2FramingError.truncatedHeader(
        receivedByteCount: buffer.count
      )
    }

    let payloadLength = decodedLength(at: buffer.startIndex)
    let receivedPayloadSize = buffer.count - 4
    throw CastV2FramingError.truncatedPayload(
      expectedByteCount: payloadLength,
      receivedByteCount: receivedPayloadSize
    )
  }

  private func decodedLength(at index: Data.Index) -> Int {
    let byte0 = UInt32(buffer[index])
    let byte1 = UInt32(buffer[buffer.index(index, offsetBy: 1)])
    let byte2 = UInt32(buffer[buffer.index(index, offsetBy: 2)])
    let byte3 = UInt32(buffer[buffer.index(index, offsetBy: 3)])

    return Int(
      (byte0 << 24) |
      (byte1 << 16) |
      (byte2 << 8) |
      byte3
    )
  }
}
