import Foundation
import XCTest
@testable import IINACastCore

final class CastV2FramingCodecTests: XCTestCase {
  func testEmptyInputProducesNoMessagesAndFinishesCleanly() throws {
    var codec = try CastV2FramingCodec()

    XCTAssertEqual(try codec.decode(Data()), [])
    XCTAssertNoThrow(try codec.finish())
  }

  func testCompleteFrameRoundTripsTypedMessage() throws {
    let encoder = try CastV2FramingCodec()
    var decoder = try CastV2FramingCodec()
    let expected = makeMessage(payload: "complete")

    let frame = try encoder.encode(expected)
    let payloadLengthByte = try XCTUnwrap(UInt8(exactly: frame.count - 4))

    XCTAssertEqual(Array(frame.prefix(4)), [0, 0, 0, payloadLengthByte])
    XCTAssertEqual(try decoder.decode(frame), [expected])
    XCTAssertNoThrow(try decoder.finish())
  }

  func testLengthPrefixUsesFourByteBigEndianEncoding() throws {
    let codec = try CastV2FramingCodec()
    let frame = try codec.encode(
      makeMessage(payload: String(repeating: "x", count: 300))
    )
    let payloadLength = UInt32(frame.count - 4)
    let expectedHeader: [UInt8] = [
      UInt8((payloadLength >> 24) & 0xFF),
      UInt8((payloadLength >> 16) & 0xFF),
      UInt8((payloadLength >> 8) & 0xFF),
      UInt8(payloadLength & 0xFF),
    ]

    XCTAssertGreaterThan(payloadLength, 255)
    XCTAssertEqual(Array(frame.prefix(4)), expectedHeader)
  }

  func testFragmentedFrameWaitsForEveryByte() throws {
    let encoder = try CastV2FramingCodec()
    var decoder = try CastV2FramingCodec()
    let expected = makeMessage(payload: "fragmented")
    let frame = try encoder.encode(expected)

    for byte in frame.dropLast() {
      XCTAssertEqual(try decoder.decode(Data([byte])), [])
    }

    XCTAssertEqual(
      try decoder.decode(Data([try XCTUnwrap(frame.last)])),
      [expected]
    )
  }

  func testCoalescedFramesAreReturnedInWireOrder() throws {
    let encoder = try CastV2FramingCodec()
    var decoder = try CastV2FramingCodec()
    let first = makeMessage(payload: "first")
    let second = makeMessage(payload: "second")
    var input = try encoder.encode(first)
    input.append(try encoder.encode(second))

    XCTAssertEqual(try decoder.decode(input), [first, second])
  }

  func testOversizedDeclaredPayloadIsRejectedBeforePayloadArrives() throws {
    var decoder = try CastV2FramingCodec(maximumPayloadSize: 8)
    let oversizedHeader = Data([0, 0, 0, 9])

    XCTAssertThrowsError(try decoder.decode(oversizedHeader)) { error in
      XCTAssertEqual(
        error as? CastV2FramingError,
        .payloadTooLarge(length: 9, maximum: 8)
      )
    }
  }

  func testOversizedEncodedPayloadIsRejected() throws {
    let encoder = try CastV2FramingCodec(maximumPayloadSize: 8)

    XCTAssertThrowsError(
      try encoder.encode(makeMessage(payload: "too large"))
    ) { error in
      guard let framingError = error as? CastV2FramingError,
            case let .payloadTooLarge(length, maximum) = framingError else {
        return XCTFail("Expected payloadTooLarge, got \(error)")
      }

      XCTAssertGreaterThan(length, maximum)
      XCTAssertEqual(maximum, 8)
    }
  }

  func testTruncatedHeaderIsReportedAtEndOfInput() throws {
    var decoder = try CastV2FramingCodec()

    XCTAssertEqual(try decoder.decode(Data([0, 0, 0])), [])
    XCTAssertThrowsError(try decoder.finish()) { error in
      XCTAssertEqual(
        error as? CastV2FramingError,
        .truncatedHeader(receivedByteCount: 3)
      )
    }
  }

  func testTruncatedPayloadIsReportedAtEndOfInput() throws {
    var decoder = try CastV2FramingCodec()

    XCTAssertEqual(try decoder.decode(Data([0, 0, 0, 3, 0x08])), [])
    XCTAssertThrowsError(try decoder.finish()) { error in
      XCTAssertEqual(
        error as? CastV2FramingError,
        .truncatedPayload(expectedByteCount: 3, receivedByteCount: 1)
      )
    }
  }

  func testMalformedProtobufPayloadIsRejected() throws {
    var decoder = try CastV2FramingCodec()
    let malformedFrame = Data([0, 0, 0, 1, 0xFF])

    XCTAssertThrowsError(try decoder.decode(malformedFrame)) { error in
      XCTAssertEqual(error as? CastV2FramingError, .malformedFrame)
    }
  }

  func testZeroLengthFrameIsRejectedAsMalformed() throws {
    var decoder = try CastV2FramingCodec()

    XCTAssertThrowsError(try decoder.decode(Data([0, 0, 0, 0]))) { error in
      XCTAssertEqual(error as? CastV2FramingError, .malformedFrame)
    }
  }

  private func makeMessage(payload: String) -> CastV2Message {
    var message = CastV2Message()
    message.protocolVersion = .castv210
    message.sourceID = "sender-0"
    message.destinationID = "receiver-0"
    message.namespace = "urn:x-cast:test"
    message.payloadType = .string
    message.payloadUtf8 = payload
    return message
  }
}
