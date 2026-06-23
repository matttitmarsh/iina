import Foundation
import XCTest
@testable import IINACastCore

final class CastTransportTests: XCTestCase {
  func testConnectAndRepeatedCloseOwnConnectionExactlyOnce() async throws {
    let connection = FakeCastByteConnection()
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()

    let readyState = await transport.state
    let startCount = await connection.startCount
    XCTAssertEqual(readyState, .ready)
    XCTAssertEqual(startCount, 1)

    await transport.close()
    await transport.close()

    let closedState = await transport.state
    let closeCount = await connection.closeCount
    XCTAssertEqual(closedState, .closed)
    XCTAssertEqual(closeCount, 1)
  }

  func testReceiveLoopDecodesFragmentedAndCoalescedFrames() async throws {
    let codec = try CastV2FramingCodec()
    let first = makeMessage(payload: "first")
    let second = makeMessage(payload: "second")
    let firstFrame = try codec.encode(first)
    let secondFrame = try codec.encode(second)
    var coalescedTail = Data(firstFrame.dropFirst(2))
    coalescedTail.append(secondFrame)

    let connection = FakeCastByteConnection(
      reads: [
        .data(Data(firstFrame.prefix(2))),
        .data(coalescedTail),
        .suspend,
      ]
    )
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)
    var iterator = transport.messages.makeAsyncIterator()

    try await transport.connect()

    let receivedFirst = try await iterator.next()
    let receivedSecond = try await iterator.next()
    let state = await transport.state
    XCTAssertEqual(receivedFirst, first)
    XCTAssertEqual(receivedSecond, second)
    XCTAssertEqual(state, .ready)

    await transport.close()
  }

  func testSendLoopsUntilPartialWritesCompleteFrame() async throws {
    let connection = FakeCastByteConnection(
      writes: [.count(2), .count(3), .all]
    )
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)
    let message = makeMessage(payload: "partial writes")
    let expectedFrame = try CastV2FramingCodec().encode(message)

    try await transport.connect()
    try await transport.send(message)

    let writtenData = await connection.writtenData
    let writeCount = await connection.writeCount
    XCTAssertEqual(writtenData, expectedFrame)
    XCTAssertEqual(writeCount, 3)

    await transport.close()
  }

  func testConnectTimeoutFailsAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(start: .suspend)
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)
    let connectTask = Task {
      try await transport.connect()
    }

    try await clock.waitForWaiter(seconds: 1)
    await clock.fire(seconds: 1)

    await assertTransportError(
      from: connectTask,
      equals: .failed(.connectTimedOut)
    )
    let state = await transport.state
    let closeCount = await connection.closeCount
    XCTAssertEqual(state, .failed(.connectTimedOut))
    XCTAssertEqual(closeCount, 1)
  }

  func testWriteTimeoutFailsActiveWriteAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(writes: [.suspend])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()
    let message = makeMessage(payload: "timeout")
    let sendTask = Task {
      try await transport.send(message)
    }

    try await clock.waitForWaiter(seconds: 2)
    await clock.fire(seconds: 2)

    await assertTransportError(
      from: sendTask,
      equals: .failed(.writeTimedOut)
    )
    let state = await transport.state
    let closeCount = await connection.closeCount
    XCTAssertEqual(state, .failed(.writeTimedOut))
    XCTAssertEqual(closeCount, 1)
  }

  func testIdleTimeoutFailsReceiveLoopAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(reads: [.suspend])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()
    try await clock.waitForWaiter(seconds: 3)
    await clock.fire(seconds: 3)
    try await waitForState(.failed(.idleTimedOut), from: transport)

    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  func testCancellingActiveWriteIsTerminalAndCleansUp() async throws {
    let connection = FakeCastByteConnection(writes: [.suspend])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()
    let message = makeMessage(payload: "cancel")
    let sendTask = Task {
      try await transport.send(message)
    }
    try await connection.waitForWriteCount(1)

    sendTask.cancel()

    do {
      try await sendTask.value
      XCTFail("Expected cancellation")
    } catch is CancellationError {
      // Expected.
    } catch {
      XCTFail("Expected CancellationError, got \(error)")
    }

    try await waitForState(.failed(.writeCancelled), from: transport)
    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  func testOrderlyEOFIsAuthoritativeAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(reads: [.eof])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()
    try await waitForState(.failed(.remoteClosed), from: transport)

    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  func testTruncatedFrameAtEOFReportsFramingFailure() async throws {
    let connection = FakeCastByteConnection(
      reads: [.data(Data([0, 0, 0, 3, 0x08])), .eof]
    )
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)
    let expected = CastTransportState.failed(
      .framing(
        .truncatedPayload(expectedByteCount: 3, receivedByteCount: 1)
      )
    )

    try await transport.connect()
    try await waitForState(expected, from: transport)

    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  func testMalformedFrameFailsAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(
      reads: [.data(Data([0, 0, 0, 1, 0xFF]))]
    )
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()
    try await waitForState(
      .failed(.framing(.malformedFrame)),
      from: transport
    )

    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  func testReadFailureModelsDisconnectAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(reads: [.fail])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()
    try await waitForState(.failed(.connectionFailed), from: transport)

    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  func testWriteQueueBoundRejectsAdditionalFrame() async throws {
    let connection = FakeCastByteConnection(writes: [.suspend])
    let clock = ManualCastTransportClock()
    let configuration = try CastTransportConfiguration(
      maximumPendingWriteCount: 1,
      connectTimeout: 1,
      writeTimeout: 2,
      idleTimeout: 3
    )
    let transport = try CastTransport(
      connection: connection,
      configuration: configuration,
      clock: clock
    )

    try await transport.connect()
    let activeMessage = makeMessage(payload: "active")
    let activeSend = Task {
      try await transport.send(activeMessage)
    }
    try await connection.waitForWriteCount(1)

    do {
      try await transport.send(makeMessage(payload: "rejected"))
      XCTFail("Expected bounded queue rejection")
    } catch let error as CastTransportError {
      XCTAssertEqual(error, .writeQueueFull(maximum: 1))
    } catch {
      XCTFail("Expected CastTransportError, got \(error)")
    }

    activeSend.cancel()
    _ = await activeSend.result
    await transport.close()
  }

  func testZeroProgressWriteFailsWithoutRetryLoop() async throws {
    let connection = FakeCastByteConnection(writes: [.count(0)])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)

    try await transport.connect()

    do {
      try await transport.send(makeMessage(payload: "zero"))
      XCTFail("Expected zero-progress failure")
    } catch let error as CastTransportError {
      XCTAssertEqual(error, .failed(.writeMadeNoProgress))
    } catch {
      XCTFail("Expected CastTransportError, got \(error)")
    }

    let state = await transport.state
    let writeCount = await connection.writeCount
    let closeCount = await connection.closeCount
    XCTAssertEqual(state, .failed(.writeMadeNoProgress))
    XCTAssertEqual(writeCount, 1)
    XCTAssertEqual(closeCount, 1)
  }

  func testCloseDuringConnectReportsClosedAndClosesConnectionOnce() async throws {
    let connection = FakeCastByteConnection(start: .suspend)
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)
    let connectTask = Task {
      try await transport.connect()
    }

    // Close while still `.connecting`: the connect deadline is registered but
    // the suspended start has not resumed.
    try await clock.waitForWaiter(seconds: 1)
    await transport.close()

    // Releasing the deadline unwinds the suspended start. Connect must observe
    // the close and surface `.closed` without a second connection teardown.
    await clock.fire(seconds: 1)

    await assertTransportError(from: connectTask, equals: .closed)
    let state = await transport.state
    let closeCount = await connection.closeCount
    XCTAssertEqual(state, .closed)
    XCTAssertEqual(closeCount, 1)
  }

  func testCancellingQueuedWriteIsTerminalForThatWriteOnly() async throws {
    let connection = FakeCastByteConnection(writes: [.suspend, .suspend])
    let clock = ManualCastTransportClock()
    let configuration = try CastTransportConfiguration(
      maximumPendingWriteCount: 4,
      connectTimeout: 1,
      writeTimeout: 2,
      idleTimeout: 3
    )
    let transport = try CastTransport(
      connection: connection,
      configuration: configuration,
      clock: clock
    )

    try await transport.connect()
    let activeMessage = makeMessage(payload: "active")
    let queuedMessage = makeMessage(payload: "queued")
    let activeSend = Task {
      try await transport.send(activeMessage)
    }
    try await connection.waitForWriteCount(1)

    // The active write is suspended, so the write loop cannot promote the
    // queued send; it stays pending behind the active write.
    let queuedSend = Task {
      try await transport.send(queuedMessage)
    }
    // Give the queued send turns to enqueue before cancelling. The observable
    // outcome holds whether it enqueues first or is cancelled pre-enqueue:
    // only that send fails, and the ready transport survives.
    for _ in 0..<50 {
      await Task.yield()
    }
    queuedSend.cancel()

    do {
      try await queuedSend.value
      XCTFail("Expected cancellation")
    } catch is CancellationError {
      // Expected.
    } catch {
      XCTFail("Expected CancellationError, got \(error)")
    }

    let state = await transport.state
    let closeCount = await connection.closeCount
    XCTAssertEqual(state, .ready)
    XCTAssertEqual(closeCount, 0)
    XCTAssertFalse(activeSend.isCancelled)

    activeSend.cancel()
    _ = await activeSend.result
    await transport.close()
  }

  func testInvalidWriteCountFailsWriteAndClosesConnection() async throws {
    let connection = FakeCastByteConnection(writes: [.count(9_999)])
    let clock = ManualCastTransportClock()
    let transport = try makeTransport(connection: connection, clock: clock)
    let message = makeMessage(payload: "overrun")
    let frame = try CastV2FramingCodec().encode(message)
    let expected = CastTransportError.failed(
      .invalidWriteCount(reported: 9_999, remaining: frame.count)
    )

    try await transport.connect()

    do {
      try await transport.send(message)
      XCTFail("Expected invalid-write-count failure")
    } catch let error as CastTransportError {
      XCTAssertEqual(error, expected)
    } catch {
      XCTFail("Expected CastTransportError, got \(error)")
    }

    let state = await transport.state
    let writeCount = await connection.writeCount
    let closeCount = await connection.closeCount
    XCTAssertEqual(
      state,
      .failed(.invalidWriteCount(reported: 9_999, remaining: frame.count))
    )
    XCTAssertEqual(writeCount, 1)
    XCTAssertEqual(closeCount, 1)
  }

  func testMessageBufferOverflowFailsAndClosesConnection() async throws {
    let codec = try CastV2FramingCodec()
    var coalesced = try codec.encode(makeMessage(payload: "first"))
    coalesced.append(try codec.encode(makeMessage(payload: "second")))

    let connection = FakeCastByteConnection(
      reads: [.data(coalesced), .suspend]
    )
    let clock = ManualCastTransportClock()
    let configuration = try CastTransportConfiguration(
      maximumBufferedMessageCount: 1,
      connectTimeout: 1,
      writeTimeout: 2,
      idleTimeout: 3
    )
    let transport = try CastTransport(
      connection: connection,
      configuration: configuration,
      clock: clock
    )

    // No consumer drains `messages`, so the second coalesced frame overruns the
    // one-slot bounded buffer and must fail the transport rather than drop it.
    try await transport.connect()
    try await waitForState(
      .failed(.messageBufferOverflow(maximum: 1)),
      from: transport
    )

    let closeCount = await connection.closeCount
    XCTAssertEqual(closeCount, 1)
  }

  private func makeTransport(
    connection: FakeCastByteConnection,
    clock: ManualCastTransportClock
  ) throws -> CastTransport {
    let configuration = try CastTransportConfiguration(
      connectTimeout: 1,
      writeTimeout: 2,
      idleTimeout: 3
    )
    return try CastTransport(
      connection: connection,
      configuration: configuration,
      clock: clock
    )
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

  private func waitForState(
    _ expected: CastTransportState,
    from transport: CastTransport
  ) async throws {
    for _ in 0..<10_000 {
      if await transport.state == expected {
        return
      }
      await Task.yield()
    }

    throw TestFailure.conditionNotReached
  }

  private func assertTransportError(
    from task: Task<Void, Error>,
    equals expected: CastTransportError,
    file: StaticString = #filePath,
    line: UInt = #line
  ) async {
    do {
      try await task.value
      XCTFail("Expected transport error", file: file, line: line)
    } catch let error as CastTransportError {
      XCTAssertEqual(error, expected, file: file, line: line)
    } catch {
      XCTFail("Expected CastTransportError, got \(error)", file: file, line: line)
    }
  }
}

private enum TestFailure: Error {
  case conditionNotReached
}

private enum FakeConnectionError: Error {
  case failed
}

private actor FakeCastByteConnection: CastByteConnection {
  enum StartAction: Sendable {
    case succeed
    case fail
    case suspend
  }

  enum ReadAction: Sendable {
    case data(Data)
    case eof
    case fail
    case suspend
  }

  enum WriteAction: Sendable {
    case all
    case count(Int)
    case fail
    case suspend
  }

  private let startAction: StartAction
  private var reads: [ReadAction]
  private var writes: [WriteAction]
  private(set) var startCount = 0
  private(set) var closeCount = 0
  private(set) var writeCount = 0
  private(set) var writtenData = Data()

  init(
    start: StartAction = .succeed,
    reads: [ReadAction] = [.suspend],
    writes: [WriteAction] = [.all]
  ) {
    self.startAction = start
    self.reads = reads
    self.writes = writes
  }

  func start() async throws {
    startCount += 1
    switch startAction {
    case .succeed:
      return
    case .fail:
      throw FakeConnectionError.failed
    case .suspend:
      try await suspendUntilCancelled()
    }
  }

  func read(maximumByteCount: Int) async throws -> Data? {
    let action = reads.isEmpty ? .suspend : reads.removeFirst()
    switch action {
    case let .data(data):
      return data
    case .eof:
      return nil
    case .fail:
      throw FakeConnectionError.failed
    case .suspend:
      try await suspendUntilCancelled()
      return nil
    }
  }

  func write(_ data: Data) async throws -> Int {
    writeCount += 1
    let action = writes.isEmpty ? .all : writes.removeFirst()
    switch action {
    case .all:
      writtenData.append(data)
      return data.count
    case let .count(count):
      if count > 0, count <= data.count {
        writtenData.append(data.prefix(count))
      }
      return count
    case .fail:
      throw FakeConnectionError.failed
    case .suspend:
      try await suspendUntilCancelled()
      return 0
    }
  }

  func close() async {
    closeCount += 1
  }

  func waitForWriteCount(_ expected: Int) async throws {
    for _ in 0..<10_000 {
      if writeCount >= expected {
        return
      }
      await Task.yield()
    }

    throw TestFailure.conditionNotReached
  }

  private func suspendUntilCancelled() async throws {
    try await Task<Never, Never>.sleep(nanoseconds: 3_600_000_000_000)
  }
}

private actor ManualCastTransportClock: CastTransportClock {
  private struct Waiter {
    let id: UUID
    let seconds: TimeInterval
    let continuation: CheckedContinuation<Void, Error>
  }

  private var waiters: [Waiter] = []

  func sleep(for seconds: TimeInterval) async throws {
    let id = UUID()
    try await withTaskCancellationHandler {
      try Task.checkCancellation()
      try await withCheckedThrowingContinuation { continuation in
        waiters.append(
          Waiter(id: id, seconds: seconds, continuation: continuation)
        )
      }
    } onCancel: {
      Task { [weak self] in
        await self?.cancel(id: id)
      }
    }
  }

  func waitForWaiter(seconds: TimeInterval) async throws {
    for _ in 0..<10_000 {
      if waiters.contains(where: { $0.seconds == seconds }) {
        return
      }
      await Task.yield()
    }

    throw TestFailure.conditionNotReached
  }

  func fire(seconds: TimeInterval) {
    let matching = waiters.filter { $0.seconds == seconds }
    waiters.removeAll { $0.seconds == seconds }
    for waiter in matching {
      waiter.continuation.resume(returning: ())
    }
  }

  private func cancel(id: UUID) {
    guard let index = waiters.firstIndex(where: { $0.id == id }) else {
      return
    }

    let waiter = waiters.remove(at: index)
    waiter.continuation.resume(throwing: CancellationError())
  }
}
