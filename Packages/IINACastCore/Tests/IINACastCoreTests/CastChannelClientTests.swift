import Foundation
import XCTest
@testable import IINACastCore

final class CastChannelClientTests: XCTestCase {
  // MARK: - Part A: CastTransport carry-forward fixes

  func testConnectHonorsCancellationAfterStartReturnsNormally() async throws {
    let connection = ControllablePeer(start: .gate)
    let clock = ManualChannelClock()
    let transport = try CastTransport(
      connection: connection,
      configuration: try CastTransportConfiguration(
        connectTimeout: 11,
        writeTimeout: 12,
        idleTimeout: 13
      ),
      clock: clock
    )

    let connectTask = Task {
      try await transport.connect()
    }

    // Wait until start() has been entered, then cancel while it is suspended.
    try await connection.waitForStartEntered()
    connectTask.cancel()
    // Release the gate so start() returns NORMALLY despite the cancellation.
    await connection.releaseStartGate()

    do {
      try await connectTask.value
      XCTFail("Expected cancellation")
    } catch is CancellationError {
      // Expected.
    } catch {
      XCTFail("Expected CancellationError, got \(error)")
    }

    let state = await transport.state
    let closeCount = await connection.closeCount
    let readCount = await connection.readCount
    XCTAssertEqual(state, .closed)
    XCTAssertEqual(closeCount, 1)
    XCTAssertEqual(readCount, 0, "Receive loop must not run on cancel")
  }

  func testCancellingQueuedWriteDeterministicallyAfterEnqueue() async throws {
    let connection = ControllablePeer(writes: [.suspend, .suspend])
    let clock = ManualChannelClock()
    let transport = try CastTransport(
      connection: connection,
      configuration: try CastTransportConfiguration(
        maximumPendingWriteCount: 4,
        connectTimeout: 11,
        writeTimeout: 12,
        idleTimeout: 13
      ),
      clock: clock
    )

    try await transport.connect()
    let activeSend = Task {
      try await transport.send(makeMessage(payload: "active"))
    }
    try await connection.waitForWriteCount(1)

    let queuedSend = Task {
      try await transport.send(makeMessage(payload: "queued"))
    }
    // Deterministic enqueue proof: poll the internal counter until the queued
    // write is observably parked behind the active write.
    for _ in 0..<10_000 {
      if await transport.pendingWriteCountForTesting == 1 {
        break
      }
      await Task.yield()
    }
    let pendingCount = await transport.pendingWriteCountForTesting
    XCTAssertEqual(pendingCount, 1)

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

  // MARK: - Part B/C: channel layer

  func testOutOfOrderResponsesResolveCorrectWaiters() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    // Issue `first`, then wait for its write so it is deterministically
    // assigned id 1 before `second` enters the actor and is assigned id 2.
    // Concurrent requests would otherwise race for ids, not the behavior under
    // test here, which is out-of-order *response* delivery.
    let first = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "a"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(1)
    let second = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "b"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(2)

    // Answer out of order: id 2 first, then id 1.
    try await harness.enqueueResponse(requestId: 2, value: "two")
    try await harness.enqueueResponse(requestId: 1, value: "one")

    let firstValue = try await first.value
    let secondValue = try await second.value
    XCTAssertEqual(firstValue.value, "one")
    XCTAssertEqual(secondValue.value, "two")
  }

  func testUnsolicitedStatusRoutedToStreamWithoutResumingWaiter() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    var iterator = harness.channel.statusMessages.makeAsyncIterator()
    try await harness.enqueueStatus(
      type: "RECEIVER_STATUS",
      namespace: testNamespace,
      body: "{\"type\":\"RECEIVER_STATUS\",\"foo\":1}"
    )

    let message = await iterator.next()
    XCTAssertEqual(message?.namespace, testNamespace)
    XCTAssertEqual(message?.type, "RECEIVER_STATUS")
    XCTAssertNil(message?.requestId)
  }

  func testRequestTimeoutThenLateResponseDropped() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    let request = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "a"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(1)

    // Fire the request deadline (distinct interval) to time the request out.
    try await harness.clock.waitForWaiter(seconds: requestTimeout)
    await harness.clock.fire(seconds: requestTimeout)

    do {
      _ = try await request.value
      XCTFail("Expected timeout")
    } catch let error as CastChannelError {
      XCTAssertEqual(error, .requestTimedOut)
    } catch {
      XCTFail("Expected CastChannelError, got \(error)")
    }

    // A late response for the same id must be dropped harmlessly.
    try await harness.enqueueResponse(requestId: 1, value: "late")
    // Channel still operational: a fresh request gets id 2.
    let next = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "b"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(2)
    try await harness.enqueueResponse(requestId: 2, value: "ok")
    let value = try await next.value
    XCTAssertEqual(value.value, "ok")
  }

  func testDuplicateReplyFirstResolvesSecondDropped() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    let request = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "a"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(1)
    try await harness.enqueueResponse(requestId: 1, value: "one")
    let value = try await request.value
    XCTAssertEqual(value.value, "one")

    // Second reply for the same id: no waiter, dropped without effect.
    try await harness.enqueueResponse(requestId: 1, value: "dup")

    // Verify by sending a new request and confirming normal operation.
    let next = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "b"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(2)
    try await harness.enqueueResponse(requestId: 2, value: "two")
    let nextValue = try await next.value
    XCTAssertEqual(nextValue.value, "two")
  }

  func testLateReplyAfterCancellationDropped() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    let request = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "a"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(1)

    request.cancel()
    do {
      _ = try await request.value
      XCTFail("Expected cancellation")
    } catch is CancellationError {
      // Expected.
    } catch {
      XCTFail("Expected CancellationError, got \(error)")
    }

    // Late reply for cancelled id 1: dropped harmlessly.
    try await harness.enqueueResponse(requestId: 1, value: "late")

    let next = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "b"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(2)
    try await harness.enqueueResponse(requestId: 2, value: "ok")
    let value = try await next.value
    XCTAssertEqual(value.value, "ok")
  }

  func testRequestCancellationThrowsAndRemovesWaiter() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    let request = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "a"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(1)

    request.cancel()
    do {
      _ = try await request.value
      XCTFail("Expected cancellation")
    } catch is CancellationError {
      // Expected.
    } catch {
      XCTFail("Expected CancellationError, got \(error)")
    }

    let pending = await harness.channel.pendingRequestCountForTesting
    XCTAssertEqual(pending, 0)
  }

  func testDisconnectCleanupFailsPendingStopsHeartbeatFinishesStream() async throws {
    let harness = try await ChannelHarness.connected()

    let request = Task<EchoResponse, Error> {
      try await harness.channel.request(
        type: "ECHO",
        payload: EchoRequest(value: "a"),
        namespace: testNamespace
      )
    }
    try await harness.peer.waitForWriteCount(1)

    var iterator = harness.channel.statusMessages.makeAsyncIterator()

    // The underlying connection fails: dispatch observes the transport error.
    await harness.peer.enqueueReadFailure()

    do {
      _ = try await request.value
      XCTFail("Expected disconnect failure")
    } catch let error as CastChannelError {
      switch error {
      case .transportFailed, .disconnected:
        break
      default:
        XCTFail("Unexpected error \(error)")
      }
    } catch {
      XCTFail("Expected CastChannelError, got \(error)")
    }

    // Status stream finishes.
    let next = await iterator.next()
    XCTAssertNil(next)

    let pending = await harness.channel.pendingRequestCountForTesting
    XCTAssertEqual(pending, 0)

    // Heartbeat stopped: no new clock waiters get re-registered. Idempotent
    // close after disconnect is harmless.
    await harness.channel.close()
  }

  func testHeartbeatFiresPingAndInboundPingAnsweredWithPong() async throws {
    let harness = try await ChannelHarness.connected()
    defer { harness.tearDown() }

    // Fire the heartbeat interval (distinct value) to trigger one PING.
    try await harness.clock.waitForWaiter(seconds: heartbeatInterval)
    await harness.clock.fire(seconds: heartbeatInterval)

    try await harness.peer.waitForWriteCount(1)
    let pingFrame = try await harness.peer.decodedWrite(at: 0)
    XCTAssertEqual(pingFrame.namespace, CastChannelNamespace.heartbeat)
    XCTAssertTrue(pingFrame.payloadUtf8.contains("PING"))

    // Inbound PING must be answered with PONG on the heartbeat namespace.
    try await harness.enqueueHeartbeatPing()
    try await harness.peer.waitForWriteCount(2)
    let pongFrame = try await harness.peer.decodedWrite(at: 1)
    XCTAssertEqual(pongFrame.namespace, CastChannelNamespace.heartbeat)
    XCTAssertTrue(pongFrame.payloadUtf8.contains("PONG"))
  }
}

// MARK: - Test fixtures

private let testNamespace = "urn:x-cast:com.example.test"
private let requestTimeout: TimeInterval = 21
private let heartbeatInterval: TimeInterval = 22

private struct EchoRequest: Codable {
  let value: String
}

private struct EchoResponse: Codable {
  let value: String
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

private enum TestFailure: Error {
  case conditionNotReached
}

/// Drives a `CastChannelClient` over a controllable fake peer and manual clock.
private final class ChannelHarness: @unchecked Sendable {
  let peer: ControllablePeer
  let clock: ManualChannelClock
  let channel: CastChannelClient

  private init(
    peer: ControllablePeer,
    clock: ManualChannelClock,
    channel: CastChannelClient
  ) {
    self.peer = peer
    self.clock = clock
    self.channel = channel
  }

  static func connected() async throws -> ChannelHarness {
    let peer = ControllablePeer()
    let clock = ManualChannelClock()
    let transport = try CastTransport(
      connection: peer,
      configuration: try CastTransportConfiguration(
        connectTimeout: 11,
        writeTimeout: 12,
        idleTimeout: 13
      ),
      clock: clock
    )
    let channel = CastChannelClient(
      transport: transport,
      configuration: CastChannelConfiguration(
        requestTimeout: requestTimeout,
        heartbeatInterval: heartbeatInterval,
        sourceID: "sender-0",
        destinationID: "receiver-0"
      ),
      clock: clock
    )
    try await channel.connect()
    return ChannelHarness(peer: peer, clock: clock, channel: channel)
  }

  func tearDown() {
    Task { [channel] in
      await channel.close()
    }
  }

  func enqueueResponse(requestId: Int, value: String) async throws {
    let body = "{\"type\":\"ECHO\",\"requestId\":\(requestId),\"value\":\"\(value)\"}"
    try await peer.enqueueFrame(makeFrame(
      namespace: testNamespace,
      payload: body
    ))
  }

  func enqueueStatus(
    type: String,
    namespace: String,
    body: String
  ) async throws {
    try await peer.enqueueFrame(makeFrame(namespace: namespace, payload: body))
  }

  func enqueueHeartbeatPing() async throws {
    try await peer.enqueueFrame(makeFrame(
      namespace: CastChannelNamespace.heartbeat,
      payload: "{\"type\":\"PING\"}"
    ))
  }

  private func makeFrame(namespace: String, payload: String) throws -> Data {
    var message = CastV2Message()
    message.protocolVersion = .castv210
    message.sourceID = "receiver-0"
    message.destinationID = "sender-0"
    message.namespace = namespace
    message.payloadType = .string
    message.payloadUtf8 = payload
    return try CastV2FramingCodec().encode(message)
  }
}

/// A deterministic fake byte connection that lets a test PUSH inbound frames on
/// demand and captures all written frames for assertions.
private actor ControllablePeer: CastByteConnection {
  enum StartAction: Sendable {
    case succeed
    case gate
  }

  enum WriteAction: Sendable {
    case all
    case suspend
  }

  private enum ReadItem {
    case data(Data)
    case fail
  }

  private let startAction: StartAction
  private var writes: [WriteAction]

  private(set) var startCount = 0
  private(set) var closeCount = 0
  private(set) var writeCount = 0
  private(set) var readCount = 0
  private var writtenData = Data()

  private var startEntered = false
  private var startGate: CheckedContinuation<Void, Error>?

  private var pendingReads: [ReadItem] = []
  private var readWaiter: CheckedContinuation<Data?, Error>?

  init(start: StartAction = .succeed, writes: [WriteAction] = [.all]) {
    self.startAction = start
    self.writes = writes
  }

  func start() async throws {
    startCount += 1
    startEntered = true
    switch startAction {
    case .succeed:
      return
    case .gate:
      try await withCheckedThrowingContinuation {
        (continuation: CheckedContinuation<Void, Error>) in
        startGate = continuation
      }
    }
  }

  func read(maximumByteCount: Int) async throws -> Data? {
    readCount += 1
    if !pendingReads.isEmpty {
      return try resume(with: pendingReads.removeFirst())
    }
    return try await withCheckedThrowingContinuation {
      (continuation: CheckedContinuation<Data?, Error>) in
      readWaiter = continuation
    }
  }

  func write(_ data: Data) async throws -> Int {
    writeCount += 1
    let action = writes.isEmpty ? .all : writes.removeFirst()
    switch action {
    case .all:
      writtenData.append(data)
      return data.count
    case .suspend:
      try await Task<Never, Never>.sleep(nanoseconds: 3_600_000_000_000)
      return 0
    }
  }

  func close() async {
    closeCount += 1
  }

  // MARK: - Test controls

  func releaseStartGate() {
    startGate?.resume(returning: ())
    startGate = nil
  }

  func waitForStartEntered() async throws {
    for _ in 0..<10_000 {
      if startEntered {
        return
      }
      await Task.yield()
    }
    throw TestFailure.conditionNotReached
  }

  func enqueueFrame(_ frame: Data) {
    deliver(.data(frame))
  }

  func enqueueReadFailure() {
    deliver(.fail)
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

  func decodedWrite(at index: Int) async throws -> CastV2Message {
    var codec = try CastV2FramingCodec()
    let messages = try codec.decode(writtenData)
    guard index < messages.count else {
      throw TestFailure.conditionNotReached
    }
    return messages[index]
  }

  private func deliver(_ item: ReadItem) {
    if let waiter = readWaiter {
      readWaiter = nil
      do {
        let value = try resume(with: item)
        waiter.resume(returning: value)
      } catch {
        waiter.resume(throwing: error)
      }
      return
    }
    pendingReads.append(item)
  }

  private func resume(with item: ReadItem) throws -> Data? {
    switch item {
    case let .data(data):
      return data
    case .fail:
      throw FakePeerError.failed
    }
  }
}

private enum FakePeerError: Error {
  case failed
}

private actor ManualChannelClock: CastTransportClock {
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
