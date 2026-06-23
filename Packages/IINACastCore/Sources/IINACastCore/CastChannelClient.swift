import Foundation

/// Bounded settings for one channel client.
public struct CastChannelConfiguration: Equatable, Sendable {
  public let requestTimeout: TimeInterval
  public let heartbeatInterval: TimeInterval
  public let maximumBufferedStatusCount: Int
  public let sourceID: String
  public let destinationID: String

  public init(
    requestTimeout: TimeInterval = 10,
    heartbeatInterval: TimeInterval = 5,
    maximumBufferedStatusCount: Int = 64,
    sourceID: String = CastChannelEndpoint.sender,
    destinationID: String = CastChannelEndpoint.receiver
  ) {
    self.requestTimeout = requestTimeout
    self.heartbeatInterval = heartbeatInterval
    self.maximumBufferedStatusCount = maximumBufferedStatusCount
    self.sourceID = sourceID
    self.destinationID = destinationID
  }
}

/// A generic Cast control channel layered over `CastTransport`.
///
/// Owns request correlation, per-request deadlines, heartbeat keepalive, and
/// unsolicited status delivery. It does not model discovery, receiver/media
/// commands, virtual-connection session lifecycle, or reconnection.
///
/// Request-id injection is fully Codable: a request payload is encoded to JSON,
/// re-read into a `JSONValue` object tree, given a `requestId` member, then
/// re-encoded. The pending-request map is the single completion gate; every
/// resolution path (response, timeout, cancellation, disconnect, close) removes
/// the entry before resuming its continuation, so each resumes exactly once.
public actor CastChannelClient {
  /// Unsolicited (no request-id) inbound messages in wire order.
  public nonisolated let statusMessages: AsyncStream<CastInboundMessage>

  /// Test observability only: number of in-flight correlated requests.
  var pendingRequestCountForTesting: Int { pending.count }

  private enum Lifecycle: Equatable {
    case idle
    case connecting
    case ready
    case closed
  }

  private struct PendingRequest {
    let continuation: CheckedContinuation<String, Error>
    let deadline: Task<Void, Never>
  }

  private let transport: CastTransport
  private let configuration: CastChannelConfiguration
  private let clock: any CastTransportClock
  private let statusContinuation: AsyncStream<CastInboundMessage>.Continuation

  private var lifecycle: Lifecycle = .idle
  private var nextRequestId = 1
  private var pending: [Int: PendingRequest] = [:]
  private var dispatchTask: Task<Void, Never>?
  private var heartbeatTask: Task<Void, Never>?

  private static let pingType = "PING"
  private static let pongType = "PONG"

  public init(
    transport: CastTransport,
    configuration: CastChannelConfiguration = CastChannelConfiguration(),
    clock: any CastTransportClock = ContinuousCastTransportClock()
  ) {
    let stream = AsyncStream<CastInboundMessage>.makeStream(
      bufferingPolicy: .bufferingOldest(
        configuration.maximumBufferedStatusCount
      )
    )

    self.transport = transport
    self.configuration = configuration
    self.clock = clock
    self.statusMessages = stream.stream
    self.statusContinuation = stream.continuation
  }

  /// Connects the transport and, once ready, starts dispatch and heartbeat.
  public func connect() async throws {
    guard lifecycle == .idle else {
      throw CastChannelError.invalidState
    }

    lifecycle = .connecting
    do {
      try await transport.connect()
    } catch {
      // Leave the transport owning its own teardown; collapse the channel.
      await close()
      throw error
    }

    guard lifecycle == .connecting else {
      throw CastChannelError.invalidState
    }

    lifecycle = .ready
    startDispatchTask()
    startHeartbeatTask()
  }

  /// Sends a request payload and awaits the correlated raw response payload,
  /// decoded into `Response`.
  public func request<Request: Encodable, Response: Decodable>(
    type: String,
    payload: Request,
    namespace: String,
    destinationID: String? = nil
  ) async throws -> Response {
    guard lifecycle == .ready else {
      throw CastChannelError.invalidState
    }

    let requestId = nextRequestId
    nextRequestId += 1

    let encodedPayload: String
    do {
      encodedPayload = try Self.encode(payload, injectingRequestId: requestId)
    } catch {
      throw CastChannelError.encodingFailed
    }

    let rawResponse = try await sendAndAwait(
      requestId: requestId,
      type: type,
      encodedPayload: encodedPayload,
      namespace: namespace,
      destinationID: destinationID ?? configuration.destinationID
    )

    do {
      guard let data = rawResponse.data(using: .utf8) else {
        throw CastChannelError.decodingFailed
      }
      return try JSONDecoder().decode(Response.self, from: data)
    } catch {
      throw CastChannelError.decodingFailed
    }
  }

  private func sendAndAwait(
    requestId: Int,
    type: String,
    encodedPayload: String,
    namespace: String,
    destinationID: String
  ) async throws -> String {
    try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation {
        (continuation: CheckedContinuation<String, Error>) in
        registerAndSend(
          requestId: requestId,
          continuation: continuation,
          encodedPayload: encodedPayload,
          namespace: namespace,
          destinationID: destinationID
        )
      }
    } onCancel: {
      Task { [weak self] in
        await self?.cancelRequest(requestId: requestId)
      }
    }
  }

  private func registerAndSend(
    requestId: Int,
    continuation: CheckedContinuation<String, Error>,
    encodedPayload: String,
    namespace: String,
    destinationID: String
  ) {
    guard lifecycle == .ready else {
      continuation.resume(throwing: CastChannelError.invalidState)
      return
    }
    guard !Task.isCancelled else {
      continuation.resume(throwing: CancellationError())
      return
    }

    let clock = clock
    let timeout = configuration.requestTimeout
    let deadline = Task { [weak self] in
      do {
        try await clock.sleep(for: timeout)
      } catch {
        return
      }
      await self?.expire(requestId: requestId)
    }
    pending[requestId] = PendingRequest(
      continuation: continuation,
      deadline: deadline
    )

    let message = Self.makeMessage(
      sourceID: configuration.sourceID,
      destinationID: destinationID,
      namespace: namespace,
      payload: encodedPayload
    )

    Task { [weak self] in
      await self?.dispatchSend(message, requestId: requestId)
    }
  }

  private func dispatchSend(_ message: CastV2Message, requestId: Int) async {
    do {
      try await transport.send(message)
    } catch {
      // The waiter may already be gone (timeout/cancel/disconnect raced); only
      // the entry still present is failed, exactly once.
      guard let request = resolve(requestId: requestId) else {
        return
      }
      request.continuation.resume(throwing: Self.channelError(for: error))
    }
  }

  /// Sends a fire-and-forget message with no request id and no correlation.
  public func post(
    type: String,
    payload: String,
    namespace: String,
    destinationID: String? = nil
  ) async throws {
    guard lifecycle == .ready else {
      throw CastChannelError.invalidState
    }
    let message = Self.makeMessage(
      sourceID: configuration.sourceID,
      destinationID: destinationID ?? configuration.destinationID,
      namespace: namespace,
      payload: payload
    )
    try await transport.send(message)
  }

  /// Stops dispatch and heartbeat, fails pending requests, finishes the status
  /// stream, and closes the transport. Safe repeatedly and during partial
  /// startup.
  public func close() async {
    guard lifecycle != .closed else {
      return
    }
    lifecycle = .closed

    dispatchTask?.cancel()
    dispatchTask = nil
    heartbeatTask?.cancel()
    heartbeatTask = nil

    failAllPending(with: CastChannelError.disconnected)
    statusContinuation.finish()
    await transport.close()
  }

  // MARK: - Dispatch

  private func startDispatchTask() {
    guard dispatchTask == nil else {
      return
    }
    let messages = transport.messages
    dispatchTask = Task { [weak self] in
      do {
        for try await message in messages {
          guard let self else {
            return
          }
          await self.route(message)
        }
        await self?.handleDisconnect(failure: nil)
      } catch {
        await self?.handleDisconnect(failure: error)
      }
    }
  }

  private func route(_ message: CastV2Message) {
    // Only STRING payloads are routable control messages; ignore others
    // cleanly so a binary payload never desyncs correlation.
    guard message.payloadType == .string else {
      return
    }
    let payload = message.payloadUtf8

    let header: CastChannelHeader?
    if let data = payload.data(using: .utf8) {
      header = try? JSONDecoder().decode(CastChannelHeader.self, from: data)
    } else {
      header = nil
    }

    let requestId = header?.requestId
    let type = header?.type

    if let requestId, requestId != 0 {
      // Correlated reply: resolve the matching waiter exactly once; a reply
      // with no waiter is a duplicate/late/stray and is dropped.
      if let request = resolve(requestId: requestId) {
        request.continuation.resume(returning: payload)
      }
      return
    }

    // Unsolicited platform traffic. Answer heartbeat PING locally; deliver
    // everything else to the namespace status stream.
    if message.namespace == CastChannelNamespace.heartbeat,
       type == Self.pingType {
      respondToPing(destinationID: message.sourceID)
      return
    }

    let inbound = CastInboundMessage(
      namespace: message.namespace,
      type: type,
      requestId: requestId == 0 ? nil : requestId,
      payload: payload
    )
    _ = statusContinuation.yield(inbound)
  }

  private func handleDisconnect(failure: (any Error)?) async {
    guard lifecycle != .closed else {
      return
    }
    lifecycle = .closed

    heartbeatTask?.cancel()
    heartbeatTask = nil
    // This runs inside the dispatch task's own completion, so the task is
    // already terminating; drop the reference without cancelling self.
    dispatchTask = nil

    let error: CastChannelError
    if let failure {
      error = Self.channelError(for: failure)
    } else {
      error = .disconnected
    }
    failAllPending(with: error)
    statusContinuation.finish()
  }

  // MARK: - Heartbeat

  private func startHeartbeatTask() {
    guard heartbeatTask == nil else {
      return
    }
    let interval = configuration.heartbeatInterval
    let clock = clock
    heartbeatTask = Task { [weak self] in
      while !Task.isCancelled {
        do {
          try await clock.sleep(for: interval)
        } catch {
          return
        }
        await self?.sendHeartbeatPing()
      }
    }
  }

  private func sendHeartbeatPing() async {
    guard lifecycle == .ready else {
      return
    }
    let payload = Self.simpleEnvelope(type: Self.pingType)
    let message = Self.makeMessage(
      sourceID: configuration.sourceID,
      destinationID: configuration.destinationID,
      namespace: CastChannelNamespace.heartbeat,
      payload: payload
    )
    try? await transport.send(message)
  }

  private func respondToPing(destinationID: String) {
    guard lifecycle == .ready else {
      return
    }
    let payload = Self.simpleEnvelope(type: Self.pongType)
    let message = Self.makeMessage(
      sourceID: configuration.sourceID,
      destinationID: destinationID,
      namespace: CastChannelNamespace.heartbeat,
      payload: payload
    )
    Task { [weak self] in
      try? await self?.transport.send(message)
    }
  }

  // MARK: - Completion gate

  /// Removes the pending entry for `requestId` if present, cancelling its
  /// deadline. Returns it for the single caller that observed it, guaranteeing
  /// at most one resumption per request.
  private func resolve(requestId: Int) -> PendingRequest? {
    guard let request = pending.removeValue(forKey: requestId) else {
      return nil
    }
    request.deadline.cancel()
    return request
  }

  private func expire(requestId: Int) {
    guard let request = resolve(requestId: requestId) else {
      return
    }
    request.continuation.resume(throwing: CastChannelError.requestTimedOut)
  }

  private func cancelRequest(requestId: Int) {
    guard let request = resolve(requestId: requestId) else {
      return
    }
    request.continuation.resume(throwing: CancellationError())
  }

  private func failAllPending(with error: CastChannelError) {
    let requests = pending
    pending.removeAll(keepingCapacity: false)
    for request in requests.values {
      request.deadline.cancel()
      request.continuation.resume(throwing: error)
    }
  }

  // MARK: - Encoding helpers

  private static func encode<Request: Encodable>(
    _ payload: Request,
    injectingRequestId requestId: Int
  ) throws -> String {
    let encoder = JSONEncoder()
    let data = try encoder.encode(payload)
    var tree = try JSONDecoder().decode(JSONValue.self, from: data)

    guard case var .object(members) = tree else {
      throw CastChannelError.encodingFailed
    }
    members["requestId"] = .int(requestId)
    tree = .object(members)

    let injected = try encoder.encode(tree)
    guard let string = String(data: injected, encoding: .utf8) else {
      throw CastChannelError.encodingFailed
    }
    return string
  }

  private static func simpleEnvelope(type: String) -> String {
    // A fixed, payload-free control envelope. Built by hand to avoid encoding
    // overhead and to keep the wire shape obvious.
    "{\"type\":\"\(type)\"}"
  }

  private static func makeMessage(
    sourceID: String,
    destinationID: String,
    namespace: String,
    payload: String
  ) -> CastV2Message {
    var message = CastV2Message()
    message.protocolVersion = .castv210
    message.sourceID = sourceID
    message.destinationID = destinationID
    message.namespace = namespace
    message.payloadType = .string
    message.payloadUtf8 = payload
    return message
  }

  private static func channelError(for error: any Error) -> CastChannelError {
    if let channelError = error as? CastChannelError {
      return channelError
    }
    if let transportError = error as? CastTransportError {
      switch transportError {
      case let .failed(failure):
        return .transportFailed(failure)
      case .closed, .invalidState, .writeQueueFull, .framing:
        return .disconnected
      }
    }
    return .disconnected
  }
}
