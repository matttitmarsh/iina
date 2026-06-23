import Foundation

/// Configuration rejected before a transport allocates resources.
public enum CastTransportConfigurationError: Error, Equatable, Sendable {
  case invalidReceiveChunkSize(Int)
  case invalidMaximumPendingWriteCount(Int)
  case invalidMaximumBufferedMessageCount(Int)
  case invalidConnectTimeout(TimeInterval)
  case invalidWriteTimeout(TimeInterval)
  case invalidIdleTimeout(TimeInterval)
}

/// Bounded buffering and deadline settings for one Cast transport.
public struct CastTransportConfiguration: Equatable, Sendable {
  public let maximumPayloadSize: Int
  public let receiveChunkSize: Int
  public let maximumPendingWriteCount: Int
  public let maximumBufferedMessageCount: Int
  public let connectTimeout: TimeInterval
  public let writeTimeout: TimeInterval
  public let idleTimeout: TimeInterval

  public init(
    maximumPayloadSize: Int = CastV2FramingCodec.defaultMaximumPayloadSize,
    receiveChunkSize: Int = 65_536,
    maximumPendingWriteCount: Int = 64,
    maximumBufferedMessageCount: Int = 64,
    connectTimeout: TimeInterval = 10,
    writeTimeout: TimeInterval = 10,
    idleTimeout: TimeInterval = 30
  ) throws {
    _ = try CastV2FramingCodec(maximumPayloadSize: maximumPayloadSize)

    guard receiveChunkSize > 0 else {
      throw CastTransportConfigurationError.invalidReceiveChunkSize(
        receiveChunkSize
      )
    }
    guard maximumPendingWriteCount > 0 else {
      throw CastTransportConfigurationError.invalidMaximumPendingWriteCount(
        maximumPendingWriteCount
      )
    }
    guard maximumBufferedMessageCount > 0 else {
      throw CastTransportConfigurationError.invalidMaximumBufferedMessageCount(
        maximumBufferedMessageCount
      )
    }
    guard connectTimeout.isFinite,
          connectTimeout > 0,
          connectTimeout <= TimeInterval(UInt64.max) / 1_000_000_000 else {
      throw CastTransportConfigurationError.invalidConnectTimeout(connectTimeout)
    }
    guard writeTimeout.isFinite,
          writeTimeout > 0,
          writeTimeout <= TimeInterval(UInt64.max) / 1_000_000_000 else {
      throw CastTransportConfigurationError.invalidWriteTimeout(writeTimeout)
    }
    guard idleTimeout.isFinite,
          idleTimeout > 0,
          idleTimeout <= TimeInterval(UInt64.max) / 1_000_000_000 else {
      throw CastTransportConfigurationError.invalidIdleTimeout(idleTimeout)
    }

    self.maximumPayloadSize = maximumPayloadSize
    self.receiveChunkSize = receiveChunkSize
    self.maximumPendingWriteCount = maximumPendingWriteCount
    self.maximumBufferedMessageCount = maximumBufferedMessageCount
    self.connectTimeout = connectTimeout
    self.writeTimeout = writeTimeout
    self.idleTimeout = idleTimeout
  }
}

/// A terminal reason for leaving the ready transport state.
public enum CastTransportFailure: Equatable, Sendable {
  case connectTimedOut
  case writeTimedOut
  case idleTimedOut
  case remoteClosed
  case connectionFailed
  case emptyRead
  case writeMadeNoProgress
  case invalidWriteCount(reported: Int, remaining: Int)
  case writeCancelled
  case messageBufferOverflow(maximum: Int)
  case messageConsumerTerminated
  case framing(CastV2FramingError)
}

/// Connection state owned by `CastTransport`.
public enum CastTransportState: Equatable, Sendable {
  case idle
  case connecting
  case ready
  case failed(CastTransportFailure)
  case closing
  case closed
}

/// Errors delivered to transport callers and message consumers.
public enum CastTransportError: Error, Equatable, Sendable {
  case invalidState(CastTransportState)
  case writeQueueFull(maximum: Int)
  case framing(CastV2FramingError)
  case failed(CastTransportFailure)
  case closed
}

/// An actor-owned, framed Cast V2 byte transport.
///
/// The actor serializes state and framing, owns one receive task, and drains a
/// bounded FIFO write queue. The message stream supports one logical consumer.
/// Call `close()` explicitly; it is safe during partial startup and repeatedly.
public actor CastTransport {
  /// Typed messages received in wire order.
  public nonisolated let messages: AsyncThrowingStream<CastV2Message, Error>

  public private(set) var state: CastTransportState = .idle

  /// Test observability only: number of writes queued behind the active write.
  var pendingWriteCountForTesting: Int { pendingWrites.count }

  private struct PendingWrite {
    let id: UUID
    let frame: Data
    let continuation: CheckedContinuation<Void, Error>
  }

  private enum WriteProgressError: Error {
    case madeNoProgress
    case invalidCount(reported: Int, remaining: Int)
  }

  private let connection: any CastByteConnection
  private let configuration: CastTransportConfiguration
  private let clock: any CastTransportClock
  private let messageContinuation: AsyncThrowingStream<
    CastV2Message,
    Error
  >.Continuation

  private var codec: CastV2FramingCodec
  private var receiveTask: Task<Void, Never>?
  private var writeTask: Task<Void, Never>?
  private var pendingWrites: [PendingWrite] = []
  private var activeWrite: PendingWrite?
  private var didCloseConnection = false

  public init(
    connection: any CastByteConnection,
    configuration: CastTransportConfiguration? = nil,
    clock: any CastTransportClock = ContinuousCastTransportClock()
  ) throws {
    let effectiveConfiguration: CastTransportConfiguration
    if let configuration {
      effectiveConfiguration = configuration
    } else {
      effectiveConfiguration = try CastTransportConfiguration()
    }

    let stream = AsyncThrowingStream<CastV2Message, Error>.makeStream(
      bufferingPolicy: .bufferingOldest(
        effectiveConfiguration.maximumBufferedMessageCount
      )
    )

    self.connection = connection
    self.configuration = effectiveConfiguration
    self.clock = clock
    self.codec = try CastV2FramingCodec(
      maximumPayloadSize: effectiveConfiguration.maximumPayloadSize
    )
    self.messages = stream.stream
    self.messageContinuation = stream.continuation
  }

  /// Opens the byte connection and starts the idle-bounded receive loop.
  public func connect() async throws {
    guard state == .idle else {
      throw CastTransportError.invalidState(state)
    }

    state = .connecting

    do {
      try await withCastTimeout(
        after: configuration.connectTimeout,
        clock: clock
      ) { [connection] in
        try await connection.start()
      }
    } catch {
      if Task.isCancelled {
        await close()
        throw CancellationError()
      }

      guard state == .connecting else {
        throw CastTransportError.closed
      }

      let failure: CastTransportFailure = isCastTimeout(error)
        ? .connectTimedOut
        : .connectionFailed
      await fail(with: failure)
      throw CastTransportError.failed(failure)
    }

    guard state == .connecting else {
      throw CastTransportError.closed
    }

    // The byte connection can return normally even when this task was cancelled
    // mid-start. Honor the cancellation before going ready or starting the
    // receive loop, mirroring the failure-path handling above.
    if Task.isCancelled {
      await close()
      throw CancellationError()
    }

    state = .ready
    startReceiveLoop()
  }

  /// Enqueues one message for complete, ordered frame delivery.
  public func send(_ message: CastV2Message) async throws {
    guard state == .ready else {
      throw CastTransportError.invalidState(state)
    }

    let frame: Data
    do {
      frame = try codec.encode(message)
    } catch let error as CastV2FramingError {
      throw CastTransportError.framing(error)
    } catch {
      throw CastTransportError.failed(.connectionFailed)
    }

    let id = UUID()
    try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation {
        (continuation: CheckedContinuation<Void, Error>) in
        guard !Task.isCancelled else {
          continuation.resume(throwing: CancellationError())
          return
        }
        guard state == .ready else {
          continuation.resume(
            throwing: CastTransportError.invalidState(state)
          )
          return
        }

        let pendingCount = pendingWrites.count + (activeWrite == nil ? 0 : 1)
        guard pendingCount < configuration.maximumPendingWriteCount else {
          continuation.resume(
            throwing: CastTransportError.writeQueueFull(
              maximum: configuration.maximumPendingWriteCount
            )
          )
          return
        }

        pendingWrites.append(
          PendingWrite(id: id, frame: frame, continuation: continuation)
        )
        startWriteLoopIfNeeded()
      }
    } onCancel: {
      // Cancellation handlers cannot await the actor. This bounded task only
      // transfers cancellation to the actor-owned queue and retains no owner.
      Task { [weak self] in
        await self?.cancelWrite(id: id)
      }
    }
  }

  /// Stops all work, completes the message stream, and closes the connection.
  public func close() async {
    switch state {
    case .closing, .closed:
      return
    case .idle, .connecting, .ready, .failed:
      state = .closing
    }

    receiveTask?.cancel()
    receiveTask = nil
    writeTask?.cancel()
    writeTask = nil
    failAllWrites(with: CastTransportError.closed)
    messageContinuation.finish()
    await closeConnectionIfNeeded()
    state = .closed
  }

  private func startReceiveLoop() {
    guard receiveTask == nil else {
      return
    }

    let connection = connection
    let clock = clock
    let idleTimeout = configuration.idleTimeout
    let receiveChunkSize = configuration.receiveChunkSize

    receiveTask = Task { [weak self] in
      while !Task.isCancelled {
        do {
          let data = try await withCastTimeout(
            after: idleTimeout,
            clock: clock
          ) {
            try await connection.read(
              maximumByteCount: receiveChunkSize
            )
          }

          guard let self else {
            await connection.close()
            return
          }
          guard await self.consume(data) else {
            return
          }
        } catch {
          guard !Task.isCancelled else {
            return
          }
          guard let self else {
            await connection.close()
            return
          }

          let failure: CastTransportFailure = isCastTimeout(error)
            ? .idleTimedOut
            : .connectionFailed
          await self.fail(with: failure)
          return
        }
      }
    }
  }

  private func consume(_ data: Data?) async -> Bool {
    guard state == .ready else {
      return false
    }

    guard let data else {
      do {
        try codec.finish()
      } catch let error as CastV2FramingError {
        await fail(with: .framing(error))
        return false
      } catch {
        await fail(with: .connectionFailed)
        return false
      }

      await fail(with: .remoteClosed)
      return false
    }

    guard !data.isEmpty else {
      await fail(with: .emptyRead)
      return false
    }

    let decodedMessages: [CastV2Message]
    do {
      decodedMessages = try codec.decode(data)
    } catch let error as CastV2FramingError {
      await fail(with: .framing(error))
      return false
    } catch {
      await fail(with: .connectionFailed)
      return false
    }

    for message in decodedMessages {
      switch messageContinuation.yield(message) {
      case .enqueued:
        continue
      case .dropped:
        await fail(
          with: .messageBufferOverflow(
            maximum: configuration.maximumBufferedMessageCount
          )
        )
        return false
      case .terminated:
        await fail(with: .messageConsumerTerminated)
        return false
      @unknown default:
        await fail(with: .connectionFailed)
        return false
      }
    }

    return true
  }

  private func startWriteLoopIfNeeded() {
    guard writeTask == nil else {
      return
    }

    writeTask = Task { [weak self] in
      await self?.processWriteQueue()
    }
  }

  private func processWriteQueue() async {
    while !Task.isCancelled, state == .ready {
      guard activeWrite == nil, !pendingWrites.isEmpty else {
        writeTask = nil
        return
      }

      let write = pendingWrites.removeFirst()
      activeWrite = write

      do {
        try await withCastTimeout(
          after: configuration.writeTimeout,
          clock: clock
        ) { [connection] in
          try await Self.writeEntireFrame(write.frame, to: connection)
        }
      } catch {
        guard activeWrite?.id == write.id else {
          writeTask = nil
          return
        }

        let failure = writeFailure(for: error)
        completeActiveWrite(
          id: write.id,
          with: .failure(CastTransportError.failed(failure))
        )
        await fail(with: failure)
        return
      }

      guard state == .ready, activeWrite?.id == write.id else {
        writeTask = nil
        return
      }

      completeActiveWrite(id: write.id, with: .success(()))
    }

    writeTask = nil
  }

  private static func writeEntireFrame(
    _ frame: Data,
    to connection: any CastByteConnection
  ) async throws {
    var offset = 0

    while offset < frame.count {
      try Task.checkCancellation()
      let remaining = Data(frame.dropFirst(offset))
      let writtenByteCount = try await connection.write(remaining)

      guard writtenByteCount > 0 else {
        throw WriteProgressError.madeNoProgress
      }
      guard writtenByteCount <= remaining.count else {
        throw WriteProgressError.invalidCount(
          reported: writtenByteCount,
          remaining: remaining.count
        )
      }

      offset += writtenByteCount
    }
  }

  private func writeFailure(for error: any Error) -> CastTransportFailure {
    if isCastTimeout(error) {
      return .writeTimedOut
    }
    if let progressError = error as? WriteProgressError {
      switch progressError {
      case .madeNoProgress:
        return .writeMadeNoProgress
      case let .invalidCount(reported, remaining):
        return .invalidWriteCount(
          reported: reported,
          remaining: remaining
        )
      }
    }
    return .connectionFailed
  }

  private func cancelWrite(id: UUID) async {
    if let index = pendingWrites.firstIndex(where: { $0.id == id }) {
      let write = pendingWrites.remove(at: index)
      write.continuation.resume(throwing: CancellationError())
      return
    }

    guard activeWrite?.id == id else {
      return
    }

    completeActiveWrite(id: id, with: .failure(CancellationError()))
    await fail(with: .writeCancelled)
  }

  private func completeActiveWrite(
    id: UUID,
    with result: Result<Void, Error>
  ) {
    guard let write = activeWrite, write.id == id else {
      return
    }

    activeWrite = nil
    write.continuation.resume(with: result)
  }

  private func failAllWrites(with error: any Error) {
    if let activeWrite {
      self.activeWrite = nil
      activeWrite.continuation.resume(throwing: error)
    }

    let writes = pendingWrites
    pendingWrites.removeAll(keepingCapacity: false)
    for write in writes {
      write.continuation.resume(throwing: error)
    }
  }

  private func fail(with failure: CastTransportFailure) async {
    switch state {
    case .failed, .closing, .closed:
      return
    case .idle, .connecting, .ready:
      state = .failed(failure)
    }

    receiveTask?.cancel()
    receiveTask = nil
    writeTask?.cancel()
    writeTask = nil
    failAllWrites(with: CastTransportError.failed(failure))
    messageContinuation.finish(
      throwing: CastTransportError.failed(failure)
    )
    await closeConnectionIfNeeded()
  }

  private func closeConnectionIfNeeded() async {
    guard !didCloseConnection else {
      return
    }

    didCloseConnection = true
    await connection.close()
  }
}
