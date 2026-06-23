import Foundation

public enum CastTransportClockError: Error, Equatable, Sendable {
  case invalidInterval(TimeInterval)
}

/// A clock seam used for deterministic transport deadlines.
public protocol CastTransportClock: Sendable {
  func sleep(for seconds: TimeInterval) async throws
}

/// The monotonic clock used by production Cast transports.
public struct ContinuousCastTransportClock: CastTransportClock {
  public init() {}

  public func sleep(for seconds: TimeInterval) async throws {
    guard seconds.isFinite,
          seconds > 0,
          seconds <= TimeInterval(UInt64.max) / 1_000_000_000 else {
      throw CastTransportClockError.invalidInterval(seconds)
    }

    let nanoseconds = UInt64((seconds * 1_000_000_000).rounded(.up))
    try await Task<Never, Never>.sleep(nanoseconds: nanoseconds)
  }
}

private struct CastTimeoutReached: Error {}

func withCastTimeout<Value: Sendable>(
  after seconds: TimeInterval,
  clock: any CastTransportClock,
  operation: @escaping @Sendable () async throws -> Value
) async throws -> Value {
  try await withThrowingTaskGroup(of: Value.self) { group in
    group.addTask {
      try await operation()
    }
    group.addTask {
      try await clock.sleep(for: seconds)
      try Task.checkCancellation()
      throw CastTimeoutReached()
    }

    defer { group.cancelAll() }

    guard let result = try await group.next() else {
      throw CancellationError()
    }

    return result
  }
}

func isCastTimeout(_ error: any Error) -> Bool {
  error is CastTimeoutReached
}
