import Foundation

/// A byte-stream connection used by the Cast transport.
///
/// Reads return nonempty data or `nil` for an orderly remote close. Writes may
/// report partial progress; a successful count must be in `1...data.count`.
/// Implementations must make `close()` safe to call repeatedly.
public protocol CastByteConnection: Sendable {
  func start() async throws

  func read(maximumByteCount: Int) async throws -> Data?

  func write(_ data: Data) async throws -> Int

  func close() async
}
