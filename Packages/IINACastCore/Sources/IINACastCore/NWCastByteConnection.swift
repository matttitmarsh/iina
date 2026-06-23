import Foundation
import Network
import Security

/// Certificate handling for the Cast V2 TLS socket.
public enum CastTLSVerificationPolicy: Sendable {
  /// Use the platform's normal certificate-chain validation.
  case systemTrust

  /// Accept the TLS certificate and rely on Cast V2 device authentication.
  ///
  /// Chromecast receivers commonly present certificates that are not rooted
  /// in the system trust store. This mode provides encryption but does not
  /// authenticate the receiver until the device-auth protocol succeeds.
  case deferredToCastV2DeviceAuthentication
}

/// Stable setup and I/O errors from the Network.framework adapter.
public enum NWCastByteConnectionError: Error, Equatable, Sendable {
  case invalidHost
  case invalidPort(UInt16)
  case invalidReadSize(Int)
  case connectionFailed
  case cancelled
}

/// A TLS byte connection backed by `NWConnection`.
///
/// `NWConnection` is thread-safe and delivers callbacks on the private serial
/// queue. This wrapper stores only immutable references, which is the invariant
/// supporting its `@unchecked Sendable` conformance.
public final class NWCastByteConnection: CastByteConnection, @unchecked Sendable {
  private let connection: NWConnection
  private let queue: DispatchQueue

  public init(
    host: String,
    port: UInt16 = 8009,
    tlsVerificationPolicy: CastTLSVerificationPolicy
  ) throws {
    guard !host.isEmpty else {
      throw NWCastByteConnectionError.invalidHost
    }
    guard port > 0, let networkPort = NWEndpoint.Port(rawValue: port) else {
      throw NWCastByteConnectionError.invalidPort(port)
    }

    let queue = DispatchQueue(
      label: "io.iina.cast.core.connection",
      qos: .userInitiated
    )
    let tlsOptions = NWProtocolTLS.Options()

    switch tlsVerificationPolicy {
    case .systemTrust:
      break
    case .deferredToCastV2DeviceAuthentication:
      sec_protocol_options_set_verify_block(
        tlsOptions.securityProtocolOptions,
        { _, _, completion in
          completion(true)
        },
        queue
      )
    }

    let parameters = NWParameters(
      tls: tlsOptions,
      tcp: NWProtocolTCP.Options()
    )

    self.queue = queue
    self.connection = NWConnection(
      host: NWEndpoint.Host(host),
      port: networkPort,
      using: parameters
    )
  }

  public func start() async throws {
    try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { continuation in
        let completion = StartCompletion(continuation: continuation)

        connection.stateUpdateHandler = { state in
          switch state {
          case .ready:
            completion.resume(returning: ())
          case .failed:
            completion.resume(
              throwing: NWCastByteConnectionError.connectionFailed
            )
          case .cancelled:
            completion.resume(throwing: NWCastByteConnectionError.cancelled)
          case .setup, .preparing, .waiting:
            break
          @unknown default:
            completion.resume(
              throwing: NWCastByteConnectionError.connectionFailed
            )
          }
        }
        connection.start(queue: queue)
      }
    } onCancel: {
      connection.cancel()
    }
  }

  public func read(maximumByteCount: Int) async throws -> Data? {
    guard maximumByteCount > 0 else {
      throw NWCastByteConnectionError.invalidReadSize(maximumByteCount)
    }

    return try await withTaskCancellationHandler {
      while true {
        let result = try await receiveOnce(
          maximumByteCount: maximumByteCount
        )

        if let data = result.data, !data.isEmpty {
          return data
        }
        if result.isComplete {
          return nil
        }
      }
    } onCancel: {
      connection.cancel()
    }
  }

  public func write(_ data: Data) async throws -> Int {
    guard !data.isEmpty else {
      return 0
    }

    return try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { continuation in
        connection.send(
          content: data,
          contentContext: .defaultMessage,
          isComplete: false,
          completion: .contentProcessed { error in
            if error == nil {
              continuation.resume(returning: data.count)
            } else {
              continuation.resume(
                throwing: NWCastByteConnectionError.connectionFailed
              )
            }
          }
        )
      }
    } onCancel: {
      connection.cancel()
    }
  }

  public func close() async {
    connection.cancel()
  }

  private func receiveOnce(
    maximumByteCount: Int
  ) async throws -> ReceiveResult {
    try await withCheckedThrowingContinuation { continuation in
      connection.receive(
        minimumIncompleteLength: 1,
        maximumLength: maximumByteCount
      ) { data, _, isComplete, error in
        if error == nil {
          continuation.resume(
            returning: ReceiveResult(data: data, isComplete: isComplete)
          )
        } else {
          continuation.resume(
            throwing: NWCastByteConnectionError.connectionFailed
          )
        }
      }
    }
  }
}

private struct ReceiveResult: Sendable {
  let data: Data?
  let isComplete: Bool
}

/// Network state callbacks can race cancellation. This lock guards only the
/// one-shot continuation reference and is never held across suspension.
private final class StartCompletion: @unchecked Sendable {
  private let lock = NSLock()
  private var continuation: CheckedContinuation<Void, Error>?

  init(continuation: CheckedContinuation<Void, Error>) {
    self.continuation = continuation
  }

  func resume(returning value: Void) {
    takeContinuation()?.resume(returning: value)
  }

  func resume(throwing error: any Error) {
    takeContinuation()?.resume(throwing: error)
  }

  private func takeContinuation() -> CheckedContinuation<Void, Error>? {
    lock.lock()
    let continuation = continuation
    self.continuation = nil
    lock.unlock()
    return continuation
  }
}
