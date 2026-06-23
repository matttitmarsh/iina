# IINACastCore

`IINACastCore` is the standalone Swift 6 control-plane package for IINA Cast.
It contains the regenerated Cast V2 protobuf model, a bounded streaming frame
codec, an actor-owned TLS byte transport built on Network.framework, and a
channel layer that turns that transport into correlated Cast V2 control
messaging. It deliberately contains no discovery, receiver/media commands,
virtual-connection session lifecycle, reconnection, or IINA UI integration
yet.

The transport keeps connection state, framing, receive lifetime, and its
bounded FIFO write queue under one actor. Its byte-connection and clock seams
support deterministic tests without opening a socket. Chromecast TLS can use
an explicit policy that defers receiver identity to the Cast V2 device-auth
exchange; encryption alone must not be treated as authenticated device state.

The channel layer sits on the transport and owns request lifecycle: it encodes
and decodes Codable JSON payload envelopes, generates monotonic request ids,
and correlates each response through a one-shot continuation so out-of-order,
duplicate, and late replies cannot desync a waiter. The pending-request map is
a single completion gate — response, timeout, cancellation, transport-send
failure, disconnect, and close each resolve a request exactly once with no
leaked continuations. Unsolicited status messages are delivered in wire order
to a bounded namespace stream, and heartbeat keepalive runs on the injected
clock, starting only once the transport is ready and stopping on every
teardown path.

The package targets macOS 11 so it can later be integrated without raising
IINA's current deployment target. Package integration into `iina.xcodeproj` is
not part of this slice.

## Regenerating the protobuf model

The package pins SwiftProtobuf 1.38.0 for both its runtime and generator. With
Homebrew `protoc` available, run:

```sh
swift package resolve
swift build \
  --package-path .build/checkouts/swift-protobuf \
  --configuration release \
  --product protoc-gen-swift
protoc \
  --proto_path Sources/IINACastCore/Protobuf \
  --plugin protoc-gen-swift=.build/checkouts/swift-protobuf/.build/release/protoc-gen-swift \
  --swift_out Sources/IINACastCore/Generated \
  --swift_opt Visibility=Public \
  Sources/IINACastCore/Protobuf/cast_channel.proto
```

The checked-in generated source should change only when the schema or pinned
SwiftProtobuf version changes.
