# IINACastCore

`IINACastCore` is the standalone Swift 6 control-plane package for IINA Cast.
It contains the regenerated Cast V2 protobuf model, a bounded streaming frame
codec, and an actor-owned TLS byte transport built on Network.framework. It
deliberately contains no discovery, request correlation, JSON channel model,
receiver/media commands, or IINA UI integration yet.

The transport keeps connection state, framing, receive lifetime, and its
bounded FIFO write queue under one actor. Its byte-connection and clock seams
support deterministic tests without opening a socket. Chromecast TLS can use
an explicit policy that defers receiver identity to the Cast V2 device-auth
exchange; encryption alone must not be treated as authenticated device state.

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
