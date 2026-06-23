# IINACastCore

`IINACastCore` is the standalone Swift 6 control-plane package for IINA Cast.
This first slice contains only the regenerated Cast V2 protobuf model and a
bounded streaming frame codec. It deliberately contains no networking, JSON,
or IINA UI integration.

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
