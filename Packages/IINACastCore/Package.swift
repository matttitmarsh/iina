// swift-tools-version: 6.2

import PackageDescription

let package = Package(
  name: "IINACastCore",
  platforms: [
    .macOS(.v11),
  ],
  products: [
    .library(
      name: "IINACastCore",
      targets: ["IINACastCore"]
    ),
  ],
  dependencies: [
    .package(
      url: "https://github.com/apple/swift-protobuf.git",
      exact: "1.38.0"
    ),
  ],
  targets: [
    .target(
      name: "IINACastCore",
      dependencies: [
        .product(name: "SwiftProtobuf", package: "swift-protobuf"),
      ],
      exclude: ["Protobuf"]
    ),
    .testTarget(
      name: "IINACastCoreTests",
      dependencies: ["IINACastCore"]
    ),
  ],
  swiftLanguageModes: [.v6]
)
