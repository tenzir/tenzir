//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

namespace tenzir::storage {

enum class Provider;
enum class Op;
enum class ErrorKind;

struct Error;
class Tag;
struct ByteRange;
struct ObjectInfo;
struct CallOptions;
struct GetOptions;
struct ObjectData;
struct ReadOptions;
struct Unconditional;
struct IfAbsent;
struct IfMatch;
struct PutOptions;
struct WriteOptions;
struct ListOptions;
struct ListPage;
struct TlsConfig;
struct ProxyConfig;
struct RetryPolicy;

class ObjectReader;
class ObjectWriter;
class ObjectStore;
class ObjectStoreClient;
class AsyncObjectReader;
class AsyncObjectWriter;
class AsyncObjectStore;
class MemoryObjectStore;

struct S3Config;
class S3Client;

struct GcsConfig;
class GcsClient;

struct AzureConfig;
class AzureBlobClient;

} // namespace tenzir::storage
