[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Rust](https://img.shields.io/badge/Built%20with-Rust-orange.svg)](https://www.rust-lang.org/)
[![Build](https://img.shields.io/badge/Build-Cargo-blue.svg)](https://doc.rust-lang.org/cargo/)

# MongoRust

**Built with Rust. Designed for older hardware.**

MongoRust is an independent MongoDB-compatible database server written in Rust.

I started this project with a simple idea: older hardware should still have a place in modern software development.

As software evolves, hardware requirements also change. Some older processors lose support for newer software, even though they are still capable of running useful services.

MongoRust is my attempt to explore another approach to database engineering, with compatibility for legacy x86-64 CPUs as one of its main considerations.

This project is still evolving.

## Why MongoRust?

MongoRust is built around two ideas.

### Older hardware still matters

Not every machine has modern CPU instruction sets such as AVX or AVX2.

I want MongoRust to be usable on older x86-64 hardware without requiring these instructions. Hardware compatibility is something I consider during development, rather than an afterthought.

### Learning from established technology

MongoDB is one of the important references behind this project.

MongoRust is not an attempt to replace the work of MongoDB, Inc. I respect the engineering behind MongoDB and use its established technology as a reference while exploring my own implementation.

I believe independent projects can learn from existing systems and develop different approaches without having to compete with them.

## Features

MongoRust currently implements a growing subset of MongoDB functionality.

### Protocol and Client Compatibility

- MongoDB wire protocol support
- `OP_MSG` and legacy `OP_QUERY`
- Connection and handshake commands
- Compatibility with `mongosh`
- Compatibility with MongoDB Compass for browsing and CRUD operations

### Database Operations

- Database and collection management
- Insert, find, update and delete
- Count and distinct
- Basic `findAndModify` operations
- Cursor management and pagination
- Collection renaming and modification

### Query Support

- Equality and comparison operators
- Logical operators
- Nested document and dot-path queries
- Array and element matching
- Regular expressions
- Sorting, projection, skip and limit

### Update Operations

- `$set` and `$unset`
- `$inc` and `$mul`
- `$min` and `$max`
- `$rename`
- `$setOnInsert`
- `$currentDate`
- Array update operators
- Upsert
- Update pipelines

### Aggregation

A growing subset of the MongoDB aggregation pipeline, including:

- `$match`
- `$project`
- `$addFields`
- `$sort`
- `$group`
- `$lookup`
- `$graphLookup`
- `$facet`
- `$unwind`
- `$bucket`
- `$unionWith`
- `$out`
- `$merge`

Aggregation expressions include arithmetic, comparison, conditional, string, date, array and object operations.

### Indexes

- Single-field and compound indexes
- Unique index enforcement
- Sparse indexes
- Partial indexes
- TTL expiration
- Basic query planning with `IXSCAN` and `COLLSCAN`

### Transactions

MongoRust includes single-node, best-effort transaction support through sessions.

This implementation is not intended to represent the full transaction guarantees of a production MongoDB deployment.

### Persistence

Data is persisted using an append-only BSON journal for each collection, alongside persisted index metadata.

### Security

- SCRAM-SHA-256 authentication
- Built-in database roles
- Custom role management
- User and role administration
- Optional TLS using Rustls

## Legacy CPU Support

MongoRust targets the baseline x86-64 instruction set.

The project includes a Cargo configuration intended to avoid generating binaries that require newer CPU instruction sets such as AVX, AVX2 or AVX-512.

This is one of the main reasons I chose to build the project in Rust.

## Building from Source

MongoRust is built with Cargo.

```bash
git clone https://github.com/me-musmuschio/mongoRust.git
cd mongoRust

cargo build --release
```

To run the project from its source directory:

```bash
cargo run --release
```

A Rust toolchain and Cargo are required.

## Connecting

MongoRust uses port `27018` by default to avoid interfering with an existing MongoDB installation on the usual port `27017`.

For example, with `mongosh`:

```bash
mongosh mongodb://localhost:27018
```

You can also try connecting through MongoDB Compass.

## Compatibility

MongoRust is an independent implementation of a subset of MongoDB functionality.

Although it supports a growing number of commands and operations, it does not aim for complete MongoDB feature parity.

Compatibility with individual MongoDB tools, drivers, commands and workloads may vary.

## Project Status

MongoRust is an ongoing engineering project.

Some functionality is implemented, while other areas still need further development, testing and compatibility work.

The feature list describes the implemented scope, not a guarantee that every operation behaves identically to the official MongoDB server.

## Acknowledgement

MongoDB has been an important source of knowledge, experience and inspiration for this project.

Thank you to the engineers and contributors behind MongoDB for the work that makes projects like this possible.

MongoRust is built with respect for existing technology, curiosity about database engineering, and the belief that older hardware deserves continued attention.

## Disclaimer

MongoRust is an independent project and is not affiliated with, endorsed by, or maintained by MongoDB, Inc.

MongoDB is a trademark of MongoDB, Inc.

This project is not a fully compatible replacement for the official MongoDB server.

## License

MIT
