# MongoRust

![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)
![Language: Rust](https://img.shields.io/badge/Language-Rust-orange.svg)
![CPU: x86--64 Baseline](https://img.shields.io/badge/CPU-x86--64%20(non--AVX)-success.svg)

A small, standalone, **MongoDB-compatible server written in Rust**—built to keep legacy **non-AVX** hardware alive and productive.

> **Vision:** `MongoRust` is an appreciation for **MongoDB** and a deliberate counter-transition to modern software bloat. As newer releases increasingly drop support for older CPUs, this project focuses on valuing legacy hardware by targeting a baseline `x86-64` instruction set without requiring AVX, AVX2, or AVX-512.

---

## Why MongoRust?

* **Portable:** Single plain Rust binary. No GUI, no external service dependencies.
* **Old-CPU Friendly:** Pinned to `-C target-cpu=x86-64` via `.cargo/config.toml` so binaries run cleanly on pre-Haswell and other non-AVX processors.
* **Tool-Compatible:** Speaks the MongoDB wire protocol (`OP_MSG` + legacy `OP_QUERY`) and works with real `mongosh` and **MongoDB Compass** (connect, browse, CRUD).
* **Safe to Coexist:** Runs on port `27018` by default and never touches existing MongoDB installations or data on port `27017`.

> *Note: This is an independent, clean-room implementation. It is not the official MongoDB server and does not aim for 100% feature parity.*

---

## Features

* **Wire Protocol & Tools:** `OP_MSG` + legacy `OP_QUERY` handshake; compatible with `mongosh` and MongoDB Compass.
* **Core Commands:** `hello`/`isMaster`, `ping`, `buildInfo`, `getParameter`, `listDatabases`, `listCollections`, `dbStats`, `collStats`, `create`, `drop`, `dropDatabase`, `insert`, `find`, `update`, `delete`, `count`, `distinct`, `aggregate`, `getMore`, `killCursors`, `findAndModify`/`findOneAnd*`, `createIndexes`/`listIndexes`/`dropIndexes`, `explain` (basic planner), `serverStatus`, `connectionStatus`, `startSession`/`endSessions`/`refreshSessions`, `renameCollection`, `collMod`, user/role management (`createUser`, `dropUser`, `updateUser`, `usersInfo`, `createRole`, `rolesInfo`, `grantRolesToUser`, `revokeRolesFromUser`), `saslStart`/`saslContinue`, `commitTransaction`/`abortTransaction`, and common admin no-ops.
* **Query & Find Options:** Equality, dot-path, `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$all`, `$size`, `$type`, `$regex`, `$not`, `$elemMatch`, `$mod`, `$and`, `$or`, `$nor`; plus filter, sort, projection, skip, limit, `batchSize`, and cursor/`getMore` pagination.
* **Updates:** `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$rename`, `$setOnInsert`, `$currentDate`, `$addToSet`, `$push`, `$pull`, `$pop`, `$bit`, positional `$`, upsert, pipeline-style update, and `findAndModify`.
* **Aggregation Pipeline:** `$match`, `$project`/`$addFields`/`$set`/`$unset`, `$sort`, `$limit`, `$skip`, `$count`, `$unwind`, `$group` (incl. `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`, `$count`, `$mergeObjects`, `$stdDevPop`, `$stdDevSamp`), `$lookup`, `$graphLookup`, `$facet`, `$bucket`/`$bucketAuto`, `$sortByCount`, `$replaceRoot`/`$replaceWith`, `$sample`, `$unionWith`, `$out`, and `$merge`.
* **Aggregation Expressions (growing subset):** Arithmetic, comparison, boolean, `$cond`/`$ifNull`/`$switch`/`$let`, string/date/array/object operators (`$dateToString`, `$dateFromString`, `$dateToParts`, `$dateAdd`, `$dateDiff`, `$dateTrunc`, `$map`, `$filter`, `$reduce`, `$regexMatch`/`$regexFind`/`$regexFindAll`, `$getField`/`$setField`, `$mergeObjects`, type conversions).
* **Indexes:** Single/compound, unique enforcement, sparse flag, partial TTL reaping, `listIndexes`/`dropIndexes`/`collMod`, basic `explain` (`IXSCAN` / `COLLSCAN`).
* **Transactions (single-node, best-effort):** Snapshot-isolated `startTransaction` / `commitTransaction` / `abortTransaction` via sessions (`lsid` + `txnNumber`).
* **Persistence:** Append-only BSON journal (`.bson`) per collection + persisted index metadata (`.idx`).
* **Security:** SCRAM-SHA-256 auth with built-in roles (`read`, `readWrite`, `dbAdmin`, `userAdmin`, `readAnyDatabase`, `readWriteAnyDatabase`, `dbOwner`, `root`) + custom roles, plus optional TLS (`rustls`).

---

## Non-AVX / Legacy Hardware Configuration

`.cargo/config.toml` pins the baseline CPU target for x86-64 builds:

```toml
rustflags = ["-C", "target-cpu=x86-64"]
