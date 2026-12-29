# MongoRust

MongoRust is a small, standalone MongoDB-compatible server written in Rust.

It is designed to be:
- **Portable**: plain Rust binary, no GUI, no external service dependency.
- **Old-CPU friendly**: configured with a baseline x86-64 target (`-C target-cpu=x86-64`) so builds do not require AVX/AVX2/AVX-512.
- **Compass-friendly**: speaks the MongoDB wire protocol (OP_MSG + legacy OP_QUERY) and implements the core commands MongoDB Compass / mongosh use to connect and work with data.

> This is an independent, clean-room implementation. It is **not** the official MongoDB server and does not aim for 100% feature parity.

## Features

- MongoDB wire protocol server (OP_MSG + legacy OP_QUERY handshake)
- Works with real `mongosh` and MongoDB Compass (connect, browse, CRUD)
- Commands: `hello`/`isMaster`, `ping`, `buildInfo`, `getParameter`, `listDatabases`, `listCollections`, `dbStats`, `collStats`, `create`, `drop`, `dropDatabase`, `insert`, `find`, `update`, `delete`, `count`, `distinct`, `aggregate`, `getMore`, `killCursors`, `findAndModify`/`findOneAnd*`, `createIndexes`/`listIndexes`/`dropIndexes`, `explain` (basic planner), `serverStatus`, `connectionStatus`, `startSession`/`endSessions`/`refreshSessions`, `renameCollection`, `collMod`, `createUser`/`dropUser`/`updateUser`/`usersInfo`/`createRole`/`rolesInfo`/`grantRolesToUser`/`revokeRolesFromUser`, `saslStart`/`saslContinue`, `commitTransaction`/`abortTransaction`, and common admin no-ops.
- Query/filter: equality, dot-path, `$eq/$ne/$gt/$gte/$lt/$lte/$in/$nin/$exists/$all/$size/$type/$regex/$not/$elemMatch/$mod`, `$and/$or/$nor`
- Find options: `filter`, `sort`, `projection` (include/exclude/expression), `skip`, `limit`, `batchSize`, cursor/getMore pagination
- Updates: `$set/$unset/$inc/$mul/$min/$max/$rename/$setOnInsert/$currentDate/$addToSet/$push/$pull/$pop/$bit`, positional `$`, `upsert`, pipeline-style update, `findAndModify`
- Aggregation stages: `$match`, `$project`/`$addFields`/`$set`/`$unset`, `$sort`, `$limit`, `$skip`, `$count`, `$unwind`, `$group` (accumulators incl. `$sum/$avg/$min/$max/$first/$last/$push/$addToSet/$count/$mergeObjects/$stdDevPop/$stdDevSamp`), `$lookup` (local/foreign + pipeline/let), `$graphLookup`, `$facet`, `$bucket`/`$bucketAuto`, `$sortByCount`, `$replaceRoot`/`$replaceWith`, `$sample`, `$unionWith`, `$out`, `$merge`
- Aggregation expressions (subset, growing): arithmetic/comparison/boolean, `$cond/$ifNull/$switch/$let`, string/date/array/object operators incl. `$dateToString/$dateFromString/$dateToParts/$dateAdd/$dateDiff/$dateTrunc`, `$map/$filter/$reduce`, `$regexMatch/$regexFind/$regexFindAll`, `$getField/$setField`, `$mergeObjects`, type conversions, etc.
- Indexes: single/compound, unique enforcement, sparse flag, partial TTL reaping, `listIndexes`/`dropIndexes`/`collMod`, basic `explain` (`IXSCAN` / `COLLSCAN`)
- Transactions (single-node, snapshot-isolated, best-effort): `startTransaction` / `commitTransaction` / `abortTransaction` (wired via sessions/`lsid`+`txnNumber`)
- On-disk persistence: append-only BSON journal per collection + persisted index metadata (`.idx`) under the data directory
- SCRAM-SHA-256 auth (`createUser`, SASL) with basic built-in roles (`read`, `readWrite`, `dbAdmin`, `userAdmin`, `readAnyDatabase`, `readWriteAnyDatabase`, `dbOwner`, `root`) + custom roles
- Optional TLS (`--tls-cert` / `--tls-key`, rustls)
- No GUI, server only

## Non-AVX / old hardware

The project includes `.cargo/config.toml` that pins the baseline CPU for common x86-64 targets:

```toml
rustflags = ["-C", "target-cpu=x86-64"]
```

This avoids emitting AVX instructions by default, which makes the resulting binary suitable for older (non-AVX) CPUs.

## Build

Requires a Rust toolchain (stable).

```bash
cargo build --release
```

The binary will be at:

- Windows: `target/release/mongorust.exe`
- Linux/macOS: `target/release/mongorust`

## Run

```bash
# default: 127.0.0.1:27018, data dir ./data
mongorust

# custom options
mongorust --host 127.0.0.1 --port 27018 --data-dir ./data

# with TLS (requires cert + key PEM)
mongorust --host 127.0.0.1 --port 27018 --data-dir ./data --tls-cert ./cert.pem --tls-key ./key.pem
```

Environment variables:
- `MONGORUST_HOST` (default `127.0.0.1`)
- `MONGORUST_PORT` (default `27018`)
- `MONGORUST_DATA_DIR` (default `./data`)
- `MONGORUST_TLS_CERT` / `MONGORUST_TLS_KEY` (optional, enable TLS)

## Connect with MongoDB Compass / mongosh

Without TLS:

```text
mongodb://127.0.0.1:27018
```

With SCRAM auth (after creating a user):

```text
mongodb://user:pass@127.0.0.1:27018/?authSource=admin
```

With TLS enabled (server started with `--tls-cert`/`--tls-key`):

```text
mongodb://127.0.0.1:27018/?tls=true&tlsCAFile=<ca.pem>
```

Notes:
- When no users exist, the server runs in open (no-auth) mode. When users exist, commands require authentication/authorization.
- The default port is **27018** (not 27017) on purpose, so it does not conflict with an existing MongoDB installation that may already be running on 27017.

## Safety note (existing MongoDB installs)

MongoRust does **not** read, write, stop, or modify any existing MongoDB installation or its data. It only listens on the host/port you configure (default `27018`) and stores its own data in its own data directory (default `./data`).

If you already have MongoDB running on `27017`, keep using it as-is and connect MongoRust on `27018`.

## Data layout

```text
<data-dir>/
  <db>/
    <collection>.bson   # append-only BSON journal (I/U/D records)
    <collection>.idx    # persisted index metadata (JSON)
```

Data is journaled for durability and reloaded on startup. (Compaction is not yet implemented; the journal can grow over time.)

## Limitations

This is not a full MongoDB replacement. Not yet implemented / partial:
- Replication / sharding / change streams / watch
- Full MongoDB query/aggregation/operator coverage (a practical subset is implemented; unsupported aggregation stages return an error)
- Full transaction semantics (single-node snapshot isolation, coarse conflict detection; not multi-shard/distributed)
- Persistent B-tree index structures / query planner parity (sorted in-memory indexes + persisted index specs; basic IXSCAN/COLLSCAN explain)
- Full role/privilege model parity (common built-in roles + custom roles supported)
- Journal compaction / advanced storage engine features

## License

MIT (you can change this as needed for your project).
