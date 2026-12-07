# pdb - ISBD project

## Build and test
Requires nightly Rust and `protoc`.

```sh
make
make all
make test
make clean
```

Statistics for a file (INT64 mean, BOOL binary entropy, ASCII characters in VARCHARs):
```sh
# Run the HTTP server locally
./target/release/pdb run --address 0.0.0.0 --port 8080 --data-dir /tmp/pdb_data
cargo run -- stats resources/pan-tadeusz.isbd
```

## Docker
Build the database Docker image:
```sh
make docker
```

Run the container:
```sh
docker run --rm -p 8080:8080 \
  -v /path/to/csv_dir:/data:ro \
  -v pdb-data:/var/lib/pdb \
  isbd-mimuw-db:latest
```

## Architecture
The DB uses protobufs to store table metadata in `tableregistry.pb`. A table consists of all data files under `table/<table_id>/data/*.isdb`. COPY requests first write to a temporary file in tmp/, which then gets moved to the table's data directory.

HTTP API uses Axum to implement the interface.

Queries are split into planning and execution. The planner resolves table references and builds the plan, which is then passed to the executor and run asynchronously. What's peculiar is that since this DB is single-node, locking is done entirely via Mutexes, which wouldn't work in a real distributed system.

SELECT queries snapshot a table's current files by hard-linking them into tmp/ and delete them once the result is retrieved.

### Directory structure
```
<data_dir>/
  tableregistry.pb                    - Protobuf metastore (table IDs, names, column schemas)
  tableregistry.pb.tmp                - temporary file for atomic metastore updates
  table/<table_uuid>/data/<uuid>.isdb - committed immutable table data files
  tmp/<uuid>.isdb                     - COPY staging files and hard-linked SELECT results
```

### File format
```
"ISDB"                      - 4 B               - magic
n_parts                     - u32               - number of parts
n_cols                      - u32               - number of columns in each part
schema                      - n_cols * u8       - column data types (1 = BOOL, 2 = INT64, 3 = VARCHAR)
part_i: part * n_parts:
  n_rows                    - u32               - number of rows in this part
  column_sizes              - n_cols * u64      - physical disk size of each column in bytes
  column 0 ... column n-1   - column_sizes[i] B - encoded column data
```

### In-memory representation
A batch is a set of columns: INT64 `Vec<i64>`, BOOL bitmap `Vec<u8>`, VARCHAR `data: Vec<u8>` + `offsets`.

## Future plans
* Rework the src in Tokio to support parallel data fetching
* Support different compression methods and encodings switchable per column by storing encoding information in ColumnSchema.
* Compaction to improve performance on tables created from many small files.
* fileregistry - a registry with all files in a table to make the compaction work.
* File read cache.
