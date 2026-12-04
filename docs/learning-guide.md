# Learning guide — pending personal study

Documentation review, personal code walkthrough and an independently implemented change remain **Pending**. Implemented and verified behavior does not establish personal learning completion.

## Source-reading order

1. Read the bounded order schema, warehouse layout and command examples in `README.md`. Calculate expected row counts and integer-cent totals for the synthetic inputs.
2. Trace input validation and normalization, then the actual PyArrow schema and Parquet writer. Identify which columns are supplied and which are derived.
3. Follow warehouse initialization, ownership checks, the genesis snapshot and the `CURRENT` reference.
4. Trace append admission: canonical batch identity, global order-ID checks, writer lock, staging and full data/metadata validation.
5. Identify the publication sequence for immutable data, the immutable snapshot manifest and the atomic current-snapshot reference. Mark the fault points between these steps.
6. Follow committed-chain selection, file-inventory validation and historical reads. Explain why an unpublished manifest must not become a snapshot merely because its file exists.
7. Read the predefined DuckDB reports and actual native-engine tests, then compare staged rollback, interrupted publication, corruption and concurrent-reader cases with `docs/demo.txt`.

## Prediction and debugging exercises

- Append a batch spanning two dates. Predict its partition files, row counts, derived dates and integer-cent revenue before inspecting the real Parquet output.
- Append a second batch, then compare the genesis, first and current snapshot. Explain why an earlier snapshot remains readable without overwriting its files.
- Reorder the first input and change category capitalization/spacing without changing normalized rows. Predict whether replay creates another snapshot.
- Reuse a batch ID with different normalized rows, then reuse an existing order ID in a new batch. Explain the two conflicts separately.
- Inject failure while data is staged. Predict which temporary state is cleaned and whether the same batch can be retried.
- Inject failure after publishing data and a manifest but before advancing `CURRENT`. Predict committed query results, explicit historical verification, default verification and the next append.
- Explain why unpublished files are preserved and reported instead of automatically promoted, deleted or adopted.
- Corrupt a Parquet file or manifest. Identify which hash, schema, inventory or parent-chain check detects the problem before analytical reads.
- Pause a reader after snapshot selection and allow another writer to publish a new snapshot. Predict which inventory the first reader must use.
- Distinguish file integrity, atomic pointer replacement and a complete production ACID guarantee. Identify the limitations of a cooperating local single-writer lock.

## Interview questions

- Why use immutable data files and snapshot inventories instead of discovering all files in a directory for every query?
- How do a schema fingerprint, file hash, batch hash and parent-manifest hash serve different purposes?
- What does a snapshot pin for a concurrent reader?
- Why is staging necessary even when output files are immutable?
- Which interruption windows remain between publishing data, a manifest and `CURRENT`?
- How do exact batch replay and global record uniqueness prevent different forms of duplication?
- Why must historical queries reject manifests outside the committed chain?
- What would compaction change physically while preserving logical results and prior snapshot readability?
- Why is this educational protocol not a compatible implementation of Apache Iceberg or Delta Lake?

## Reserved independent learner challenge

**Unimplemented:** Add offline compaction into a new snapshot while preserving logical results and the readability of previous snapshots. Define immutable replacement-file publication, exact result reconciliation, retained historical inventories and interrupted-compaction handling. Preserve the original files and snapshots needed by historical readers. This implementation provides append snapshots only. Personal learning remains pending until the user genuinely completes documentation review, code walkthrough and independent work.
