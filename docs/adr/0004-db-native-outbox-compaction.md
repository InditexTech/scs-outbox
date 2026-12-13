# ADR-0004: Database-Native Outbox Message Compaction

| Field       | Value                        |
|-------------|------------------------------|
| **Status**  | Accepted                     |
| **Date**    | 2026-12-09                   |
| **Authors** | scs-outbox team              |

---

## Context

Some applications generate multiple sequential events for the same entity before the outbox publisher processes them. When downstream consumers only care about the latest state of that entity, publishing every intermediate event creates unnecessary broker and consumer load.

Issue [#90](https://github.com/InditexTech/scs-outbox/issues/90) proposes compacting pending outbox messages before publishing so that only the latest pending message per compaction group (for example, matching destination and Kafka key) is published and earlier, superseded messages are removed from the outbox.

The design must satisfy the following constraints:

1. **Opt-in and 100% backwards compatible** — compaction is disabled by default; existing applications experience no behavioural, API, or database schema changes unless they explicitly opt in.
2. **Strict bean isolation** — compaction components live in dedicated beans and auto-configurations that are only instantiated and injected when compaction is configured.
3. **Flexible, user-controlled filtering** — applications must be able to decide *which* messages are eligible for compaction and *how* compaction groups are derived (e.g., by destination/binding, headers, event type, or custom logic), rather than being locked into a single hard-coded rule.
4. **No `batch-size` compaction boundary** — compaction must consider **all** pending messages in the outbox for a given key, not just the subset returned by `scs-outbox.publishing.batch-size`. Limiting compaction to a single fetched batch would still publish superseded intermediate messages whenever the pending backlog exceeds `batch-size`.
5. **Preserve at-least-once delivery and ordering** — superseded messages must never be deleted before the winning message has been synchronously acknowledged by the broker, and concurrent writes must never be silently lost.

---

## Decision

scs-outbox supports **opt-in, database-native outbox compaction** driven by a nullable `COMPACTION_KEY` field (computed at capture time through user-customizable filter/extractor beans) and a DB-native compacted query and atomic delete encapsulated in dedicated repository implementations.

### Mechanism

Compaction is split cleanly across the two existing outbox phases without modifying the core publishing orchestration (`OutboxPublishingTask`, `ParallelPublisher`, `OutboxMessagePublisher`, `scs-outbox-serialization`, or `scs-outbox-archive`):

1. **Capture phase (optional key resolution):** When compaction is enabled, `MessageCaptureTxService` receives an optional `CompactionKeyResolver` bean. Before saving an `OutboxMessage`, the resolver evaluates the configured `CompactionFilter` and `CompactionKeyExtractor` to compute a nullable `String compactionKey`. Messages that are excluded by the filter or lack a compaction key (such as keyless Kafka messages) receive `compactionKey = null`.
2. **Publishing phase (DB-native compacted read and atomic delete):** Dedicated repository implementations (`CompactingJdbcOutboxMessageRepository` with PostgreSQL/MariaDB variants, and `CompactingMongoDbOutboxMessageRepository`) implement `OutboxMessageRepository`:
   - `save(..)` persists `compactionKey` (and lets JDBC assign a monotonic `COMPACTION_SEQ`).
   - `findAllOrderByCapturedAt*(maxResults)` lets the database compact across the **entire** pending table/collection and returns at most `maxResults` (`batch-size`) surviving messages (the latest per `(destination, compactionKey)` plus all uncompacted `compactionKey == null` messages), ordered by `capturedAt` ascending.
   - `delete(message)` runs inside the repository's own `@Transactional(propagation = Propagation.REQUIRED)` boundary **after** `StreamBridge.send(..)` succeeds synchronously (`OutboxMessagePublisher.publish(..)` itself is intentionally non-transactional since PR #159 to avoid holding DB connections during broker I/O), atomically deleting both the published winning message and all older superseded messages for that `(destination, compactionKey)`.

#### Alternatives considered and rejected

| Alternative | Why it was rejected |
|-------------|---------------------|
| **In-memory compaction of the fetched `batch-size` window** | Introduces an unacceptable batch-window boundary: when pending rows exceed `batch-size`, an entity's older event in batch 1 is published even though a newer event already sits in batch 5. |
| **Two-phase full-table metadata scan in memory** (keyset-paginated scan omitting `PAYLOAD`, followed by `findAllByIds` for winners) | Avoids schema changes and eliminates the `batch-size` boundary, but scales linearly (`O(N)` rows scanned and tracked per publish cycle) with total backlog size. Under multi-million-row outage backlogs, scanning all metadata on every tick degrades throughput and memory predictability. |
| **Capture-time upsert / replace-on-save** | Moves lock contention and deadlock risk onto the application's hot `@Transactional` business write path whenever concurrent transactions touch the same or multiple keys. Concurrent transactions committing out of order can also overwrite newer state with older state unless callers already hold pessimistic entity locks. |
| **Reusing `KafkaKeyGroupingKeyGenerator` for compaction** | `KafkaKeyGroupingKeyGenerator` builds `destination + "-" + headers.get(KafkaHeaders.KEY)`. Reusing it for compaction would collapse all `null`-key messages into `"dest-null"` (silently discarding unrelated keyless messages) and allows delimiter collisions (`"a-b"+"c"` vs `"a"+"b-c"`). |
| **DB-native compaction via opt-in `COMPACTION_KEY` (+ `COMPACTION_SEQ` on JDBC) in isolated repositories (chosen)** | Eliminates the `batch-size` boundary completely, scales to large backlogs with `O(batchSize)` JVM memory, leaves the hot capture path lock-free, keeps default repositories and schemas 100% untouched when disabled, and preserves all existing publishing, archiving, and metrics contracts. |

---

### Opt-in database schema

scs-outbox does not ship Flyway/Liquibase migrations; applications manage their own DDL using the scripts documented in `README.md`. When compaction is **disabled** (default), the default repositories never reference the compaction columns, so existing schemas continue to work unchanged.

When compaction is **enabled**, JDBC applications add two columns and an index to `SCS_OUTBOX`; MongoDB requires no schema migration (only an optional index):

#### PostgreSQL

```sql
ALTER TABLE SCS_OUTBOX
  ADD COLUMN COMPACTION_KEY varchar(512),
  ADD COLUMN COMPACTION_SEQ bigint GENERATED ALWAYS AS IDENTITY;

CREATE INDEX scs_outbox_compaction_idx
  ON SCS_OUTBOX (DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC)
  WHERE COMPACTION_KEY IS NOT NULL;
```

#### MariaDB

```sql
ALTER TABLE SCS_OUTBOX
  ADD COLUMN COMPACTION_KEY varchar(500),
  ADD COLUMN COMPACTION_SEQ bigint NOT NULL AUTO_INCREMENT,
  ADD UNIQUE INDEX scs_outbox_seq_idx (COMPACTION_SEQ),
  ADD INDEX scs_outbox_compaction_idx (DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC);
```

#### MongoDB (optional recommended index)

```javascript
db.SCS_OUTBOX.createIndex(
  { "destination": 1, "compactionKey": 1, "capturedAt": -1, "_id": -1 },
  { partialFilterExpression: { "compactionKey": { $type: "string" } } }
);
```

#### Design rationale for `COMPACTION_SEQ` and separate `DESTINATION`

- **Why `COMPACTION_SEQ` is required on JDBC:** `CAPTURED_AT` is generated by `Instant.now()` on each application pod (subject to clock skew) and is stored as `TIMESTAMP` in MariaDB, which defaults to 1-second precision. `ID` is a random UUIDv4. Deleting superseded rows by `CAPTURED_AT <= ?` or `(CAPTURED_AT = ? AND ID <= ?)` could silently delete a *newer* message committed in the same second (or from a pod whose clock trails) whose random UUID sorts lower than the winner's UUID. A database-generated monotonic `COMPACTION_SEQ` guarantees an unambiguous total order and makes `COMPACTION_SEQ <= winner.seq` completely immune to timestamp ties, clock skew, and concurrent same-second inserts.
- **Why `DESTINATION` is kept separate from `COMPACTION_KEY`:** `DESTINATION` is already a first-class column on `SCS_OUTBOX`. Partitioning by `(DESTINATION, COMPACTION_KEY)` eliminates delimiter collisions, keeps `COMPACTION_KEY` readable for troubleshooting, works naturally with `DESTINATION NOT IN (:pausedDestinations)`, and guarantees that even a simple custom key extractor (e.g., returning only `entityId`) can never compact messages across different topics.
- **Zero-downtime rollout:** Adding `COMPACTION_KEY` (nullable) and `COMPACTION_SEQ` (auto-populated by PostgreSQL `IDENTITY` / MariaDB `AUTO_INCREMENT`) leaves pre-existing rows with `COMPACTION_KEY = NULL`, so they drain safely without compaction.
- **Fail-fast startup validation:** Consistent with [ADR-0003](0003-automatic-synchronous-producer-configuration.md), when JDBC compaction is enabled, `JdbcCompactionAutoConfiguration` verifies via `DatabaseMetaData` at startup that `COMPACTION_KEY` and `COMPACTION_SEQ` exist on the configured outbox table and fails fast with an actionable error message if they are missing.

---

### Query and deletion semantics

#### JDBC fetch (globally compacted across the entire table)

- **PostgreSQL** (`CompactingPostgresqlJdbcOutboxMessageRepository`, leveraging `DISTINCT ON` with the partial index and static `ANY (?)` / `LIMIT ?` parameters):

```sql
SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
FROM (
  (
    SELECT DISTINCT ON (DESTINATION, COMPACTION_KEY)
      ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
    FROM SCS_OUTBOX
    WHERE COMPACTION_KEY IS NOT NULL
      AND NOT (DESTINATION = ANY (?))
    ORDER BY DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC
  )
  UNION ALL
  (
    SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
    FROM SCS_OUTBOX
    WHERE COMPACTION_KEY IS NULL
      AND NOT (DESTINATION = ANY (?))
  )
) pending
ORDER BY CAPTURED_AT ASC, COMPACTION_SEQ ASC
LIMIT ?
```

- **MariaDB and generic JDBC** (`CompactingJdbcOutboxMessageRepository`, standard SQL window function):

```sql
WITH compacted AS (
  SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ,
         ROW_NUMBER() OVER (
           PARTITION BY DESTINATION, COMPACTION_KEY
           ORDER BY COMPACTION_SEQ DESC
         ) AS rn
  FROM SCS_OUTBOX
  WHERE COMPACTION_KEY IS NOT NULL
    -- [AND DESTINATION NOT IN (?, ...)]
)
SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
FROM (
  SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
  FROM compacted
  WHERE rn = 1
  UNION ALL
  SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
  FROM SCS_OUTBOX
  WHERE COMPACTION_KEY IS NULL
    -- [AND DESTINATION NOT IN (?, ...)]
) pending
ORDER BY CAPTURED_AT ASC, COMPACTION_SEQ ASC
LIMIT ?
```

#### JDBC atomic deletion

`OutboxMessage` carries an optional `@Nullable String compactionKey` and a transient `@Nullable Object compactionToken` (excluded from serialization, broker headers, `equals`, `hashCode`, and `toString`). On JDBC, `compactionToken` holds the winner's `COMPACTION_SEQ`.

In `CompactingJdbcOutboxMessageRepository.delete(..)` (inside its own `@Transactional(propagation = Propagation.REQUIRED)` boundary, invoked **only after `StreamBridge.send(..)` returns `true`**):

- When `compactionKey == null`: executes `DELETE FROM SCS_OUTBOX WHERE ID = ?`.
- When `compactionKey != null`: executes:

```sql
DELETE FROM SCS_OUTBOX
WHERE ID = ?
   OR (DESTINATION = ? AND COMPACTION_KEY = ? AND COMPACTION_SEQ <= ?)
```

#### MongoDB fetch and snapshot-exact deletion

- **Fetch (`CompactingMongoDbOutboxMessageRepository`):** Runs an aggregation pipeline over the full collection:
  1. Optional `$match: { destination: { $nin: pausedDestinations } }`.
  2. `$sort: { destination: 1, compactionKey: 1, capturedAt: -1, _id: -1 }`.
  3. `$group` by `{ destination: "$destination", key: { $ifNull: ["$compactionKey", "$_id"] }, keyless: { $ne: [{ $type: "$compactionKey" }, "string"] } }`, keeping `latest: { $first: "$$ROOT" }` and `supersededIds: { $push: "$_id" }` (for keyed groups).
  4. `$sort: { "latest.capturedAt": 1, "latest._id": 1 }` and `$limit: batchSize`.
- **Delete:** Attaches `supersededIds` as the transient `compactionToken`. On `delete(message)`, executes `remove(Criteria.where("_id").in(supersededIds))`. Deleting only the exact `_id`s observed in the aggregation snapshot prevents any concurrent same-millisecond insert from being accidentally deleted.

#### Ordering, keyless messages, retries, and failures

- **Keyless messages (`COMPACTION_KEY IS NULL`):** Never compacted; preserved and published in their original order alongside compacted winners.
- **Cross-key causal ordering:** Given `M1(key=A, seq=1)`, `M2(key=B, seq=2)`, `M3(key=A, seq=3)` under `DESTINATION` grouping, the query returns `[M2, M3]` (ordered by the winner's `CAPTURED_AT, COMPACTION_SEQ`). `M2` is published before `M3`. If `M2` fails, `ParallelPublisher` halts the group without publishing `M3` or deleting `M1`.
- **Publishing failure and retry:** If `StreamBridge.send(winner)` fails or throws, `delete(winner)` is never invoked. Both the winner and all superseded rows remain intact in the outbox and will be compacted again on the next retry (including any newer events that arrived in the meantime).
- **Deserialization errors:** Both compacting repositories preserve the existing stop-on-first-deserialization-error behaviour for returned winners. Older superseded rows are never read or deserialized, so a corrupted payload on an already-superseded message does not block publishing and is cleaned up when the newer message succeeds.

---

### Bean isolation and configuration

Compaction is strictly opt-in via:

```yaml
scs-outbox:
  publishing:
    compaction:
      enabled: false          # default; zero compaction beans are created when false or absent
      inclusions: []          # optional exact destination names or regex:<pattern>
      exclusions: []          # optional exact destination names or regex:<pattern> (takes precedence)
```

All compaction beans are isolated in dedicated `@AutoConfiguration` classes gated by `@ConditionalOnProperty(value = "scs-outbox.publishing.compaction.enabled", havingValue = "true", matchIfMissing = false)`:

| Module | Auto-Configuration | Ordering | Beans registered (only when enabled) |
|--------|--------------------|----------|--------------------------------------|
| `scs-outbox-core` | `OutboxCompactionAutoConfiguration` | `before = OutboxAutoConfiguration.class` | `CompactionProperties` (`@RefreshScope`), `CompactionFilter` (`@ConditionalOnMissingBean`), `CompactionKeyExtractor` (`@ConditionalOnMissingBean`), `CompactionKeyResolver` |
| `scs-outbox-jdbc` | `JdbcCompactionAutoConfiguration` | `before = JdbcOutboxAutoConfiguration.class` | `outboxMessageRepository` and `publishingOutboxMessageRepository` (`CompactingJdbcOutboxMessageRepository` / PostgreSQL / MariaDB variants) + startup schema column validation |
| `scs-outbox-mongodb` | `MongoDbCompactionAutoConfiguration` | `before = MongoDbOutboxAutoConfiguration.class` | `outboxMessageRepository` and `publishingOutboxMessageRepository` (`CompactingMongoDbOutboxMessageRepository`) |

- `JdbcOutboxAutoConfiguration` and `MongoDbOutboxAutoConfiguration` guard their default repository bean definitions with `@ConditionalOnMissingBean(name = ...)`, so they back off cleanly when compaction auto-configuration registers the compacting repositories and remain the sole beans when compaction is disabled.
- `OutboxAutoConfiguration` injects `ObjectProvider<CompactionKeyResolver>` into `MessageCaptureTxService` (which keeps its existing 2-argument constructor intact and adds an overload accepting `@Nullable CompactionKeyResolver`).
- When `scs-outbox.publishing.compaction.enabled` is `false` or absent, **no compaction beans exist in the `ApplicationContext`**.

---

### Extensible user filtering

Applications control compaction behaviour at two levels without rewriting repository or publishing logic:

1. **`CompactionFilter` (`@FunctionalInterface`)** — decides whether an individual message is eligible for compaction:

```java
@FunctionalInterface
public interface CompactionFilter {
  boolean shouldCompact(OutboxMessage message);
}
```

- **Default (`PropertyBasedCompactionFilter`, `@ConditionalOnMissingBean`):** Matches `message.getDestination()` against `scs-outbox.publishing.compaction.inclusions` and `exclusions` using `BindingMatcher` (exact destination names and `regex:` patterns, exclusions taking precedence). Matching by `bindingName` can be implemented in a one-line custom `CompactionFilter` bean.
- **Custom override:** Applications can supply their own `@Bean CompactionFilter` to decide per message based on destination, binding, custom headers (e.g., `event-type`, `compactable`), or payload. Returning `false` stores `COMPACTION_KEY = NULL` so the message is never compacted.

2. **`CompactionKeyExtractor` (`@FunctionalInterface`)** — derives the compaction key within the message's destination:

```java
@FunctionalInterface
public interface CompactionKeyExtractor {
  Optional<String> extractKey(OutboxMessage message);
}
```

- **Default (`KafkaKeyCompactionKeyExtractor`, `@ConditionalOnMissingBean`):** Reads `KafkaHeaders.KEY` (`kafka_messageKey`), returns `Optional.empty()` when absent or `null`, and deterministically encodes `byte[]` (Base64) and other key types to `String`.
- **Custom override:** Applications can supply their own `@Bean CompactionKeyExtractor` to compute composite keys (for example, `eventType + ":" + entityId`) so topics carrying multiple event types can compact safely per event type.

3. **Optional publish-time hook (`OutboxMessagePublishFilter`):** Optional `OutboxMessagePublishFilter` beans (injected as `List<OutboxMessagePublishFilter>` into `OutboxPublishingTask`) can be registered independently if an application also needs publish-time filtering on surviving messages (returning `false` skips/defers a message for the current cycle without deleting it, e.g. for delayed delivery or per-message throttling). When none are registered, no filter executes.

---

### Interaction with existing features

- **Grouping strategies (`DESTINATION`, `KAFKA_MESSAGE_KEY`, `CUSTOM_GROUPING_KEY`):** Fully decoupled from compaction and unchanged; grouping runs on the compacted batch returned by the repository.
- **Global and per-destination pause:** `paused` and `paused-destinations` continue to work identically; paused destinations are excluded before compaction in both SQL and MongoDB queries.
- **Archiving (`scs-outbox-archive`):** `OutboxMessagePublisherInterceptor.postSend(message)` is invoked only for messages actually sent to the broker. Superseded messages that were never published are **not** archived.
- **Metrics (`scs-outbox-metrics`):** `OutboxMessagePublisher.publish(OutboxMessage)` keeps its exact single-argument signature, so `PublishingDelayMeter`'s AspectJ pointcut (`args(message)`) remains unaffected. `outbox.publishing.messages` continues counting published messages, and `outbox.messages.pending` continues reporting total pending rows in `SCS_OUTBOX`.
- **Serialization (`scs-outbox-serialization`):** Unchanged; `compactionKey` is persisted directly by the compacting repositories, and `compactionToken` is never serialized or forwarded to Kafka.

---

## Consequences

### Positive

- Compaction operates across the **entire pending outbox table/collection**, completely eliminating the `batch-size` compaction boundary.
- JVM memory during publishing remains `O(batchSize)` even when a backlog grows to millions of pending rows.
- Zero runtime, schema, or Spring context overhead when compaction is disabled (100% backwards compatible).
- Core publishing, grouping, archiving, metrics, and serialization modules stay decoupled from compaction details.
- Atomic post-ack deletion with `COMPACTION_SEQ` (JDBC) and snapshot `_id` sets (MongoDB) guarantees no silent message loss on broker failures, retries, clock skew, or concurrent same-second writes.
- Applications have full control over message eligibility and compaction grouping through `CompactionFilter` and `CompactionKeyExtractor`.

### Negative

- Enabling compaction on JDBC requires an explicit one-time `ALTER TABLE` (`COMPACTION_KEY`, `COMPACTION_SEQ`, and index) managed by the application, as the library does not execute DDL migrations.
- `CompactionFilter` and `CompactionKeyExtractor` run at capture time; changing compaction rules only affects newly captured messages and does not retroactively re-key rows already persisted in `SCS_OUTBOX`.
- Maintaining compacting repository subclasses in both `scs-outbox-jdbc` and `scs-outbox-mongodb` introduces additional dialect-specific queries (`DISTINCT ON` for PostgreSQL, window functions for MariaDB/generic JDBC, and aggregation pipelines for MongoDB) that must be covered by integration tests.

### Limitations

- **Topic compatibility requirement:** Because scs-outbox does not know event payload semantics, enabling default `(destination, kafkaKey)` compaction on a topic carrying heterogeneous or non-idempotent event types (e.g., `OrderCreated` followed by `OrderItemAdded` sharing the same key) will discard earlier events and cause data loss. Applications must either restrict compaction via `inclusions`/`exclusions` to state-transfer/compacted topics, or provide a custom `CompactionFilter` / `CompactionKeyExtractor` (such as keying by `eventType + ":" + entityId`).
- **Compaction key length (JDBC):** The documented `COMPACTION_KEY` column is `varchar(512)` on PostgreSQL (or `text`) and `varchar(500)` on MariaDB (to stay within InnoDB's 3072-byte `utf8mb4` composite index limit alongside `DESTINATION varchar(256)` and `COMPACTION_SEQ bigint`). Custom key extractors or unusually large Kafka keys exceeding the column limit will fail at capture time unless truncated/hashed by a custom `CompactionKeyExtractor`.
- **MongoDB single-key BSON document size limit:** Collecting `supersededIds` via `$push` in `$group` is bounded by MongoDB's 16 MB BSON document limit per compaction group (roughly ~300,000 pending superseded messages for a single key simultaneously). Workloads expecting higher per-key accumulation in MongoDB should keep publishing cadence or per-key cardinality well below this threshold.
- **No retroactive compaction of pre-existing rows:** Rows captured before compaction is enabled (or before a schema upgrade) have `COMPACTION_KEY = NULL` and are published without compaction until drained.
- **Superseded messages are not archived:** Because compaction discards intermediate states before broker publication, `SCS_OUTBOX_ARCHIVE` records only the published winning messages.
