# ADR-0004: Database-Native Compaction for Outbox Messages

| Field       | Value           |
|-------------|-----------------|
| **Status**  | Accepted        |
| **Date**    | 2026-12-09      |
| **Authors** | scs-outbox team |

---

## Context

Some applications generate multiple sequential events for the same entity before the outbox publisher processes them. When downstream consumers need only the latest entity state, extra intermediate events increase broker and consumer load.

Issue [#90](https://github.com/InditexTech/scs-outbox/issues/90) proposes to compact pending outbox messages before publication. For each compaction group, such as messages with the same destination and Kafka key, the publisher sends only the latest message. It then deletes earlier superseded messages from the outbox.

The design must satisfy these constraints:

1. **Opt-in and backwards compatible:** Compaction is disabled by default. Unless an application enables compaction, its behavior, API, and database schema stay unchanged.
2. **Strict bean isolation:** Dedicated beans and auto-configurations contain all compaction components. When you enable compaction, Spring creates and injects these beans.
3. **Flexible filtering:** Applications must decide which messages are eligible for compaction and how scs-outbox builds compaction groups. They can filter by destination, binding, headers, event type, or custom logic instead of one fixed rule.
4. **No `batch-size` compaction boundary:** Compaction must evaluate **all** pending messages for a key, not only the subset from `scs-outbox.publishing.batch-size`. When the pending backlog exceeds `batch-size`, batch-only compaction publishes superseded intermediate messages.
5. **At-least-once delivery and ordering:** The repository deletes superseded messages only after the broker synchronously acknowledges the latest message. The repository never drops concurrent writes.

---

## Decision

scs-outbox supports **opt-in, database-native outbox compaction** with a nullable `COMPACTION_KEY` field. Customizable filter and extractor beans compute this key at capture time. Dedicated repositories run a database-native compacted query and an atomic delete.

### Mechanism

The design splits compaction across the two existing outbox phases. It does not change `OutboxPublishingTask`, `ParallelPublisher`, `OutboxMessagePublisher`, `scs-outbox-serialization`, or `scs-outbox-archive`:

1. **Capture phase:** When compaction is enabled, `MessageCaptureTxService` receives an optional `CompactionKeyResolver` bean. Before it saves an `OutboxMessage`, the resolver evaluates `CompactionFilter` and `CompactionKeyExtractor` to compute a nullable `String compactionKey`. Messages that the filter excludes or that have no key, such as keyless Kafka messages, receive `compactionKey = null`.
2. **Publishing phase:** Dedicated repositories implement `OutboxMessageRepository` for database-native reads and atomic deletes. These repositories are `CompactingJdbcOutboxMessageRepository`, its PostgreSQL and MariaDB variants, and `CompactingMongoDbOutboxMessageRepository`:
   - `save(..)` persists `compactionKey`. On Java Database Connectivity (JDBC), the database assigns a monotonic `COMPACTION_SEQ`.
   - `findAllOrderByCapturedAt*(maxResults)` compacts across the **entire** pending table or collection. It returns at most `maxResults` messages ordered by `capturedAt` ascending. The result includes the latest message per `(destination, compactionKey)` and all messages where `compactionKey` is `null`.
   - After `StreamBridge.send(..)` succeeds synchronously, `delete(message)` runs inside a `@Transactional(propagation = Propagation.REQUIRED)` boundary. It atomically deletes the published latest message and all older superseded messages for that `(destination, compactionKey)`. Since pull request #159, `OutboxMessagePublisher.publish(..)` stays non-transactional to avoid holding database connections during broker I/O.

#### Alternatives considered and rejected

| Alternative | Reason for rejection |
|-------------|----------------------|
| **In-memory compaction of the fetched `batch-size` window** | This approach creates a batch-window boundary. When pending rows exceed `batch-size`, the publisher sends an older event from batch 1 while a newer event waits in batch 5. |
| **Two-phase metadata scan across the full table in memory** | A keyset-paginated scan without `PAYLOAD` followed by `findAllByIds` avoids schema changes and batch boundaries. However, it scales linearly (`O(N)`) with total backlog size. During outage backlogs with millions of rows, full metadata scans in every publishing cycle degrade throughput and memory predictability. |
| **Capture-time upsert or replace-on-save** | When concurrent transactions update the same key or multiple keys, this approach adds lock contention and deadlock risk to the `@Transactional` business write path. Unless callers hold pessimistic entity locks, out-of-order commits can overwrite newer state with older state. |
| **Reusing `KafkaKeyGroupingKeyGenerator` for compaction** | `KafkaKeyGroupingKeyGenerator` builds `destination + "-" + headers.get(KafkaHeaders.KEY)`. This generator collapses all `null`-key messages into `"dest-null"` and deletes unrelated keyless messages. It also allows delimiter collisions between `"a-b"+"c"` and `"a"+"b-c"`. |
| **Database-native compaction with `COMPACTION_KEY` and `COMPACTION_SEQ` in isolated repositories (chosen)** | This approach eliminates the `batch-size` boundary and uses `O(batchSize)` JVM memory. It keeps the capture path lock-free and leaves default repositories and schemas unchanged when disabled. All publishing, archiving, and metrics contracts stay intact. |

---

### Opt-in database schema

scs-outbox does not include Flyway or Liquibase migrations. Applications manage their own Data Definition Language (DDL) scripts from `README.md`. When compaction is disabled by default, the default repositories ignore the compaction columns and existing schemas work unchanged.

When compaction is **enabled**, JDBC applications add two columns and an index to `SCS_OUTBOX`. MongoDB requires no schema migration, only an optional index:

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

#### MongoDB optional index

```javascript
db.SCS_OUTBOX.createIndex(
  { "destination": 1, "compactionKey": 1, "capturedAt": -1, "_id": -1 },
  { partialFilterExpression: { "compactionKey": { $type: "string" } } }
);
```

#### Design rationale for `COMPACTION_SEQ` and separate `DESTINATION`

- **Why JDBC requires `COMPACTION_SEQ`:** Each application pod generates `CAPTURED_AT` with `Instant.now()`, which is subject to clock skew. MariaDB stores `CAPTURED_AT` as `TIMESTAMP` with 1-second default precision, and `ID` is a random UUIDv4. If a newer message arrives in the same second with a lower random UUID, timestamp-based deletion deletes it by mistake. A database-generated monotonic `COMPACTION_SEQ` enforces a strict total order. As a result, `COMPACTION_SEQ <= latest.seq` handles timestamp ties, clock skew, and concurrent inserts safely.
- **Why the schema separates `DESTINATION` from `COMPACTION_KEY`:** `DESTINATION` is already a column on `SCS_OUTBOX`. Partitioning by `(DESTINATION, COMPACTION_KEY)` provides four benefits:
  - It eliminates delimiter collisions.
  - It keeps `COMPACTION_KEY` readable for troubleshooting.
  - It works directly with `DESTINATION NOT IN (:pausedDestinations)`.
  - It prevents a custom key extractor, for example one that returns only `entityId`, from compacting messages across different topics.
- **Zero-downtime rollout:** PostgreSQL `IDENTITY` and MariaDB `AUTO_INCREMENT` populate `COMPACTION_SEQ` automatically. Pre-existing rows keep `COMPACTION_KEY = NULL`, so the publisher sends them without compaction.
- **Startup schema validation:** Consistent with [ADR-0003](0003-automatic-synchronous-producer-configuration.md), when JDBC compaction is enabled, `JdbcCompactionAutoConfiguration` uses `DatabaseMetaData` at startup to verify `COMPACTION_KEY` and `COMPACTION_SEQ`. If either column is missing, startup fails immediately with an actionable error message.

---

### Query and deletion semantics

#### JDBC fetch across the full table

- **PostgreSQL:** `CompactingPostgresqlJdbcOutboxMessageRepository` uses `DISTINCT ON` with the partial index and static `ANY (?)` and `LIMIT ?` parameters:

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

- **MariaDB and generic JDBC:** `CompactingJdbcOutboxMessageRepository` uses a standard SQL window function:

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

`OutboxMessage` holds an optional `@Nullable String compactionKey` and a transient `@Nullable Object compactionToken`. The library excludes `compactionToken` from serialization, broker headers, `equals`, `hashCode`, and `toString`. On JDBC, `compactionToken` holds the latest message's `COMPACTION_SEQ`.

The publisher calls `CompactingJdbcOutboxMessageRepository.delete(..)` inside a `@Transactional(propagation = Propagation.REQUIRED)` boundary only after `StreamBridge.send(..)` returns `true`:

- When `compactionKey == null`, the repository runs `DELETE FROM SCS_OUTBOX WHERE ID = ?`.
- When `compactionKey != null`, the repository runs:

```sql
DELETE FROM SCS_OUTBOX
WHERE ID = ?
   OR (DESTINATION = ? AND COMPACTION_KEY = ? AND COMPACTION_SEQ <= ?)
```

#### MongoDB fetch and snapshot-exact deletion

- **Fetch:** `CompactingMongoDbOutboxMessageRepository` runs a four-stage aggregation pipeline over the full collection:

```javascript
[
  // 1. Optional stage when pausedDestinations is non-empty
  { $match: { destination: { $nin: pausedDestinations } } },
  // 2. Sort so the latest message per group comes first
  { $sort: { destination: 1, compactionKey: 1, capturedAt: -1, _id: -1 } },
  // 3. Keep the latest document and collect all superseded _id values for keyed groups
  {
    $group: {
      _id: {
        destination: "$destination",
        key: { $ifNull: ["$compactionKey", "$_id"] },
        keyless: { $ne: [{ $type: "$compactionKey" }, "string"] }
      },
      latest: { $first: "$$ROOT" },
      supersededIds: { $push: "$_id" }
    }
  },
  // 4. Restore global capture order and apply batchSize
  { $sort: { "latest.capturedAt": 1, "latest._id": 1 } },
  { $limit: batchSize }
]
```

- **Delete:** The repository stores `supersededIds` in `compactionToken` and calls `remove(Criteria.where("_id").in(supersededIds))` during `delete(message)`. Because it deletes only exact `_id` values from the snapshot, it never deletes concurrent inserts.

#### Ordering, keyless messages, retries, and failures

- **Keyless messages (`COMPACTION_KEY IS NULL`):** The repository does not compact keyless messages. It returns them in their original order with compacted latest messages.
- **Cross-key causal ordering:** Given `M1(key=A, seq=1)`, `M2(key=B, seq=2)`, and `M3(key=A, seq=3)` under `DESTINATION` grouping, the query returns `[M2, M3]` ordered by `CAPTURED_AT` and `COMPACTION_SEQ`. The publisher sends `M2` before `M3`. If `M2` fails, `ParallelPublisher` halts the group without publishing `M3` or deleting `M1`.
- **Publishing failure and retry:** If `StreamBridge.send(latest)` fails or throws an exception, the publisher does not call `delete(latest)`. Both the latest message and all superseded rows stay in the outbox. The database compacts them again with any newer messages on the next retry.
- **Deserialization errors:** Both compacting repositories stop at the first deserialization error on a returned latest message. The repository never reads or deserializes older superseded rows. A corrupted payload on a superseded row does not block publishing, and the repository deletes it when the newer message succeeds.

---

### Bean isolation and configuration

Compaction is strictly opt-in through these properties:

```yaml
scs-outbox:
  publishing:
    compaction:
      enabled: false          # default; zero compaction beans are created when false or absent
      inclusions: []          # optional exact destination names or regex:<pattern>
      exclusions: []          # optional exact destination names or regex:<pattern> (takes precedence)
```

Dedicated `@AutoConfiguration` classes isolate all compaction beans behind `@ConditionalOnProperty(value = "scs-outbox.publishing.compaction.enabled", havingValue = "true", matchIfMissing = false)`:

| Module | Auto-Configuration | Ordering | Beans registered when enabled |
|--------|--------------------|----------|-------------------------------|
| `scs-outbox-core` | `OutboxCompactionAutoConfiguration` | `before = OutboxAutoConfiguration.class` | `CompactionProperties` (`@RefreshScope`), `CompactionFilter` (`@ConditionalOnMissingBean`), `CompactionKeyExtractor` (`@ConditionalOnMissingBean`), `CompactionKeyResolver` |
| `scs-outbox-jdbc` | `JdbcCompactionAutoConfiguration` | `before = JdbcOutboxAutoConfiguration.class` | `outboxMessageRepository` and `publishingOutboxMessageRepository` (`CompactingJdbcOutboxMessageRepository` with PostgreSQL and MariaDB variants), and validation of schema columns at startup |
| `scs-outbox-mongodb` | `MongoDbCompactionAutoConfiguration` | `before = MongoDbOutboxAutoConfiguration.class` | `outboxMessageRepository` and `publishingOutboxMessageRepository` (`CompactingMongoDbOutboxMessageRepository`) |

- `JdbcOutboxAutoConfiguration` and `MongoDbOutboxAutoConfiguration` guard the bean definitions for default repositories with `@ConditionalOnMissingBean(name = ...)`. When compaction is enabled, these defaults do not register. When compaction is disabled, they remain the only repository beans.
- `OutboxAutoConfiguration` injects `ObjectProvider<CompactionKeyResolver>` into `MessageCaptureTxService`. `MessageCaptureTxService` keeps its existing 2-argument constructor and adds an overload that accepts `@Nullable CompactionKeyResolver`.
- When `scs-outbox.publishing.compaction.enabled` is `false` or absent, **no compaction beans exist in the `ApplicationContext`**.

---

### Extensible user filtering

Applications control compaction behavior at two capture-time levels without changing repository or publishing code:

1. **`CompactionFilter` (`@FunctionalInterface`):** Decides whether an individual message is eligible for compaction:

```java
@FunctionalInterface
public interface CompactionFilter {
  boolean shouldCompact(OutboxMessage message);
}
```

- **Default (`PropertyBasedCompactionFilter`, `@ConditionalOnMissingBean`):** This filter uses `BindingMatcher` to match `message.getDestination()` against `inclusions` and `exclusions`. Both properties accept exact names or `regex:` patterns, and `exclusions` take precedence. To match by `bindingName`, register a one-line custom `CompactionFilter` bean.
- **Custom override:** Applications can register a custom `@Bean CompactionFilter` to filter by destination, binding, payload, or custom headers such as `event-type` and `compactable`. When the filter returns `false`, the repository stores `COMPACTION_KEY = NULL` and never compacts the message.

2. **`CompactionKeyExtractor` (`@FunctionalInterface`):** Derives the compaction key within the message's destination:

```java
@FunctionalInterface
public interface CompactionKeyExtractor {
  Optional<String> extractKey(OutboxMessage message);
}
```

- **Default (`KafkaKeyCompactionKeyExtractor`, `@ConditionalOnMissingBean`):** This extractor reads `KafkaHeaders.KEY` (`kafka_messageKey`). If the key is absent or `null`, it returns `Optional.empty()`. It encodes `byte[]` with Base64 and other key types to `String`.
- **Custom override:** Applications can register a custom `@Bean CompactionKeyExtractor` to build composite keys, such as `eventType + ":" + entityId`. Topics with multiple event types can then compact safely per event type.

#### Optional publish-time filter

If an application needs publish-time filtering on latest messages, it can register `OutboxMessagePublishFilter` beans. Spring injects them into `OutboxPublishingTask` as `List<OutboxMessagePublishFilter>`. When a filter returns `false`, the publisher skips the message in the current publishing cycle without deletion, for example to delay or throttle delivery. If you do not register any beans, no filter runs.

---

### Interaction with existing features

- **Grouping strategies (`DESTINATION`, `KAFKA_MESSAGE_KEY`, `CUSTOM_GROUPING_KEY`):** Grouping strategies are unchanged and decoupled from compaction. Grouping runs on the compacted batch that the repository returns.
- **Global and per-destination pause:** The `paused` and `paused-destinations` properties work identically. Both SQL and MongoDB queries exclude paused destinations before compaction.
- **Archiving (`scs-outbox-archive`):** The publisher calls `OutboxMessagePublisherInterceptor.postSend(message)` only for messages it sends to the broker. The archive does not store superseded messages.
- **Metrics (`scs-outbox-metrics`):** `OutboxMessagePublisher.publish(OutboxMessage)` keeps its exact single-argument signature, so `PublishingDelayMeter`'s AspectJ pointcut (`args(message)`) stays unaffected. The `outbox.publishing.messages` metric counts published messages, and `outbox.messages.pending` reports total pending rows in `SCS_OUTBOX`.
- **Serialization (`scs-outbox-serialization`):** Serialization does not change. The compacting repositories persist `compactionKey` directly, and the serializer never serializes `compactionToken` or sends it to Kafka.

---

## Consequences

### Positive

- Compaction operates across the **entire pending outbox table or collection** and eliminates the `batch-size` boundary.
- JVM memory during publishing remains `O(batchSize)` even when a backlog grows to millions of pending rows.
- When compaction is disabled, it adds zero runtime, schema, or Spring context overhead and stays backwards compatible.
- Core publishing, grouping, archiving, metrics, and serialization modules stay decoupled from compaction details.
- Atomic deletion after broker acknowledgment uses `COMPACTION_SEQ` on JDBC and snapshot `_id` sets on MongoDB. It prevents message loss during broker failures, retries, clock skew, or concurrent writes.
- Applications control message eligibility and compaction grouping through `CompactionFilter` and `CompactionKeyExtractor`.

### Negative

- Because scs-outbox does not run DDL migrations, JDBC applications must run a one-time `ALTER TABLE` statement. This migration adds `COMPACTION_KEY`, `COMPACTION_SEQ`, and the compaction index.
- `CompactionFilter` and `CompactionKeyExtractor` run at capture time. When you change compaction rules, the change affects only new messages and does not update existing rows in `SCS_OUTBOX`.
- Compacting repository subclasses in `scs-outbox-jdbc` and `scs-outbox-mongodb` add dialect-specific queries. They use `DISTINCT ON` for PostgreSQL, window functions for MariaDB and generic JDBC, and aggregation pipelines for MongoDB. Integration tests must cover all three query paths.

### Limitations

#### Topic compatibility requirement

> **CAUTION:** Do not enable default compaction on topics that carry multiple event types or non-idempotent events for the same key. Compaction deletes earlier events and causes data loss.

Because scs-outbox does not know event payload semantics, default `(destination, kafkaKey)` compaction treats all events with the same key as replaceable. For example, default compaction on `OrderCreated` and `OrderItemAdded` under the same key deletes `OrderCreated`. Restrict compaction with `inclusions` and `exclusions` to state-transfer topics, or provide a custom `CompactionFilter` or `CompactionKeyExtractor` that keys by `eventType + ":" + entityId`.

#### Compaction key length on JDBC

> **CAUTION:** Truncate or hash keys that exceed the `COMPACTION_KEY` column limit in a custom `CompactionKeyExtractor`. Oversized keys fail database inserts at capture time.

The documented `COMPACTION_KEY` column is `varchar(512)` or `text` on PostgreSQL and `varchar(500)` on MariaDB. MariaDB uses `varchar(500)` to stay within InnoDB's 3072-byte limit for `utf8mb4` composite indexes with `DESTINATION` and `COMPACTION_SEQ`.

#### MongoDB BSON document size limit for a single key

> **CAUTION:** Keep pending superseded messages per key below 300,000 on MongoDB. Higher counts exceed the 16 MB Binary JSON (BSON) limit and fail the aggregation query.

The `$push` operator in `$group` collects `supersededIds` into one BSON document per compaction group. For workloads with high single-key volume, increase publishing frequency or split keys.

#### Other limitations

- **No retroactive compaction:** Rows captured before you enable compaction or upgrade the schema have `COMPACTION_KEY = NULL`. The publisher sends them without compaction until none remain.
- **Archive excludes superseded messages:** Because compaction deletes intermediate messages before broker publication, `SCS_OUTBOX_ARCHIVE` stores only published latest messages.
