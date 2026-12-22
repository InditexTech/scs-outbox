package dev.inditex.scsoutbox.jdbc;

import static dev.inditex.scsoutbox.OutboxMessageRepository.UNLIMITED;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.jdbc.config.JdbcProperties;
import dev.inditex.scsoutbox.serialization.JavaSerialization;
import dev.inditex.scsoutbox.serialization.JsonHeadersMapper;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

abstract class AbstractCompactingJdbcOutboxMessageRepositoryTest {

  private static final Instant BASE_TIME = Instant.parse("2026-01-01T10:00:00Z");

  private CompactingJdbcOutboxMessageRepository repository;

  private Table table;

  private Table legacyTable;

  @BeforeEach
  void setUp() {
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(this.getDataSource());
    final DataSourceMetadata datasourceMetadata = new DataSourceMetadata(this.getDataSource());
    final JdbcProperties properties = new JdbcProperties();
    final String schema = new DbSchemaResolver(datasourceMetadata).resolve(properties.getSchema());
    this.table = new Table(new SchemaName(schema), new TableName(properties.getTableName()));
    this.legacyTable = new Table(new SchemaName(schema), new TableName("SCS_OUTBOX_LEGACY"));
    final OutboxMessageSerializer serializer = new OutboxMessageSerializer(
        new JavaSerialization(),
        new JsonHeadersMapper());
    this.repository = CompactingJdbcOutboxMessageRepositoryFactory.create(
        jdbcTemplate,
        datasourceMetadata,
        this.table,
        serializer);
    jdbcTemplate.execute("DELETE FROM " + this.table.getQualifiedTableName());
  }

  public abstract DataSource getDataSource();

  @Test
  void compacts_multiple_messages_for_same_key_and_deletes_all_superseded_rows() {
    final OutboxMessage m1 = message("orders", "order-1", "v1", BASE_TIME);
    final OutboxMessage m2 = message("orders", "order-1", "v2", BASE_TIME.plusSeconds(1));
    final OutboxMessage m3 = message("orders", "order-1", "v3", BASE_TIME.plusSeconds(2));

    this.repository.save(m1);
    this.repository.save(m2);
    this.repository.save(m3);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending).hasSize(1);
    assertThat(pending.get(0).getId()).isEqualTo(m3.getId());
    assertThat(pending.get(0).getPayload()).isEqualTo("v3");
    assertThat(pending.get(0).getCompactionKey()).isEqualTo("order-1");
    assertThat(pending.get(0).getCompactionToken()).isInstanceOf(Long.class);

    this.repository.delete(pending.get(0));

    assertThat(this.repository.count()).isZero();
    assertThat(this.repository.findAllOrderByCapturedAt(UNLIMITED)).isEmpty();
  }

  @Test
  void compacts_globally_across_more_rows_than_batch_size() {
    OutboxMessage latestKeyA = null;
    OutboxMessage latestKeyB = null;
    for (int i = 1; i <= 8; i++) {
      latestKeyA = message("orders", "key-A", "A-" + i, BASE_TIME.plusSeconds(i * 2L));
      this.repository.save(latestKeyA);
      if (i <= 7) {
        latestKeyB = message("orders", "key-B", "B-" + i, BASE_TIME.plusSeconds(i * 2L + 1));
        this.repository.save(latestKeyB);
      }
    }

    // 15 pending rows in DB, batch-size = 2 -> must return the 2 globally latest messages (no batch window boundary)
    final List<OutboxMessage> batch = this.repository.findAllOrderByCapturedAt(2);
    assertThat(batch)
        .extracting(OutboxMessage::getId)
        .containsExactly(latestKeyB.getId(), latestKeyA.getId());

    batch.forEach(this.repository::delete);
    assertThat(this.repository.count()).isZero();
  }

  @Test
  void preserves_cross_key_causal_ordering() {
    final OutboxMessage m1 = message("orders", "key-A", "A-1", BASE_TIME);
    final OutboxMessage m2 = message("orders", "key-B", "B-1", BASE_TIME.plusSeconds(1));
    final OutboxMessage m3 = message("orders", "key-A", "A-2", BASE_TIME.plusSeconds(2));

    this.repository.save(m1);
    this.repository.save(m2);
    this.repository.save(m3);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending)
        .extracting(OutboxMessage::getId)
        .containsExactly(m2.getId(), m3.getId());
  }

  @Test
  void preserves_keyless_messages_without_compacting_them() {
    final OutboxMessage keyless1 = message("orders", null, "k-1", BASE_TIME);
    final OutboxMessage keyed1 = message("orders", "key-A", "A-1", BASE_TIME.plusSeconds(1));
    final OutboxMessage keyless2 = message("orders", null, "k-2", BASE_TIME.plusSeconds(2));
    final OutboxMessage keyed2 = message("orders", "key-A", "A-2", BASE_TIME.plusSeconds(3));

    this.repository.save(keyless1);
    this.repository.save(keyed1);
    this.repository.save(keyless2);
    this.repository.save(keyed2);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending)
        .extracting(OutboxMessage::getId)
        .containsExactly(keyless1.getId(), keyless2.getId(), keyed2.getId());

    // Deleting a keyless message removes ONLY that row
    this.repository.delete(pending.get(0));
    assertThat(this.repository.count()).isEqualTo(3L);
  }

  @Test
  void isolates_compaction_groups_by_destination() {
    final OutboxMessage d1Old = message("dest-1", "shared-key", "d1-v1", BASE_TIME);
    final OutboxMessage d1New = message("dest-1", "shared-key", "d1-v2", BASE_TIME.plusSeconds(1));
    final OutboxMessage d2Old = message("dest-2", "shared-key", "d2-v1", BASE_TIME.plusSeconds(2));
    final OutboxMessage d2New = message("dest-2", "shared-key", "d2-v2", BASE_TIME.plusSeconds(3));

    this.repository.save(d1Old);
    this.repository.save(d1New);
    this.repository.save(d2Old);
    this.repository.save(d2New);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending)
        .extracting(OutboxMessage::getId)
        .containsExactly(d1New.getId(), d2New.getId());

    // Deleting dest-1 winner must NOT delete dest-2 rows
    this.repository.delete(pending.get(0));
    assertThat(this.repository.count()).isEqualTo(2L);
    final List<OutboxMessage> remaining = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(remaining).extracting(OutboxMessage::getId).containsExactly(d2New.getId());
  }

  @Test
  void concurrent_newer_message_with_identical_timestamp_is_not_deleted_when_deleting_winner() {
    final OutboxMessage m1 = message("orders", "order-1", "v1", BASE_TIME);
    final OutboxMessage m2 = message("orders", "order-1", "v2", BASE_TIME);
    this.repository.save(m1);
    this.repository.save(m2);

    // Fetch winner before m3 arrives
    final List<OutboxMessage> fetched = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(fetched).hasSize(1);
    assertThat(fetched.get(0).getId()).isEqualTo(m2.getId());

    // Concurrent transaction inserts m3 with the EXACT SAME timestamp (tests MariaDB 1s precision & clock skew safety)
    final OutboxMessage m3 = message("orders", "order-1", "v3", BASE_TIME);
    this.repository.save(m3);

    // Delete m2 (and m1) -> m3 has higher COMPACTION_SEQ and MUST survive
    this.repository.delete(fetched.get(0));

    final List<OutboxMessage> afterDelete = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(afterDelete).hasSize(1);
    assertThat(afterDelete.get(0).getId()).isEqualTo(m3.getId());
    assertThat(afterDelete.get(0).getPayload()).isEqualTo("v3");
  }

  @Test
  void excludes_paused_destinations_before_compacting_and_respects_limit() {
    final OutboxMessage paused1 = message("paused", "k1", "p1", BASE_TIME);
    final OutboxMessage paused2 = message("paused", "k1", "p2", BASE_TIME.plusSeconds(1));
    final OutboxMessage active1 = message("active", "k1", "a1", BASE_TIME.plusSeconds(2));
    final OutboxMessage active2 = message("active", "k1", "a2", BASE_TIME.plusSeconds(3));
    final OutboxMessage activeKeyless = message("active", null, "ak", BASE_TIME.plusSeconds(4));

    this.repository.save(paused1);
    this.repository.save(paused2);
    this.repository.save(active1);
    this.repository.save(active2);
    this.repository.save(activeKeyless);

    final List<OutboxMessage> result = this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of("paused"), 1);
    assertThat(result).extracting(OutboxMessage::getId).containsExactly(active2.getId());

    final List<OutboxMessage> allActive = this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of("paused"), UNLIMITED);
    assertThat(allActive).extracting(OutboxMessage::getId).containsExactly(active2.getId(), activeKeyless.getId());
  }

  @Test
  void schema_validator_succeeds_on_compacting_table_and_fails_on_legacy_table() {
    final JdbcCompactionSchemaValidator validValidator = new JdbcCompactionSchemaValidator(this.getDataSource(), this.table);
    assertThatCode(validValidator::validate).doesNotThrowAnyException();

    final JdbcCompactionSchemaValidator legacyValidator = new JdbcCompactionSchemaValidator(this.getDataSource(), this.legacyTable);
    assertThatThrownBy(legacyValidator::validate)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("COMPACTION_KEY")
        .hasMessageContaining("COMPACTION_SEQ");
  }

  @Test
  void estimated_count_returns_pending_row_count() {
    this.repository.save(message("orders", "k1", "v1", BASE_TIME));
    this.repository.save(message("orders", "k1", "v2", BASE_TIME.plusSeconds(1)));
    this.repository.save(message("orders", "k2", "v1", BASE_TIME.plusSeconds(2)));

    await()
        .atMost(10, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(this.repository.estimatedCount()).isEqualTo(3L));
  }

  private static OutboxMessage message(
      final String destination,
      final String compactionKey,
      final String payload,
      final Instant capturedAt) {
    return OutboxMessage.builder()
        .id(UUID.randomUUID())
        .capturedAt(capturedAt)
        .destination(destination)
        .bindingName("output")
        .payload(payload)
        .headers(Map.of())
        .compactionKey(compactionKey)
        .build();
  }
}
