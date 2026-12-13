package dev.inditex.scsoutbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.jdbc.JdbcOutboxMessageRepository.Query;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer.SerializedOutboxMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.jdbc.core.SqlTypeValue;

class CompactingJdbcOutboxMessageRepositoryTest {

  private JdbcTemplate jdbcTemplate;

  private OutboxMessageSerializer serializer;

  private Table table;

  private CompactingJdbcOutboxMessageRepository repository;

  @BeforeEach
  void setUp() {
    this.jdbcTemplate = mock(JdbcTemplate.class);
    this.serializer = mock(OutboxMessageSerializer.class);
    this.table = new Table(new SchemaName("public"), new TableName("scs_outbox"));
    this.repository = new CompactingJdbcOutboxMessageRepository(this.jdbcTemplate, this.table, this.serializer);
  }

  @Test
  void save_inserts_compaction_key_column() {
    final UUID id = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "data".getBytes(StandardCharsets.UTF_8);
    final OutboxMessage message = OutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers(Map.of())
        .payload(payload)
        .compactionKey("order-1")
        .build();
    when(this.serializer.serialize(message)).thenReturn(SerializedOutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .build());

    this.repository.save(message);

    verify(this.jdbcTemplate).update(
        eq("""
            INSERT INTO public.scs_outbox (ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY)
            VALUES (?, ?, ?, ?, ?, ?, ?)"""),
        eq(id.toString()),
        eq("output"),
        eq(Timestamp.from(now)),
        eq("orders"),
        eq("{}"),
        eq(payload),
        eq("order-1"));
  }

  @Test
  void delete_with_compaction_key_and_seq_deletes_winner_and_superseded_rows() {
    final UUID id = UUID.randomUUID();
    final OutboxMessage message = OutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(Instant.now())
        .destination("orders")
        .headers(Map.of())
        .payload("v3")
        .compactionKey("order-1")
        .compactionToken(42L)
        .build();

    this.repository.delete(message);

    verify(this.jdbcTemplate).update(
        eq("""
            DELETE FROM public.scs_outbox
            WHERE ID = ? OR (DESTINATION = ? AND COMPACTION_KEY = ? AND COMPACTION_SEQ <= ?)"""),
        eq(id.toString()),
        eq("orders"),
        eq("order-1"),
        eq(42L));
  }

  @Test
  void delete_without_compaction_key_falls_back_to_single_id_delete() {
    final UUID id = UUID.randomUUID();
    final OutboxMessage message = OutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(Instant.now())
        .destination("orders")
        .headers(Map.of())
        .payload("keyless")
        .build();

    this.repository.delete(message);

    verify(this.jdbcTemplate).update(
        eq("DELETE FROM public.scs_outbox WHERE ID = ?"),
        eq(id.toString()));
  }

  @Test
  void build_find_all_query_uses_window_function_with_exclusions_and_limit() {
    final Query query = this.repository.buildFindAllQuery(Set.of("paused-a"), 10);

    assertThat(query.getSql())
        .contains("ROW_NUMBER() OVER (PARTITION BY DESTINATION, COMPACTION_KEY ORDER BY COMPACTION_SEQ DESC)")
        .contains("WHERE COMPACTION_KEY IS NOT NULL AND DESTINATION NOT IN (?)")
        .contains("WHERE COMPACTION_KEY IS NULL AND DESTINATION NOT IN (?)")
        .contains("ORDER BY CAPTURED_AT ASC, COMPACTION_SEQ ASC LIMIT ?");
    assertThat(query.getParams()).containsExactly("paused-a", "paused-a", 10);
  }

  @Test
  void build_find_all_query_without_exclusions_or_limit_omits_optional_clauses() {
    final Query query = this.repository.buildFindAllQuery(null, 0);

    assertThat(query.getSql())
        .doesNotContain("DESTINATION NOT IN")
        .doesNotContain("LIMIT");
    assertThat(query.getParams()).isEmpty();
  }

  @Test
  void postgresql_subclass_uses_static_distinct_on_with_array_and_limit_params() throws Exception {
    final CompactingPostgresqlJdbcOutboxMessageRepository pgRepo =
        new CompactingPostgresqlJdbcOutboxMessageRepository(this.jdbcTemplate, this.table, this.serializer);

    final Query findQuery = pgRepo.buildFindAllQuery(Set.of("paused-a"), 5);
    assertThat(findQuery.getSql())
        .contains("SELECT DISTINCT ON (DESTINATION, COMPACTION_KEY)")
        .contains("AND NOT (DESTINATION = ANY (?))")
        .contains("ORDER BY DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC")
        .contains("ORDER BY CAPTURED_AT ASC, COMPACTION_SEQ ASC")
        .contains("LIMIT ?");
    assertThat(findQuery.getParams()).hasSize(3);
    assertThat(findQuery.getParams()[0]).isInstanceOf(SqlTypeValue.class);
    assertThat(findQuery.getParams()[1]).isInstanceOf(SqlTypeValue.class);
    assertThat(findQuery.getParams()[2]).isInstanceOf(SqlParameterValue.class);

    final SqlParameterValue limitParam = (SqlParameterValue) findQuery.getParams()[2];
    assertThat(limitParam.getSqlType()).isEqualTo(Types.INTEGER);
    assertThat(limitParam.getValue()).isEqualTo(5);

    // Verify SqlTypeValue binds a PostgreSQL text[] array
    final PreparedStatement ps = mock(PreparedStatement.class);
    final Connection conn = mock(Connection.class);
    final Array sqlArray = mock(Array.class);
    when(ps.getConnection()).thenReturn(conn);
    when(conn.createArrayOf(eq("text"), eq(new String[]{"paused-a"}))).thenReturn(sqlArray);
    ((SqlTypeValue) findQuery.getParams()[0]).setTypeValue(ps, 1, Types.ARRAY, null);
    verify(ps).setArray(1, sqlArray);

    // Unlimited query binds NULL for LIMIT ?
    final Query unlimitedQuery = pgRepo.buildFindAllQuery(null, 0);
    assertThat(unlimitedQuery.getSql()).isEqualTo(findQuery.getSql());
    assertThat(((SqlParameterValue) unlimitedQuery.getParams()[2]).getValue()).isNull();

    final Query countQuery = pgRepo.getEstimatedCountQuery();
    assertThat(countQuery.getSql()).contains("pg_stat_all_tables");
    assertThat(countQuery.getParams()).containsExactly("scs_outbox", "public");
  }

  @Test
  void mariadb_subclass_uses_information_schema_estimated_count() {
    final CompactingMariadbJdbcOutboxMessageRepository mariaRepo =
        new CompactingMariadbJdbcOutboxMessageRepository(this.jdbcTemplate, this.table, this.serializer);

    final Query countQuery = mariaRepo.getEstimatedCountQuery();
    assertThat(countQuery.getSql()).contains("information_schema.tables");
    assertThat(countQuery.getParams()).containsExactly("scs_outbox", "public");
  }

  @Test
  void map_row_populates_compaction_key_and_sequence_token() throws Exception {
    final UUID id = UUID.randomUUID();
    final Instant capturedAt = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);

    final ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ID", String.class)).thenReturn(id.toString());
    when(rs.getObject("BINDING_NAME", String.class)).thenReturn("output");
    when(rs.getObject("CAPTURED_AT", Timestamp.class)).thenReturn(Timestamp.from(capturedAt));
    when(rs.getObject("DESTINATION", String.class)).thenReturn("orders");
    when(rs.getObject("HEADERS", String.class)).thenReturn("{}");
    when(rs.getBytes("PAYLOAD")).thenReturn(payload);
    when(rs.getObject("COMPACTION_KEY", String.class)).thenReturn("order-9");
    when(rs.getLong("COMPACTION_SEQ")).thenReturn(99L);
    when(rs.wasNull()).thenReturn(false);

    when(this.serializer.deserialize(any(SerializedOutboxMessage.class))).thenReturn(
        OutboxMessage.builder()
            .id(id)
            .bindingName("output")
            .capturedAt(capturedAt)
            .destination("orders")
            .headers(Map.of())
            .payload(payload)
            .build());

    doAnswer(invocation -> {
      final RowCallbackHandler handler = invocation.getArgument(1);
      handler.processRow(rs);
      return null;
    }).when(this.jdbcTemplate).query(anyString(), any(RowCallbackHandler.class), any(Object[].class));

    final List<OutboxMessage> result = this.repository.findAllOrderByCapturedAt(10);

    assertThat(result).hasSize(1);
    assertThat(result.get(0).getCompactionKey()).isEqualTo("order-9");
    assertThat(result.get(0).getCompactionToken()).isEqualTo(99L);
  }
}
