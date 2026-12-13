package dev.inditex.scsoutbox.mongodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.mongodb.config.MongoDbProperties;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer.SerializedOutboxMessage;

import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.query.Query;

class CompactingMongoDbOutboxMessageRepositoryTest {

  private MongoTemplate mongoTemplate;

  private MongoConverter mongoConverter;

  private OutboxMessageSerializer serializer;

  private MongoDbProperties properties;

  private CompactingMongoDbOutboxMessageRepository repository;

  @BeforeEach
  void setUp() {
    this.mongoTemplate = mock(MongoTemplate.class);
    this.mongoConverter = mock(MongoConverter.class);
    when(this.mongoTemplate.getConverter()).thenReturn(this.mongoConverter);
    this.serializer = mock(OutboxMessageSerializer.class);
    this.properties = new MongoDbProperties();
    this.repository = new CompactingMongoDbOutboxMessageRepository(this.mongoTemplate, this.serializer, this.properties);
  }

  @Test
  void map_to_document_and_back_preserves_compaction_key() {
    final UUID id = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "body".getBytes(StandardCharsets.UTF_8);
    final OutboxMessage message = OutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers(Map.of())
        .payload(payload)
        .compactionKey("order-1")
        .build();
    final SerializedOutboxMessage serialized = SerializedOutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .build();
    when(this.serializer.serialize(message)).thenReturn(serialized);
    when(this.serializer.deserialize(serialized)).thenReturn(message.toBuilder().compactionKey(null).build());

    final OutboxMessageDocument document = this.repository.map(message);
    assertThat(document.getCompactionKey()).isEqualTo("order-1");

    final OutboxMessage roundTripped = this.repository.map(document);
    assertThat(roundTripped.getCompactionKey()).isEqualTo("order-1");
  }

  @Test
  @SuppressWarnings("unchecked")
  void find_all_executes_compaction_aggregation_and_attaches_superseded_ids_token() {
    final UUID id1 = UUID.randomUUID();
    final UUID id2 = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "v2".getBytes(StandardCharsets.UTF_8);

    final Document latestRaw = new Document("_id", id2.toString());
    final Document aggRow = new Document()
        .append("latest", latestRaw)
        .append("supersededIds", List.of(id2.toString(), id1.toString()));

    final OutboxMessageDocument latestDoc = OutboxMessageDocument.builder()
        .id(id2.toString())
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .compactionKey("order-1")
        .build();

    final AggregationResults<Document> aggResults = mock(AggregationResults.class);
    when(aggResults.getMappedResults()).thenReturn(List.of(aggRow));
    when(this.mongoTemplate.aggregate(any(Aggregation.class), eq("SCS_OUTBOX"), eq(Document.class)))
        .thenReturn(aggResults);
    when(this.mongoConverter.read(OutboxMessageDocument.class, latestRaw)).thenReturn(latestDoc);
    when(this.serializer.deserialize(any(SerializedOutboxMessage.class))).thenReturn(
        OutboxMessage.builder()
            .id(id2)
            .bindingName("output")
            .capturedAt(now)
            .destination("orders")
            .headers(Map.of())
            .payload(payload)
            .build());

    final List<OutboxMessage> result = this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of("paused"), 10);

    final ArgumentCaptor<Aggregation> aggregationCaptor = ArgumentCaptor.forClass(Aggregation.class);
    verify(this.mongoTemplate).aggregate(aggregationCaptor.capture(), eq("SCS_OUTBOX"), eq(Document.class));
    final List<Document> pipeline = aggregationCaptor.getValue().toPipeline(Aggregation.DEFAULT_CONTEXT);
    assertThat(pipeline).hasSize(5);
    assertThat(pipeline.get(0)).containsKey("$match");
    assertThat(pipeline.get(1).get("$sort", Document.class))
        .containsEntry("destination", 1)
        .containsEntry("compactionKey", 1)
        .containsEntry("capturedAt", -1)
        .containsEntry("_id", -1);
    assertThat(pipeline.get(2).get("$group", Document.class))
        .containsKeys("_id", "latest", "supersededIds");
    assertThat(pipeline.get(3).get("$sort", Document.class))
        .containsEntry("latest.capturedAt", 1)
        .containsEntry("latest._id", 1);
    assertThat(pipeline.get(4)).containsEntry("$limit", 10L);
    assertThat(aggregationCaptor.getValue().getOptions().isAllowDiskUse()).isTrue();

    assertThat(result).hasSize(1);
    assertThat(result.get(0).getId()).isEqualTo(id2);
    assertThat(result.get(0).getCompactionKey()).isEqualTo("order-1");
    assertThat(result.get(0).getCompactionToken()).isEqualTo(List.of(id2.toString(), id1.toString()));
  }

  @Test
  void delete_with_compaction_token_removes_all_superseded_ids() {
    final UUID id1 = UUID.randomUUID();
    final UUID id2 = UUID.randomUUID();
    final OutboxMessage winner = OutboxMessage.builder()
        .id(id2)
        .bindingName("output")
        .capturedAt(Instant.now())
        .destination("orders")
        .headers(Map.of())
        .payload("v2")
        .compactionKey("order-1")
        .compactionToken(List.of(id2.toString(), id1.toString()))
        .build();

    this.repository.delete(winner);

    final ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(this.mongoTemplate).remove(queryCaptor.capture(), eq(OutboxMessageDocument.class), eq("SCS_OUTBOX"));
    assertThat(queryCaptor.getValue().getQueryObject().toJson())
        .contains(id1.toString())
        .contains(id2.toString());
  }

  @Test
  void delete_without_compaction_key_deletes_single_document_by_id() {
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

    final ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(this.mongoTemplate).remove(queryCaptor.capture(), eq(OutboxMessageDocument.class), eq("SCS_OUTBOX"));
    assertThat(queryCaptor.getValue().getQueryObject().get("id")).isEqualTo(id.toString());
  }

  @Test
  void delete_with_empty_or_missing_compaction_token_falls_back_to_single_document_delete() {
    final UUID id1 = UUID.randomUUID();
    final OutboxMessage missingToken = OutboxMessage.builder()
        .id(id1)
        .bindingName("output")
        .capturedAt(Instant.now())
        .destination("orders")
        .headers(Map.of())
        .payload("v1")
        .compactionKey("order-1")
        .build();

    final UUID id2 = UUID.randomUUID();
    final OutboxMessage emptyToken = missingToken.toBuilder()
        .id(id2)
        .compactionToken(List.of())
        .build();

    this.repository.delete(missingToken);
    this.repository.delete(emptyToken);

    final ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(this.mongoTemplate, times(2))
        .remove(queryCaptor.capture(), eq(OutboxMessageDocument.class), eq("SCS_OUTBOX"));
    assertThat(queryCaptor.getAllValues().get(0).getQueryObject().get("id")).isEqualTo(id1.toString());
    assertThat(queryCaptor.getAllValues().get(1).getQueryObject().get("id")).isEqualTo(id2.toString());
  }

  @Test
  @SuppressWarnings("unchecked")
  void find_all_excluding_empty_or_null_destinations_delegates_to_find_all_and_skips_null_latest() {
    final UUID keylessId = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "k".getBytes(StandardCharsets.UTF_8);

    final Document missingLatest = new Document();
    final Document keylessRaw = new Document("_id", keylessId.toString());
    final Document keylessRow = new Document()
        .append("latest", keylessRaw)
        .append("supersededIds", List.of(keylessId.toString()));

    final OutboxMessageDocument keylessDoc = OutboxMessageDocument.builder()
        .id(keylessId.toString())
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .compactionKey(null)
        .build();

    final AggregationResults<Document> aggResults = mock(AggregationResults.class);
    when(aggResults.getMappedResults()).thenReturn(List.of(missingLatest, keylessRow));
    when(this.mongoTemplate.aggregate(any(Aggregation.class), eq("SCS_OUTBOX"), eq(Document.class)))
        .thenReturn(aggResults);
    when(this.mongoConverter.read(OutboxMessageDocument.class, keylessRaw)).thenReturn(keylessDoc);
    when(this.serializer.deserialize(any(SerializedOutboxMessage.class))).thenReturn(
        OutboxMessage.builder()
            .id(keylessId)
            .bindingName("output")
            .capturedAt(now)
            .destination("orders")
            .headers(Map.of())
            .payload(payload)
            .build());

    final List<OutboxMessage> resultEmpty = this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of(), 0);
    final List<OutboxMessage> resultNull = this.repository.findAllOrderByCapturedAtExcludingDestinations(null, 0);

    assertThat(resultEmpty).hasSize(1);
    assertThat(resultEmpty.get(0).getCompactionKey()).isNull();
    assertThat(resultEmpty.get(0).getCompactionToken()).isNull();
    assertThat(resultNull).hasSize(1);
  }

  @Test
  @SuppressWarnings("unchecked")
  void deserialization_error_stops_iteration_and_returns_preceding_messages() {
    final UUID goodId = UUID.randomUUID();
    final UUID badId = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "ok".getBytes(StandardCharsets.UTF_8);

    final Document goodRaw = new Document("_id", goodId.toString());
    final Document badRaw = new Document("_id", badId.toString());
    final Document goodRow = new Document("latest", goodRaw).append("supersededIds", List.of(goodId.toString()));
    final Document badRow = new Document("latest", badRaw).append("supersededIds", List.of(badId.toString()));

    final OutboxMessageDocument goodDoc = OutboxMessageDocument.builder()
        .id(goodId.toString())
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .compactionKey("k1")
        .build();
    final OutboxMessageDocument badDoc = OutboxMessageDocument.builder()
        .id(badId.toString())
        .bindingName("output")
        .capturedAt(now.plusSeconds(1))
        .destination("orders")
        .headers("{bad")
        .payload(payload)
        .compactionKey("k2")
        .build();

    final AggregationResults<Document> aggResults = mock(AggregationResults.class);
    when(aggResults.getMappedResults()).thenReturn(List.of(goodRow, badRow));
    when(this.mongoTemplate.aggregate(any(Aggregation.class), eq("SCS_OUTBOX"), eq(Document.class)))
        .thenReturn(aggResults);
    when(this.mongoConverter.read(OutboxMessageDocument.class, goodRaw)).thenReturn(goodDoc);
    when(this.mongoConverter.read(OutboxMessageDocument.class, badRaw)).thenReturn(badDoc);
    when(this.serializer.deserialize(any(SerializedOutboxMessage.class)))
        .thenReturn(OutboxMessage.builder()
            .id(goodId)
            .bindingName("output")
            .capturedAt(now)
            .destination("orders")
            .headers(Map.of())
            .payload(payload)
            .build())
        .thenThrow(new IllegalArgumentException("corrupted headers"));

    final List<OutboxMessage> result = this.repository.findAllOrderByCapturedAt(10);

    assertThat(result).hasSize(1);
    assertThat(result.get(0).getId()).isEqualTo(goodId);
  }
}
