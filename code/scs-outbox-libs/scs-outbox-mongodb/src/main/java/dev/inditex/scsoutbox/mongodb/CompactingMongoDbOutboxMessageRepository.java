package dev.inditex.scsoutbox.mongodb;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.mongodb.config.MongoDbProperties;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationOperation;
import org.springframework.data.mongodb.core.aggregation.AggregationOptions;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * MongoDB implementation of {@link dev.inditex.scsoutbox.OutboxMessageRepository} with database-native compaction support.
 *
 * <p>Uses a MongoDB aggregation pipeline to compact across the entire collection per {@code (destination, compactionKey)} while preserving
 * documents without a {@code compactionKey}. On deletion, removes the exact document IDs observed in the compaction snapshot.
 */
@Slf4j
public class CompactingMongoDbOutboxMessageRepository extends MongoDbOutboxMessageRepository {

  private static final String LATEST_FIELD = "latest";

  private static final String SUPERSEDED_IDS_FIELD = "supersededIds";

  /**
   * Creates a new compacting MongoDB repository.
   *
   * @param mongoTemplate the MongoTemplate to use
   * @param serializer serializer used for headers and payloads
   * @param mongoDbProperties MongoDB outbox configuration properties
   */
  public CompactingMongoDbOutboxMessageRepository(
      final MongoTemplate mongoTemplate,
      final OutboxMessageSerializer serializer,
      final MongoDbProperties mongoDbProperties) {
    super(mongoTemplate, serializer, mongoDbProperties);
  }

  @Override
  public List<OutboxMessage> findAllOrderByCapturedAt(final int maxResults) {
    return this.findCompacted(null, maxResults);
  }

  @Override
  public List<OutboxMessage> findAllOrderByCapturedAtExcludingDestinations(
      final Set<String> excludedDestinations,
      final int maxResults) {
    if (excludedDestinations == null || excludedDestinations.isEmpty()) {
      return this.findAllOrderByCapturedAt(maxResults);
    }
    return this.findCompacted(excludedDestinations, maxResults);
  }

  private List<OutboxMessage> findCompacted(final Set<String> excludedDestinations, final int maxResults) {
    final List<AggregationOperation> stages = new ArrayList<>();

    if (excludedDestinations != null && !excludedDestinations.isEmpty()) {
      stages.add(Aggregation.match(Criteria.where("destination").nin(excludedDestinations)));
    }

    // Sort descending within each (destination, compactionKey) so $first picks the latest document
    stages.add(context -> new Document("$sort", new Document()
        .append("destination", 1)
        .append("compactionKey", 1)
        .append("capturedAt", -1)
        .append("_id", -1)));

    // Group by (destination, compactionKey); documents without a string compactionKey group by their unique _id
    stages.add(context -> new Document("$group", new Document()
        .append("_id", new Document()
            .append("destination", "$destination")
            .append("key", new Document("$ifNull", List.of("$compactionKey", "$_id")))
            .append("keyless", new Document("$ne", List.of(new Document("$type", "$compactionKey"), "string"))))
        .append(LATEST_FIELD, new Document("$first", "$$ROOT"))
        .append(SUPERSEDED_IDS_FIELD, new Document("$push", "$_id"))));

    // Order surviving winners chronologically
    stages.add(context -> new Document("$sort", new Document()
        .append(LATEST_FIELD + ".capturedAt", 1)
        .append(LATEST_FIELD + "._id", 1)));

    if (maxResults > 0) {
      stages.add(Aggregation.limit(maxResults));
    }

    final Aggregation aggregation = Aggregation.newAggregation(stages)
        .withOptions(AggregationOptions.builder().allowDiskUse(true).build());

    final AggregationResults<Document> results =
        this.getMongoTemplate().aggregate(aggregation, this.getCollectionName(), Document.class);

    return this.mapAggregationResultsWithDeserializationErrorHandling(results.getMappedResults());
  }

  private List<OutboxMessage> mapAggregationResultsWithDeserializationErrorHandling(final List<Document> results) {
    final List<OutboxMessage> messages = new ArrayList<>();
    for (final Document result : results) {
      final Document latestDoc = result.get(LATEST_FIELD, Document.class);
      if (latestDoc == null) {
        continue;
      }
      final OutboxMessageDocument document =
          this.getMongoTemplate().getConverter().read(OutboxMessageDocument.class, latestDoc);
      try {
        OutboxMessage message = this.map(document);
        if (document.getCompactionKey() != null) {
          final List<String> supersededIds = result.getList(SUPERSEDED_IDS_FIELD, String.class);
          if (supersededIds != null && !supersededIds.isEmpty()) {
            message = message.toBuilder().compactionToken(List.copyOf(supersededIds)).build();
          }
        }
        messages.add(message);
      } catch (final Exception e) {
        log.error("Deserialization failed for message [{}] at destination [{}]. "
            + "Returning {} successfully deserialized messages.",
            document.getId(),
            document.getDestination(),
            messages.size(), e);
        break;
      }
    }
    return messages;
  }

  @Override
  @Transactional(propagation = Propagation.REQUIRED)
  public void delete(final OutboxMessage outboxMessage) {
    if (outboxMessage.getCompactionKey() != null
        && outboxMessage.getCompactionToken() instanceof List<?> rawIds
        && !rawIds.isEmpty()) {
      final List<String> ids = rawIds.stream().map(Object::toString).toList();
      final Query searchQuery = new Query(Criteria.where("id").in(ids));
      this.getMongoTemplate().remove(searchQuery, OutboxMessageDocument.class, this.getCollectionName());
    } else {
      super.delete(outboxMessage);
    }
  }

  @Override
  public OutboxMessageDocument map(final OutboxMessage outboxMessage) {
    return super.map(outboxMessage).toBuilder()
        .compactionKey(outboxMessage.getCompactionKey())
        .build();
  }

  @Override
  public OutboxMessage map(final OutboxMessageDocument document) {
    return super.map(document).toBuilder()
        .compactionKey(document.getCompactionKey())
        .build();
  }
}
