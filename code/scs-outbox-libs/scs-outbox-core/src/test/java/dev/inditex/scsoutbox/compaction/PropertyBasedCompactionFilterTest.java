package dev.inditex.scsoutbox.compaction;

import static dev.inditex.scsoutbox.OutboxMessageMother.anOutboxMessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import dev.inditex.scsoutbox.OutboxMessage;

import org.junit.jupiter.api.Test;

class PropertyBasedCompactionFilterTest {

  @Test
  void returns_true_for_included_destination_and_false_for_others() {
    final CompactionProperties properties = new CompactionProperties(true, List.of("orders", "regex:stock-.*"), List.of("stock-audit"));
    final PropertyBasedCompactionFilter filter = new PropertyBasedCompactionFilter(properties);

    final OutboxMessage ordersMsg = anOutboxMessageBuilder().destination("orders").build();
    final OutboxMessage stockMsg = anOutboxMessageBuilder().destination("stock-items").build();
    final OutboxMessage stockAuditMsg = anOutboxMessageBuilder().destination("stock-audit").build();
    final OutboxMessage otherMsg = anOutboxMessageBuilder().destination("payments").build();

    assertThat(filter.shouldCompact(ordersMsg)).isTrue();
    assertThat(filter.shouldCompact(stockMsg)).isTrue();
    assertThat(filter.shouldCompact(stockAuditMsg)).isFalse();
    assertThat(filter.shouldCompact(otherMsg)).isFalse();
  }
}
