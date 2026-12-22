package dev.inditex.scsoutbox.compaction;

import static dev.inditex.scsoutbox.OutboxMessageMother.anOutboxMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Optional;

import dev.inditex.scsoutbox.OutboxMessage;

import org.junit.jupiter.api.Test;

class CompactionKeyResolverTest {

  @Test
  void returns_null_and_skips_extractor_when_filter_rejects_message() {
    final CompactionFilter filter = mock(CompactionFilter.class);
    final CompactionKeyExtractor extractor = mock(CompactionKeyExtractor.class);
    final CompactionKeyResolver resolver = new CompactionKeyResolver(filter, extractor);
    final OutboxMessage message = anOutboxMessage();
    when(filter.shouldCompact(message)).thenReturn(false);

    final String result = resolver.resolve(message);

    assertThat(result).isNull();
    verify(filter).shouldCompact(message);
    verifyNoInteractions(extractor);
  }

  @Test
  void returns_extracted_key_when_filter_accepts_message() {
    final CompactionFilter filter = mock(CompactionFilter.class);
    final CompactionKeyExtractor extractor = mock(CompactionKeyExtractor.class);
    final CompactionKeyResolver resolver = new CompactionKeyResolver(filter, extractor);
    final OutboxMessage message = anOutboxMessage();
    when(filter.shouldCompact(message)).thenReturn(true);
    when(extractor.extractKey(message)).thenReturn(Optional.of("entity-1"));

    final String result = resolver.resolve(message);

    assertThat(result).isEqualTo("entity-1");
  }

  @Test
  void returns_null_when_filter_accepts_but_extractor_returns_empty() {
    final CompactionFilter filter = mock(CompactionFilter.class);
    final CompactionKeyExtractor extractor = mock(CompactionKeyExtractor.class);
    final CompactionKeyResolver resolver = new CompactionKeyResolver(filter, extractor);
    final OutboxMessage message = anOutboxMessage();
    when(filter.shouldCompact(message)).thenReturn(true);
    when(extractor.extractKey(message)).thenReturn(Optional.empty());

    final String result = resolver.resolve(message);

    assertThat(result).isNull();
  }
}
