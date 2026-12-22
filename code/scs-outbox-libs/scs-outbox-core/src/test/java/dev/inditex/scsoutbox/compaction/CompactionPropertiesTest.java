package dev.inditex.scsoutbox.compaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

class CompactionPropertiesTest {

  @Test
  void defaults_when_null_parameters() {
    final CompactionProperties properties = new CompactionProperties(null, null, null);

    assertThat(properties.isEnabled()).isFalse();
    assertThat(properties.getInclusions()).isEmpty();
    assertThat(properties.getExclusions()).isEmpty();
    assertThat(properties.matches("any-destination")).isTrue();
  }

  @Test
  void matches_only_inclusions_when_inclusions_specified() {
    final CompactionProperties properties = new CompactionProperties(true, List.of("orders", "regex:inventory-.*"), List.of());

    assertThat(properties.isEnabled()).isTrue();
    assertThat(properties.matches("orders")).isTrue();
    assertThat(properties.matches("inventory-stock")).isTrue();
    assertThat(properties.matches("payments")).isFalse();
  }

  @Test
  void matches_all_except_exclusions_when_only_exclusions_specified() {
    final CompactionProperties properties = new CompactionProperties(true, List.of(), List.of("audit", "regex:dlq-.*"));

    assertThat(properties.matches("orders")).isTrue();
    assertThat(properties.matches("audit")).isFalse();
    assertThat(properties.matches("dlq-orders")).isFalse();
  }

  @Test
  void exclusions_take_precedence_over_inclusions() {
    final CompactionProperties properties = new CompactionProperties(
        true,
        List.of("regex:orders-.*"),
        List.of("orders-audit"));

    assertThat(properties.matches("orders-state")).isTrue();
    assertThat(properties.matches("orders-audit")).isFalse();
  }

  @Test
  void throws_when_exact_inclusion_and_exclusion_conflict() {
    assertThatThrownBy(() -> new CompactionProperties(true, List.of("orders"), List.of("orders")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Compaction inclusion list cannot contain any element of exclusion list");
  }

  @Test
  void throws_when_invalid_regex_pattern_configured() {
    assertThatThrownBy(() -> new CompactionProperties(true, List.of("regex:[unclosed"), List.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid regex pattern");
  }
}
