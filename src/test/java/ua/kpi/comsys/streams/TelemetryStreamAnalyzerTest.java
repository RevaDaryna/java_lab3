package ua.kpi.comsys.streams;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TelemetryStreamAnalyzerTest {

    private TelemetryStreamAnalyzer analyzer;

    @BeforeEach
    void setUp() {
        analyzer = new TelemetryStreamAnalyzer();
    }

    private static SensorMetric metric(String deviceId, String type, double value) {
        return new SensorMetric(deviceId, type, value, Instant.EPOCH);
    }

    private static Stream<SensorMetric> increasingValues(String deviceId, String type) {
        return Stream.iterate(0, i -> i + 1)
                .map(i -> metric(deviceId, type, i));
    }

    // findFirstAnomaly

    @Test
    @Timeout(2)
    void findsFirstAnomalyInInfiniteStream() {
        Stream<SensorMetric> stream = Stream.iterate(0, i -> i + 1)
                .map(i -> metric(i % 2 == 0 ? "dev-A" : "dev-B", "temp", i));

        Optional<SensorMetric> result = analyzer.findFirstAnomaly(stream, "dev-A", 10);

        assertEquals(Optional.of(12.0), result.map(SensorMetric::value));
    }

    @Test
    @Timeout(2)
    void stopsReadingInfiniteStreamAfterFirstMatch() {
        AtomicInteger counter = new AtomicInteger();
        Stream<SensorMetric> stream = Stream.generate(
                () -> metric("dev-A", "temp", counter.incrementAndGet()));

        analyzer.findFirstAnomaly(stream, "dev-A", 5);

        assertEquals(6, counter.get());
    }

    @Test
    void returnsEmptyWhenNoAnomalyInFiniteStream() {
        Stream<SensorMetric> stream = Stream.of(
                metric("dev-A", "temp", 1),
                metric("dev-A", "temp", 2));

        assertTrue(analyzer.findFirstAnomaly(stream, "dev-A", 10).isEmpty());
    }

    @Test
    void ignoresAnomaliesOfOtherDevices() {
        Stream<SensorMetric> stream = Stream.of(
                metric("dev-B", "temp", 100),
                metric("dev-A", "temp", 1));

        assertTrue(analyzer.findFirstAnomaly(stream, "dev-A", 10).isEmpty());
    }

    @Test
    void valueEqualToThresholdIsNotAnomaly() {
        Stream<SensorMetric> stream = Stream.of(
                metric("dev-A", "temp", 10),
                metric("dev-A", "temp", 11));

        Optional<Double> value = analyzer.findFirstAnomaly(stream, "dev-A", 10)
                .map(SensorMetric::value);

        assertEquals(Optional.of(11.0), value);
    }

    @Test
    void findFirstAnomalyRejectsNullArguments() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(null, "dev-A", 10));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(Stream.empty(), null, 10));
    }

    // streamActiveMetrics

    @Test
    @Timeout(2)
    void skipsStableMetricsAndTakesNextInInfiniteStream() {
        List<Double> values = analyzer
                .streamActiveMetrics(increasingValues("dev-A", "temp"), 5, 3)
                .stream()
                .map(SensorMetric::value)
                .toList();

        assertEquals(List.of(6.0, 7.0, 8.0), values);
    }

    @Test
    void keepsNormalValuesAfterFirstActiveOne() {
        Stream<SensorMetric> stream = Stream.of(10, 20, 70, 30, 80)
                .map(v -> metric("dev-A", "temp", v));

        List<Double> values = analyzer.streamActiveMetrics(stream, 50, 10)
                .stream()
                .map(SensorMetric::value)
                .toList();

        assertEquals(List.of(70.0, 30.0, 80.0), values);
    }

    @Test
    void returnsEmptyListWhenAllMetricsAreStable() {
        Stream<SensorMetric> stream = Stream.of(1, 2, 3)
                .map(v -> metric("dev-A", "temp", v));

        assertTrue(analyzer.streamActiveMetrics(stream, 50, 5).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    void streamActiveMetricsRejectsNonPositiveMaxCount(int maxCount) {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(Stream.empty(), 5, maxCount));
    }

    @Test
    void streamActiveMetricsRejectsNullStream() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(null, 5, 3));
    }
}