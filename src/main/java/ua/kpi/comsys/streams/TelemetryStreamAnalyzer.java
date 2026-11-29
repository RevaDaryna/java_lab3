package ua.kpi.comsys.streams;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

public class TelemetryStreamAnalyzer {

    public Optional<SensorMetric> findFirstAnomaly(Stream<SensorMetric> stream,
                                                   String targetDeviceId,
                                                   double criticalThreshold) {
        requireNonNull(stream, "stream");
        requireNonNull(targetDeviceId, "targetDeviceId");

        return stream
                .filter(metric -> targetDeviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    public List<SensorMetric> streamActiveMetrics(Stream<SensorMetric> stream,
                                                  double normalThreshold,
                                                  int maxCount) {
        requireNonNull(stream, "stream");
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than 0");
        }

        return stream
                .dropWhile(metric -> metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    public List<Double> calculateMovingAverages(Stream<SensorMetric> stream,
                                                String metricType,
                                                int windowSize,
                                                int outputLimit) {
        requireNonNull(stream, "stream");
        requireNonNull(metricType, "metricType");
        if (windowSize <= 0) {
            throw new IllegalArgumentException("windowSize must be greater than 0");
        }
        if (outputLimit <= 0) {
            throw new IllegalArgumentException("outputLimit must be greater than 0");
        }

        return stream
                .filter(metric -> metricType.equals(metric.metricType()))
                .gather(movingAverage(windowSize, outputLimit))
                .toList();
    }

    private static Gatherer<SensorMetric, ?, Double> movingAverage(int windowSize, int outputLimit) {
        class State {
            final Deque<Double> window = new ArrayDeque<>();
            double sum;
            int emitted;
        }

        return Gatherer.ofSequential(
                State::new,
                Gatherer.Integrator.<State, SensorMetric, Double>of((state, metric, downstream) -> {
                    double value = metric.value();
                    state.window.addLast(value);
                    state.sum += value;
                    if (state.window.size() > windowSize) {
                        state.sum -= state.window.removeFirst();
                    }

                    state.emitted++;
                    boolean accepted = downstream.push(state.sum / state.window.size());
                    return accepted && state.emitted < outputLimit;
                })
        );
    }

    private static void requireNonNull(Object value, String name) {
        if (value == null) {
            throw new IllegalArgumentException(name + " cannot be null");
        }
    }
}