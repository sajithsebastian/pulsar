/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.proxy.server;

import io.prometheus.client.Counter;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Per-appId connection rate circuit breaker for the Pulsar proxy.
 *
 * <p>Prevents noisy neighbor incidents by limiting the rate of new connections
 * per appId per proxy instance. When an appId exceeds the burst limit,
 * the circuit opens with exponential backoff.
 *
 * <p>Configuration via system properties:
 *   -Dpulsar.proxy.connectionRateLimiter.enabled=true
 *   -Dpulsar.proxy.connectionRateLimiter.maxConnectionsPerSecond=2
 *   -Dpulsar.proxy.connectionRateLimiter.initialBackoffMs=30000
 *   -Dpulsar.proxy.connectionRateLimiter.maxBackoffMs=300000
 *   -Dpulsar.proxy.connectionRateLimiter.tripResetAfterMs=600000
 */
public class ConnectionRateCircuitBreaker {

    private static final Logger LOG = LoggerFactory.getLogger(ConnectionRateCircuitBreaker.class);

    private static final String CLOSED    = "CLOSED";
    private static final String OPEN      = "OPEN";
    private static final String HALF_OPEN = "HALF_OPEN";

    private final boolean enabled;
    private final int burstLimit;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final long tripResetAfterMs;

    private final ConcurrentHashMap<String, AppState> states = new ConcurrentHashMap<>();

    // Prometheus metrics
    private static final Counter RATE_LIMITED_CONNECTIONS = Counter
            .build("pulsar_proxy_rate_limited_connections",
                    "Connections rejected by per-appId rate limiter")
            .labelNames("app_id")
            .create().register();

    private static final Counter CIRCUIT_BREAKER_TRIPS = Counter
            .build("pulsar_proxy_circuit_breaker_trips",
                    "Circuit breaker trips per appId")
            .labelNames("app_id")
            .create().register();

    public ConnectionRateCircuitBreaker() {
        this.enabled = Boolean.getBoolean(
                "pulsar.proxy.connectionRateLimiter.enabled");
        this.burstLimit = Integer.getInteger(
                "pulsar.proxy.connectionRateLimiter.maxConnectionsPerSecond", 10);
        this.initialBackoffMs = Long.getLong(
                "pulsar.proxy.connectionRateLimiter.initialBackoffMs", 30000L);
        this.maxBackoffMs = Long.getLong(
                "pulsar.proxy.connectionRateLimiter.maxBackoffMs", 300000L);
        this.tripResetAfterMs = Long.getLong(
                "pulsar.proxy.connectionRateLimiter.tripResetAfterMs", 600000L);
        LOG.info("ConnectionRateCircuitBreaker initialized:"
                + " enabled={} burstLimit={} initialBackoffMs={}"
                + " maxBackoffMs={} tripResetAfterMs={}",
                enabled, burstLimit, initialBackoffMs,
                maxBackoffMs, tripResetAfterMs);
    }

    // Visible for testing
    ConnectionRateCircuitBreaker(int burstLimit,
            long initialBackoffMs, long maxBackoffMs) {
        this.enabled = true;
        this.burstLimit = burstLimit;
        this.initialBackoffMs = initialBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
        this.tripResetAfterMs = maxBackoffMs * 2;
    }

    /**
     * Check if a connection from the given appId should be allowed.
     * Returns true if allowed, false if rate-limited.
     */
    public boolean allowConnection(String appId) {
        if (!enabled || appId == null || appId.isEmpty()) {
            return true;
        }

        AppState s = states.computeIfAbsent(appId,
                k -> new AppState(initialBackoffMs));
        synchronized (s) {
            long now = s.now();

            if (OPEN.equals(s.state)) {
                if (now >= s.backoffDeadline) {
                    s.state = HALF_OPEN;
                    s.allowed.incrementAndGet();
                    s.windowCount = 1;
                    s.windowStart = now;
                    s.probeSucceeded = true;
                    LOG.info("OmsProxy-CircuitBreakerHalfOpen"
                            + " appId={} backoffMs={}",
                            appId, s.activeBackoffMs);
                    return true;
                }
                s.rejected.incrementAndGet();
                RATE_LIMITED_CONNECTIONS.labels(appId).inc();
                return false;
            } else if (HALF_OPEN.equals(s.state)) {
                if (s.probeSucceeded) {
                    long elapsed = now - s.windowStart;
                    if (elapsed < 1000) {
                        if (s.windowCount < burstLimit) {
                            s.windowCount++;
                            s.allowed.incrementAndGet();
                            return true;
                        } else {
                            s.backoffDeadline = now + s.currentBackoffMs;
                            s.state = OPEN;
                            s.rejected.incrementAndGet();
                            RATE_LIMITED_CONNECTIONS.labels(appId).inc();
                            LOG.warn("OmsProxy-CircuitBreakerReOpened"
                                    + " appId={} backoffMs={}",
                                    appId, s.currentBackoffMs);
                            return false;
                        }
                    } else {
                        // Window rolled — circuit recovers
                        s.state = CLOSED;
                        s.currentBackoffMs = initialBackoffMs;
                        s.windowStart = now;
                        s.windowCount = 1;
                        s.allowed.incrementAndGet();
                        LOG.info("OmsProxy-CircuitBreakerClosed"
                                + " appId={} recovered", appId);
                        return true;
                    }
                }
                s.rejected.incrementAndGet();
                RATE_LIMITED_CONNECTIONS.labels(appId).inc();
                return false;
            } else {
                // CLOSED
                long elapsed = now - s.windowStart;

                // Reset trip counter after sustained good behavior
                if (elapsed > tripResetAfterMs) {
                    s.currentBackoffMs = initialBackoffMs;
                }

                if (elapsed >= 1000) {
                    s.windowStart = now;
                    s.windowCount = 1;
                    s.allowed.incrementAndGet();
                    return true;
                }
                if (s.windowCount < burstLimit) {
                    s.windowCount++;
                    s.allowed.incrementAndGet();
                    return true;
                }
                // Burst limit exceeded — open circuit
                s.state = OPEN;
                s.activeBackoffMs = s.currentBackoffMs;
                s.backoffDeadline = now + s.currentBackoffMs;
                s.rejected.incrementAndGet();
                s.currentBackoffMs = Math.min(
                        s.currentBackoffMs * 2, maxBackoffMs);
                RATE_LIMITED_CONNECTIONS.labels(appId).inc();
                CIRCUIT_BREAKER_TRIPS.labels(appId).inc();
                LOG.warn("OmsProxy-CircuitBreakerOpened"
                        + " appId={} backoffMs={} burstCount={}",
                        appId, s.activeBackoffMs, s.windowCount + 1);
                return false;
            }
        }
    }

    public String getState(String appId) {
        AppState s = states.get(appId);
        if (s == null) {
            return CLOSED;
        }
        synchronized (s) {
            if (OPEN.equals(s.state) && s.now() >= s.backoffDeadline) {
                return HALF_OPEN;
            }
            return s.state;
        }
    }

    public int getAllowedCount(String appId) {
        AppState s = states.get(appId);
        return s == null ? 0 : s.allowed.get();
    }

    public int getRejectedCount(String appId) {
        AppState s = states.get(appId);
        return s == null ? 0 : s.rejected.get();
    }

    public long getCurrentBackoffMs(String appId) {
        AppState s = states.get(appId);
        return s == null ? initialBackoffMs : s.activeBackoffMs;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public int getBurstLimit() {
        return burstLimit;
    }

    public long getInitialBackoffMs() {
        return initialBackoffMs;
    }

    public long getMaxBackoffMs() {
        return maxBackoffMs;
    }

    // Visible for testing
    void simulateTimePass(String appId, long ms) {
        AppState s = states.get(appId);
        if (s != null) {
            synchronized (s) {
                s.virtualClockOffset.addAndGet(ms);
            }
        }
    }

    void reset() {
        states.clear();
    }

    private static class AppState {
        volatile String state = CLOSED;
        long windowStart = System.currentTimeMillis();
        int windowCount = 0;
        long backoffDeadline = 0;
        long currentBackoffMs;
        long activeBackoffMs;
        boolean probeSucceeded = false;

        final AtomicInteger allowed = new AtomicInteger();
        final AtomicInteger rejected = new AtomicInteger();
        final AtomicLong virtualClockOffset = new AtomicLong(0);

        AppState(long initialBackoffMs) {
            this.currentBackoffMs = initialBackoffMs;
            this.activeBackoffMs = initialBackoffMs;
        }

        long now() {
            return System.currentTimeMillis() + virtualClockOffset.get();
        }
    }
}
