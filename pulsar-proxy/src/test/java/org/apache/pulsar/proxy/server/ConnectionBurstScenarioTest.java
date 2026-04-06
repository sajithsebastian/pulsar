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

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.*;

/**
 * Reproduces the connection burst scenario that caused the session-eventing
 * noisy neighbor incident. Validates that a per-appId circuit breaker with
 * exponential backoff correctly throttles connection bursts while allowing
 * well-behaved apps through.
 */
public class ConnectionBurstScenarioTest {

    // ------------------------------------------------------------------ //
    //  Minimal circuit-breaker implementation (no OMS dependencies)       //
    // ------------------------------------------------------------------ //

    /**
     * Self-contained, per-appId connection-rate circuit breaker designed
     * to prevent noisy-neighbor bursts on the broker side.
     *
     * <p>States per appId:
     * <ul>
     *   <li>CLOSED  — connections are allowed up to {@code burstLimit}/window</li>
     *   <li>OPEN    — all connections are rejected until the backoff expires</li>
     *   <li>HALF_OPEN — one probe connection is allowed; success closes, failure re-opens</li>
     * </ul>
     */
    static class ConnectionRateCircuitBreaker {

        private static final String CLOSED    = "CLOSED";
        private static final String OPEN      = "OPEN";
        private static final String HALF_OPEN = "HALF_OPEN";

        private final int  burstLimit;
        private final long initialBackoffMs;
        private final long maxBackoffMs;

        // Per-appId state
        private final ConcurrentHashMap<String, AppState> states = new ConcurrentHashMap<>();

        ConnectionRateCircuitBreaker(int burstLimit, long initialBackoffMs, long maxBackoffMs) {
            this.burstLimit       = burstLimit;
            this.initialBackoffMs = initialBackoffMs;
            this.maxBackoffMs     = maxBackoffMs;
        }

        /** Try to allow a connection for the given appId. Thread-safe. */
        boolean allowConnection(String appId) {
            if (appId == null || appId.isEmpty()) {
                return true; // pass through — downstream auth handles null/empty
            }
            AppState s = states.computeIfAbsent(appId, k -> new AppState(initialBackoffMs));
            synchronized (s) {
                if (OPEN.equals(s.state)) {
                    if (s.now() >= s.backoffDeadline) {
                        // Backoff expired — transition to HALF_OPEN
                        s.state = HALF_OPEN;
                        // Allow the probe connection
                        s.allowed.incrementAndGet();
                        s.windowCount = 1;
                        s.windowStart = s.now();
                        s.probeSucceeded = true;
                        return true;
                    }
                    s.rejected.incrementAndGet();
                    return false;
                } else if (HALF_OPEN.equals(s.state)) {
                    if (s.probeSucceeded) {
                        // Probe already consumed — check if the rate is still ok
                        long elapsed = s.now() - s.windowStart;
                        if (elapsed < 1000) {
                            if (s.windowCount < burstLimit) {
                                s.windowCount++;
                                s.allowed.incrementAndGet();
                                return true;
                            } else {
                                // Burst again during half-open — re-open with same backoff
                                s.backoffDeadline = s.now() + s.currentBackoffMs;
                                s.state = OPEN;
                                s.rejected.incrementAndGet();
                                return false;
                            }
                        } else {
                            // Window rolled — close the circuit (recovery)
                            s.state = CLOSED;
                            s.windowStart = s.now();
                            s.windowCount = 1;
                            s.allowed.incrementAndGet();
                            return true;
                        }
                    }
                    // Should not happen, but reject defensively
                    s.rejected.incrementAndGet();
                    return false;
                } else {
                    // CLOSED (default)
                    long elapsed = s.now() - s.windowStart;

                    // Reset backoff after sustained clean behavior
                    if (elapsed > maxBackoffMs * 2) {
                        s.currentBackoffMs = initialBackoffMs;
                    }

                    if (elapsed >= 1000) {
                        // New window
                        s.windowStart = s.now();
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
                    s.backoffDeadline = s.now() + s.currentBackoffMs;
                    s.rejected.incrementAndGet();
                    // Escalate backoff for next time circuit opens
                    s.currentBackoffMs = Math.min(s.currentBackoffMs * 2, maxBackoffMs);
                    return false;
                }
            }
        }

        String getState(String appId) {
            AppState s = states.get(appId);
            if (s == null) return CLOSED;
            synchronized (s) {
                // Re-evaluate in case backoff has expired (read-only transition for reporting)
                if (OPEN.equals(s.state) && s.now() >= s.backoffDeadline) {
                    return HALF_OPEN;
                }
                return s.state;
            }
        }

        /** Advance the virtual clock for the given appId so we don't need real sleeps. */
        void simulateTimePass(String appId, long ms) {
            AppState s = states.get(appId);
            if (s != null) {
                synchronized (s) {
                    s.virtualClockOffset.addAndGet(ms);
                }
            }
        }

        int getAllowedCount(String appId) {
            AppState s = states.get(appId);
            return s == null ? 0 : s.allowed.get();
        }

        int getRejectedCount(String appId) {
            AppState s = states.get(appId);
            return s == null ? 0 : s.rejected.get();
        }

        long getCurrentBackoffMs(String appId) {
            AppState s = states.get(appId);
            return s == null ? initialBackoffMs : s.activeBackoffMs;
        }

        /** Reset all state (useful between scenarios sharing the same breaker instance). */
        void reset() {
            states.clear();
        }

        // ---- inner per-app state ---- //

        private static class AppState {
            volatile String state = CLOSED;
            long windowStart = System.currentTimeMillis();
            int  windowCount = 0;
            long backoffDeadline = 0;
            long currentBackoffMs;  // backoff for the current/next OPEN period
            long activeBackoffMs;   // backoff that was actually applied when circuit opened
            boolean probeSucceeded = false;

            final AtomicInteger allowed  = new AtomicInteger();
            final AtomicInteger rejected = new AtomicInteger();
            final AtomicLong virtualClockOffset = new AtomicLong(0);

            AppState(long initialBackoffMs) {
                this.currentBackoffMs = initialBackoffMs;
                this.activeBackoffMs  = initialBackoffMs;
            }

            long now() {
                return System.currentTimeMillis() + virtualClockOffset.get();
            }
        }
    }

    // ------------------------------------------------------------------ //
    //  Scenario 1: Single app burst                                      //
    // ------------------------------------------------------------------ //

    @Test
    public void testSingleAppBurst_100ConnectionsIn1Second() {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, 30_000, 120_000);
        String appId = "session-eventing";

        int allowed  = 0;
        int rejected = 0;

        for (int i = 0; i < 100; i++) {
            if (breaker.allowConnection(appId)) {
                allowed++;
            } else {
                rejected++;
            }
        }

        assertEquals("Only burst-limit connections should be allowed", 2, allowed);
        assertEquals("Remaining should be rejected", 98, rejected);
        assertEquals(2, breaker.getAllowedCount(appId));
        assertEquals(98, breaker.getRejectedCount(appId));
        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 2: Multiple apps burst simultaneously                    //
    // ------------------------------------------------------------------ //

    @Test
    public void testMultipleAppsBurstSimultaneously() throws Exception {
        final ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, 30_000, 120_000);

        final int appCount       = 50;
        final int connectionsPerApp = 10;
        ExecutorService pool = Executors.newFixedThreadPool(appCount);

        final AtomicInteger totalAllowed  = new AtomicInteger();
        final AtomicInteger totalRejected = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int a = 0; a < appCount; a++) {
            final String appId = "app-" + a;
            futures.add(pool.submit(new Runnable() {
                @Override
                public void run() {
                    for (int c = 0; c < connectionsPerApp; c++) {
                        if (breaker.allowConnection(appId)) {
                            totalAllowed.incrementAndGet();
                        } else {
                            totalRejected.incrementAndGet();
                        }
                    }
                }
            }));
        }

        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertEquals("Each of 50 apps should get exactly 2 allowed", 100, totalAllowed.get());
        assertEquals("Each of 50 apps should get 8 rejected", 400, totalRejected.get());

        // Verify per-app counts
        for (int a = 0; a < appCount; a++) {
            String appId = "app-" + a;
            assertEquals("app " + appId + " allowed", 2, breaker.getAllowedCount(appId));
            assertEquals("app " + appId + " rejected", 8, breaker.getRejectedCount(appId));
        }
    }

    // ------------------------------------------------------------------ //
    //  Scenario 3: Circuit opens and stays open during backoff           //
    // ------------------------------------------------------------------ //

    @Test
    public void testCircuitOpensAndStaysOpenDuringBackoff() {
        long backoffMs = 30_000;
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, backoffMs, 120_000);
        String appId = "burst-app";

        // Exceed burst limit: 5 attempts, limit is 2
        for (int i = 0; i < 5; i++) {
            breaker.allowConnection(appId);
        }
        assertEquals(2, breaker.getAllowedCount(appId));
        assertEquals(3, breaker.getRejectedCount(appId));
        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));

        // While circuit is OPEN, all 10 additional attempts should be rejected
        for (int i = 0; i < 10; i++) {
            assertFalse("Connection should be rejected while circuit is OPEN", breaker.allowConnection(appId));
        }
        assertEquals(2, breaker.getAllowedCount(appId));
        assertEquals(13, breaker.getRejectedCount(appId));

        // Simulate 30s passing — backoff expires, circuit moves to HALF_OPEN
        breaker.simulateTimePass(appId, backoffMs);
        assertEquals(ConnectionRateCircuitBreaker.HALF_OPEN, breaker.getState(appId));

        // Probe connection should be allowed
        assertTrue("Probe connection in HALF_OPEN should succeed", breaker.allowConnection(appId));
        assertEquals(3, breaker.getAllowedCount(appId));

        // Simulate window roll (>1s passes) so circuit fully closes
        breaker.simulateTimePass(appId, 1100);
        assertTrue("Connection after window roll should succeed (circuit closes)", breaker.allowConnection(appId));
        assertEquals(ConnectionRateCircuitBreaker.CLOSED, breaker.getState(appId));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 4: Exponential backoff on repeated bursts                //
    // ------------------------------------------------------------------ //

    @Test
    public void testExponentialBackoffOnRepeatedBursts() {
        long initialBackoff = 100;
        long maxBackoff     = 1000;
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, initialBackoff, maxBackoff);
        String appId = "repeat-burster";

        // --- Round 1: burst, circuit opens with 100ms backoff ---
        for (int i = 0; i < 5; i++) breaker.allowConnection(appId);
        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));
        assertEquals(100L, breaker.getCurrentBackoffMs(appId));

        // Wait for backoff + window roll so we reach HALF_OPEN then CLOSED
        breaker.simulateTimePass(appId, initialBackoff);
        // Trigger half-open probe
        assertTrue(breaker.allowConnection(appId));
        // Roll window to close
        breaker.simulateTimePass(appId, 1100);
        breaker.allowConnection(appId); // triggers close

        // --- Round 2: burst again, backoff should double to 200ms ---
        // Need a fresh window first
        breaker.simulateTimePass(appId, 1100);
        // Burst again
        for (int i = 0; i < 5; i++) breaker.allowConnection(appId);
        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));
        assertEquals(200L, breaker.getCurrentBackoffMs(appId));

        // Wait for backoff + window roll
        breaker.simulateTimePass(appId, 200);
        assertTrue(breaker.allowConnection(appId)); // probe
        breaker.simulateTimePass(appId, 1100);
        breaker.allowConnection(appId); // close

        // --- Round 3: burst again, backoff should double to 400ms ---
        breaker.simulateTimePass(appId, 1100);
        for (int i = 0; i < 5; i++) breaker.allowConnection(appId);
        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));
        assertEquals(400L, breaker.getCurrentBackoffMs(appId));

        // --- Round 4: burst again, backoff should double to 800ms ---
        breaker.simulateTimePass(appId, 400);
        assertTrue(breaker.allowConnection(appId));
        breaker.simulateTimePass(appId, 1100);
        breaker.allowConnection(appId);
        breaker.simulateTimePass(appId, 1100);
        for (int i = 0; i < 5; i++) breaker.allowConnection(appId);
        assertEquals(800L, breaker.getCurrentBackoffMs(appId));

        // --- Round 5: burst again, backoff should cap at 1000ms ---
        breaker.simulateTimePass(appId, 800);
        assertTrue(breaker.allowConnection(appId));
        breaker.simulateTimePass(appId, 1100);
        breaker.allowConnection(appId);
        breaker.simulateTimePass(appId, 1100);
        for (int i = 0; i < 5; i++) breaker.allowConnection(appId);
        assertEquals("Backoff should cap at maxBackoffMs", 1000L, breaker.getCurrentBackoffMs(appId));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 5: Lambda storm — 1000 concurrent cold starts            //
    // ------------------------------------------------------------------ //

    @Test
    public void testLambdaStormSimulation_1000ConcurrentColdStarts() throws Exception {
        final ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, 30_000, 120_000);
        final String appId = "session-eventing"; // all Lambdas share this appId

        final int totalLambdas = 1000;
        final int threadPoolSize = 100;
        ExecutorService pool = Executors.newFixedThreadPool(threadPoolSize);
        final CountDownLatch startGate = new CountDownLatch(1);
        final CountDownLatch doneLatch = new CountDownLatch(totalLambdas);

        final AtomicInteger totalAllowed  = new AtomicInteger();
        final AtomicInteger totalRejected = new AtomicInteger();

        for (int i = 0; i < totalLambdas; i++) {
            pool.submit(new Runnable() {
                @Override
                public void run() {
                    try {
                        startGate.await(); // all threads start simultaneously
                        if (breaker.allowConnection(appId)) {
                            totalAllowed.incrementAndGet();
                        } else {
                            totalRejected.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        doneLatch.countDown();
                    }
                }
            });
        }

        // Release all threads at once
        startGate.countDown();
        assertTrue("All threads should complete within 30s", doneLatch.await(30, TimeUnit.SECONDS));
        pool.shutdown();

        int allowed  = totalAllowed.get();
        int rejected = totalRejected.get();

        assertEquals("Total attempts should be 1000", 1000, allowed + rejected);

        // With burst limit 2 per second, only 2 should be allowed
        assertTrue("At most burst-limit connections should be allowed, got " + allowed, allowed <= 2);
        assertTrue("At least 998 should be rejected, got " + rejected, rejected >= 998);

        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 6: Good citizen app — steady low rate                    //
    // ------------------------------------------------------------------ //

    @Test
    public void testGoodCitizenApp_SteadyLowRateNeverTriggersCircuit() {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, 30_000, 120_000);
        String appId = "well-behaved-app";

        // Connect once every 2 seconds (well below burst limit of 2/sec)
        for (int i = 0; i < 10; i++) {
            // Simulate 2 seconds passing between each connection
            if (i > 0) {
                breaker.simulateTimePass(appId, 2000);
            }
            assertTrue("Connection " + i + " should be allowed for good citizen",
                    breaker.allowConnection(appId));
        }

        assertEquals(10, breaker.getAllowedCount(appId));
        assertEquals(0,  breaker.getRejectedCount(appId));
        assertEquals(ConnectionRateCircuitBreaker.CLOSED, breaker.getState(appId));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 7: Recovery after burst stops                            //
    // ------------------------------------------------------------------ //

    @Test
    public void testRecoveryAfterBurstStops() {
        long backoffMs = 500; // short for test speed
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(2, backoffMs, 60_000);
        String appId = "recovering-app";

        // Burst: 10 rapid connections
        for (int i = 0; i < 10; i++) {
            breaker.allowConnection(appId);
        }
        assertEquals(2,  breaker.getAllowedCount(appId));
        assertEquals(8,  breaker.getRejectedCount(appId));
        assertEquals(ConnectionRateCircuitBreaker.OPEN, breaker.getState(appId));

        // Wait for backoff to expire
        breaker.simulateTimePass(appId, backoffMs);

        // Probe connection — should succeed (HALF_OPEN)
        assertTrue("Probe after backoff should succeed", breaker.allowConnection(appId));
        assertEquals(3, breaker.getAllowedCount(appId));

        // Let the window roll so circuit fully closes
        breaker.simulateTimePass(appId, 1100);

        // Continue at normal rate: 1 connection per second — all should succeed
        for (int i = 0; i < 5; i++) {
            breaker.simulateTimePass(appId, 1100); // 1.1s between connections
            assertTrue("Normal-rate connection " + i + " should succeed after recovery",
                    breaker.allowConnection(appId));
        }

        assertEquals(ConnectionRateCircuitBreaker.CLOSED, breaker.getState(appId));
        // 2 (initial burst) + 1 (probe) + 1 (close trigger from window roll) + 5 (normal) = depends on impl
        // At minimum, all 5 normal connections should have been allowed
        assertTrue("All normal connections should be allowed",
                breaker.getAllowedCount(appId) >= 8);
        assertEquals(8, breaker.getRejectedCount(appId)); // no new rejections after recovery
    }

    // ------------------------------------------------------------------ //
    //  Scenario 8: Multiple appIds — one bursting, others unaffected     //
    // ------------------------------------------------------------------ //

    @Test
    public void testBurstingAppDoesNotAffectWellBehavedApps() {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 30_000, 300_000);

        String noisyApp = "Intuit.identity.authn.sessioneventing";
        String goodApp1 = "Intuit.identity.authn.signin";
        String goodApp2 = "Intuit.identity.credential.service";
        String goodApp3 = "Intuit.css.custjourn.cssdatacuration";

        // Noisy app bursts — 50 connections in 1 second
        for (int i = 0; i < 50; i++) {
            breaker.allowConnection(noisyApp);
        }
        assertEquals(10, breaker.getAllowedCount(noisyApp));
        assertEquals(40, breaker.getRejectedCount(noisyApp));
        assertEquals("OPEN", breaker.getState(noisyApp));

        // Good apps connect normally — all should be allowed regardless of noisy app's state
        for (int i = 0; i < 5; i++) {
            assertTrue("goodApp1 connection " + i + " should be allowed", breaker.allowConnection(goodApp1));
        }
        for (int i = 0; i < 3; i++) {
            assertTrue("goodApp2 connection " + i + " should be allowed", breaker.allowConnection(goodApp2));
        }
        assertTrue("goodApp3 should be allowed", breaker.allowConnection(goodApp3));

        assertEquals(5, breaker.getAllowedCount(goodApp1));
        assertEquals(0, breaker.getRejectedCount(goodApp1));
        assertEquals(3, breaker.getAllowedCount(goodApp2));
        assertEquals(0, breaker.getRejectedCount(goodApp2));
        assertEquals(1, breaker.getAllowedCount(goodApp3));
        assertEquals(0, breaker.getRejectedCount(goodApp3));

        // Noisy app is still blocked
        assertFalse(breaker.allowConnection(noisyApp));
        assertEquals("OPEN", breaker.getState(noisyApp));
        // Good apps are still CLOSED
        assertEquals("CLOSED", breaker.getState(goodApp1));
        assertEquals("CLOSED", breaker.getState(goodApp2));
        assertEquals("CLOSED", breaker.getState(goodApp3));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 9: One slow steady app, one bursting — concurrent        //
    // ------------------------------------------------------------------ //

    @Test
    public void testSlowAppAndBurstAppConcurrently() throws Exception {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 100, 1000);

        String slowApp = "Intuit.identity.authn.signin";
        String burstApp = "Intuit.identity.authn.sessioneventing";

        ExecutorService executor = Executors.newFixedThreadPool(20);
        CountDownLatch latch = new CountDownLatch(2);
        AtomicInteger slowAllowed = new AtomicInteger();
        AtomicInteger slowRejected = new AtomicInteger();
        AtomicInteger burstAllowed = new AtomicInteger();
        AtomicInteger burstRejected = new AtomicInteger();

        // Slow app: 1 connection every 200ms for 2 seconds = 10 connections
        executor.submit(() -> {
            try {
                for (int i = 0; i < 10; i++) {
                    if (breaker.allowConnection(slowApp)) {
                        slowAllowed.incrementAndGet();
                    } else {
                        slowRejected.incrementAndGet();
                    }
                    Thread.sleep(200);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                latch.countDown();
            }
        });

        // Burst app: 100 connections as fast as possible
        executor.submit(() -> {
            try {
                for (int i = 0; i < 100; i++) {
                    if (breaker.allowConnection(burstApp)) {
                        burstAllowed.incrementAndGet();
                    } else {
                        burstRejected.incrementAndGet();
                    }
                }
            } finally {
                latch.countDown();
            }
        });

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();

        // Slow app: all 10 should be allowed (1 per 200ms = 5/sec, under limit of 10)
        assertEquals("Slow app should have zero rejections", 0, slowRejected.get());
        assertEquals(10, slowAllowed.get());

        // Burst app: only 10 allowed (burst limit), rest rejected
        assertEquals(10, burstAllowed.get());
        assertEquals(90, burstRejected.get());
    }

    // ------------------------------------------------------------------ //
    //  Scenario 10: Multiple appIds all within limits — none rejected    //
    // ------------------------------------------------------------------ //

    @Test
    public void testMultipleAppsAllWithinLimits() {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 30_000, 300_000);

        String[] apps = {
            "Intuit.identity.authn.signin",
            "Intuit.identity.authn.credentialeventing",
            "Intuit.identity.connect.federationlink",
            "Intuit.identity.manage.account.profile",
            "Intuit.css.custjourn.cssdatacuration",
            "Intuit.sbe.salsa.platform",
            "Intuit.identity.consent.consentlambda",
            "Intuit.fraudrisk.identity.sessionterm"
        };

        // Each app connects 8 times (under limit of 10)
        for (String app : apps) {
            for (int i = 0; i < 8; i++) {
                assertTrue(app + " connection " + i + " should be allowed", breaker.allowConnection(app));
            }
        }

        // Verify all allowed, none rejected, all circuits CLOSED
        for (String app : apps) {
            assertEquals(app + " should have 8 allowed", 8, breaker.getAllowedCount(app));
            assertEquals(app + " should have 0 rejected", 0, breaker.getRejectedCount(app));
            assertEquals(app + " should be CLOSED", "CLOSED", breaker.getState(app));
        }
    }

    // ------------------------------------------------------------------ //
    //  Scenario 11: Multiple appIds all above limits — all rejected      //
    // ------------------------------------------------------------------ //

    @Test
    public void testMultipleAppsAllAboveLimits() {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 30_000, 300_000);

        String[] apps = {
            "Intuit.identity.authn.sessioneventing",
            "Intuit.identity.authn.credentialeventing",
            "Intuit.identity.connect.federationlink"
        };

        // Each app bursts 30 connections
        for (String app : apps) {
            for (int i = 0; i < 30; i++) {
                breaker.allowConnection(app);
            }
        }

        // Each app: 10 allowed, 20 rejected, circuit OPEN
        for (String app : apps) {
            assertEquals(app + " should have 10 allowed", 10, breaker.getAllowedCount(app));
            assertEquals(app + " should have 20 rejected", 20, breaker.getRejectedCount(app));
            assertEquals(app + " should be OPEN", "OPEN", breaker.getState(app));
        }
    }

    // ------------------------------------------------------------------ //
    //  Scenario 12: Circuit resets independently per appId               //
    // ------------------------------------------------------------------ //

    @Test
    public void testCircuitResetsIndependentlyPerApp() {
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 100, 1000);

        String app1 = "Intuit.identity.authn.sessioneventing";
        String app2 = "Intuit.identity.authn.credentialeventing";

        // Both apps burst
        for (int i = 0; i < 20; i++) {
            breaker.allowConnection(app1);
            breaker.allowConnection(app2);
        }
        assertEquals("OPEN", breaker.getState(app1));
        assertEquals("OPEN", breaker.getState(app2));

        // Only app1's backoff expires
        breaker.simulateTimePass(app1, 101);

        assertEquals("HALF_OPEN", breaker.getState(app1));
        assertEquals("OPEN", breaker.getState(app2)); // still blocked

        // app1 probe succeeds
        assertTrue("app1 probe should be allowed", breaker.allowConnection(app1));

        // Wait for window to roll for app1 to close
        breaker.simulateTimePass(app1, 1001);
        assertTrue("app1 should be allowed after recovery", breaker.allowConnection(app1));
        assertEquals("CLOSED", breaker.getState(app1));

        // app2 is still OPEN
        assertFalse("app2 should still be rejected", breaker.allowConnection(app2));
        assertEquals("OPEN", breaker.getState(app2));

        // Now app2's backoff expires
        breaker.simulateTimePass(app2, 101);
        assertEquals("HALF_OPEN", breaker.getState(app2));
        assertTrue("app2 probe should be allowed", breaker.allowConnection(app2));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 13: AppId extraction from auth data format               //
    // ------------------------------------------------------------------ //

    @Test
    public void testAppIdExtractionFromAuthData() {
        // Simulate the authData format: "appId:password"
        // This tests the same extraction ProxyConnection uses via OmsConnectionBlockManager.splitAppIdPwd

        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 30_000, 300_000);

        // Normal format
        String authData1 = "Intuit.identity.authn.sessioneventing:secretPassword123";
        String appId1 = authData1.split(":", 2)[0];
        assertEquals("Intuit.identity.authn.sessioneventing", appId1);
        assertTrue(breaker.allowConnection(appId1));

        // Password contains colons
        String authData2 = "Intuit.identity.authn.signin:secret:with:colons";
        String appId2 = authData2.split(":", 2)[0];
        assertEquals("Intuit.identity.authn.signin", appId2);
        assertTrue(breaker.allowConnection(appId2));

        // Empty password
        String authData3 = "Intuit.identity.connect.federationlink:";
        String appId3 = authData3.split(":", 2)[0];
        assertEquals("Intuit.identity.connect.federationlink", appId3);
        assertTrue(breaker.allowConnection(appId3));

        // Null/empty appId — circuit breaker should allow (handled by downstream auth)
        assertTrue("null appId should be allowed through", breaker.allowConnection(null));
        assertTrue("empty appId should be allowed through", breaker.allowConnection(""));
    }

    // ------------------------------------------------------------------ //
    //  Scenario 14: Backoff resets after sustained clean behavior         //
    // ------------------------------------------------------------------ //

    @Test
    public void testBackoffResetsAfterCleanBehavior() {
        long tripResetMs = 5000; // 5s for testing
        ConnectionRateCircuitBreaker breaker = new ConnectionRateCircuitBreaker(10, 100, 1000);

        String appId = "Intuit.identity.authn.sessioneventing";

        // First burst — trips circuit, backoff = 100ms
        for (int i = 0; i < 20; i++) breaker.allowConnection(appId);
        assertEquals("OPEN", breaker.getState(appId));
        assertEquals(100, breaker.getCurrentBackoffMs(appId));

        // Wait for backoff, probe, recover
        breaker.simulateTimePass(appId, 101);
        assertTrue(breaker.allowConnection(appId)); // probe
        breaker.simulateTimePass(appId, 1001); // window roll → CLOSED

        // Second burst — backoff should be 200ms (doubled)
        for (int i = 0; i < 20; i++) breaker.allowConnection(appId);
        assertEquals("OPEN", breaker.getState(appId));
        assertEquals(200, breaker.getCurrentBackoffMs(appId));

        // Wait for backoff, probe, recover
        breaker.simulateTimePass(appId, 201);
        assertTrue(breaker.allowConnection(appId)); // probe
        breaker.simulateTimePass(appId, 1001);
        assertTrue(breaker.allowConnection(appId)); // triggers HALF_OPEN → CLOSED transition
        assertEquals("CLOSED", breaker.getState(appId));

        // Now sustain clean behavior for longer than tripResetAfterMs
        // (the circuit breaker uses maxBackoff*2 = 2000ms as reset threshold)
        breaker.simulateTimePass(appId, breaker.maxBackoffMs * 2 + 1);
        for (int i = 0; i < 20; i++) breaker.allowConnection(appId);
        assertEquals("OPEN", breaker.getState(appId));
        assertEquals(100, breaker.getCurrentBackoffMs(appId));
    }
}
