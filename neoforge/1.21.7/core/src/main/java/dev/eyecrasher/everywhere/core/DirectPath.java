package dev.eyecrasher.everywhere.core;

import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/** Per-peer connectivity checks; called only after signaling / packet authentication. */
final class DirectPath {
    record Probe(InetSocketAddress target, byte[] nonce, boolean predicted) {}
    record Diagnostics(int candidates, int confirmed, long checks, long replies, long expiredChecks, int rttMillis,
                       long predictedChecks,long predictedReplies) {}
    record CandidateDiagnostics(InetSocketAddress endpoint,long checks,long replies,long expiredChecks,boolean confirmed,
                                int rttMillis,long sinceCheckMillis,long sinceReplyMillis) {}
    private record Pending(InetSocketAddress target, long at, boolean predicted) {}
    private static final long CONSENT = TimeUnit.SECONDS.toNanos(3);
    private static final long CHECK_TIMEOUT = TimeUnit.SECONDS.toNanos(8);
    private static final long HEARTBEAT = TimeUnit.SECONDS.toNanos(1);
    private static final long BACKUP_HEARTBEAT = TimeUnit.MILLISECONDS.toNanos(1250);
    private static final long EXPLORATION = TimeUnit.SECONDS.toNanos(2);

    private static final class Candidate {
        long checkedAt, pongAt, rtt;
        boolean checked, confirmed;
        long checks,replies,expired;
        boolean fresh(long now) { return confirmed && now - pongAt >= 0 && now - pongAt < CONSENT; }
        boolean due(long now, long interval) { return !checked || now - checkedAt >= interval; }
    }

    private final Map<InetSocketAddress,Candidate> candidates = new LinkedHashMap<>();
    private final Map<String,Pending> pending = new LinkedHashMap<>();
    private final Map<InetSocketAddress,Long> hosts = new LinkedHashMap<>();
    private Set<InetSocketAddress> announced = Set.of();
    private InetSocketAddress selected, learned;
    private long startedAt, checks, replies, expiredChecks, exploredAt, evaluatedAt;
    private boolean explored, evaluated;
    private List<InetSocketAddress> predictions=List.of();
    private int predictionCursor, predictionTries;
    private long predictionAt, predictionCheckAt, predictedChecks, predictedReplies;
    private boolean predictionChecked, wasActive;
    // Two sequential routers: our Nth new destination leaves from our Nth port, so it is aimed at the peer's
    // Nth port. The peer does the same and the attempts meet even if they start at different moments.
    private static final int[] SHIFTS={0,1,2,3,0,1,2,4,1,3,5,2};
    private PortPrediction.Sequence sequence;
    private int ownIndex;
    private boolean shifting;

    synchronized void candidates(Collection<InetSocketAddress> endpoints, long now) {
        Set<InetSocketAddress> next = new LinkedHashSet<>(endpoints);
        if (next.size() > 5) throw new IllegalArgumentException("Candidate limit");
        if (next.equals(announced)) return;
        announced = Set.copyOf(next); startedAt = now; explored = false; evaluated = false;
        predictions=PortPrediction.candidates(next); sequence=PortPrediction.sequence(next); restart(now);
        if (learned != null && !permits(learned, now)) learned = null;
        if (selected != null && !permits(selected, now)) selected = null;
        if (selected != null && !announced.contains(selected)) learned = selected;
        candidates.keySet().removeIf(e -> !next.contains(e) && !hosts.containsKey(e) && !e.equals(learned));
        next.forEach(e -> candidates.computeIfAbsent(e, ignored -> new Candidate()));
        pending.entrySet().removeIf(e -> !permits(e.getValue().target, now));
        trim();
    }

    /** index: position of our next new destination in our own router's sequence, or 0 if it is not sequential. */
    synchronized void ownSequence(int index, boolean varyShift) { ownIndex=index; shifting=varyShift; }
    private InetSocketAddress meetingPoint() {
        if(sequence==null || ownIndex<1)return null;
        // One side absorbs ports taken by other devices behind either router; both shifting would never settle.
        return sequence.at(ownIndex+(shifting?SHIFTS[predictionTries%SHIFTS.length]:0));
    }

    synchronized void networkChanged(long now) {
        restart(now);startedAt=now;
        candidates.values().forEach(c -> { if(!c.fresh(now))c.checked=false; });
        explored=false;evaluated=false;
    }
    private void restart(long now) {
        predictionAt=now+TimeUnit.SECONDS.toNanos(1);predictionTries=0;predictionCursor=0;predictionChecked=false;
    }

    synchronized boolean permits(InetSocketAddress source) { return permits(source, System.nanoTime()); }
    private boolean permits(InetSocketAddress source, long now) {
        return source != null && (announced.stream().anyMatch(e -> e.getAddress().equals(source.getAddress()))
                || hosts.entrySet().stream().anyMatch(e -> e.getKey().getAddress().equals(source.getAddress())
                && now - e.getValue() >= 0 && now - e.getValue() < TimeUnit.SECONDS.toNanos(30)));
    }

    // Only called after a pair-encrypted beacon was received on a directly attached private subnet.
    synchronized void host(InetSocketAddress endpoint, long now) {
        if (!HostNetworks.privateAddress(endpoint.getAddress()) || endpoint.getPort() < 1) return;
        boolean added = !hosts.containsKey(endpoint);
        if (added && hosts.size() >= 2) {
            var oldest = hosts.entrySet().stream().filter(e -> !e.getKey().equals(selected))
                    .min(Comparator.comparingInt((Map.Entry<InetSocketAddress,Long> e) -> selected != null
                            && e.getKey().getAddress().equals(selected.getAddress()) ? 1 : 0)
                            .thenComparingLong(Map.Entry::getValue)).orElseThrow().getKey();
            hosts.remove(oldest); candidates.remove(oldest);
        }
        hosts.put(endpoint, now); candidates.computeIfAbsent(endpoint, ignored -> new Candidate());
        evaluated = false;
        // Discovery is not consent: keep the public path while checking the LAN address.
        if (added) { startedAt = now; explored = false; }
        trim();
    }

    synchronized void authenticatedPing(InetSocketAddress source, long now) { learn(source, now); }
    private void learn(InetSocketAddress source, long now) {
        if (!permits(source, now) || candidates.containsKey(source)) return;
        selected(now);
        if (learned != null && !announced.contains(learned) && !learned.equals(selected)) candidates.remove(learned);
        learned = source; candidates.put(source, new Candidate()); explored = false; evaluated = false; trim();
    }

    private void trim() {
        candidates.keySet().removeIf(e -> !announced.contains(e) && !hosts.containsKey(e) && !e.equals(learned) && !e.equals(selected));
        // A fresh peer-reflexive port must still get checked when advertised slots are full.
        while (candidates.size() > 6 + hosts.size()) {
            InetSocketAddress victim = null;
            for (var entry : candidates.entrySet()) {
                var endpoint = entry.getKey();
                if (endpoint.equals(selected) || endpoint.equals(learned) || hosts.containsKey(endpoint)) continue;
                if (victim == null || !entry.getValue().confirmed) victim = endpoint;
            }
            if (victim == null) break;
            candidates.remove(victim);
        }
    }

    synchronized void pong(byte[] nonce, InetSocketAddress source, long now) {
        if (nonce.length != 16 || !permits(source, now)) return;
        Pending check = pending.get(Wire.base64(nonce));
        if (check == null || now - check.at < 0 || now - check.at > CHECK_TIMEOUT
                || !check.target.getAddress().equals(source.getAddress())) return;
        pending.remove(Wire.base64(nonce));
        if (!check.target.equals(source)) { learn(source, now); return; }
        Candidate path = candidates.get(source);
        // A predicted endpoint becomes a route only after its own encrypted, fresh response.
        if(path==null && check.predicted) { learn(source,now);path=candidates.get(source);if(path!=null)path.checks++; }
        if (path == null) return;
        long sample = now - check.at;
        path.rtt = path.confirmed ? (path.rtt * 3 + sample) / 4 : sample;
        path.confirmed = true; path.pongAt = now; replies++;path.replies++;
        if(check.predicted)predictedReplies++;
        evaluated = false;
        if (!announced.contains(source) && !hosts.containsKey(source)) learned = source;
        selected(now); trim();
    }

    synchronized InetSocketAddress selected(long now) {
        Candidate current = candidates.get(selected);
        // Audio packets share the latest network-tick result; avoid rescanning pending checks per frame.
        if (evaluated && now - evaluatedAt >= 0 && now - evaluatedAt < TimeUnit.MILLISECONDS.toNanos(50)
                && (selected == null || current != null && current.fresh(now))) return selected;
        evaluated = true; evaluatedAt = now;
        if (current == null || !current.fresh(now) || !permits(selected, now)) selected = null;
        boolean currentUnresponsive = selected != null && unresponsive(selected, candidates.get(selected), now);
        for (var entry : candidates.entrySet()) {
            if (!entry.getValue().fresh(now) || !permits(entry.getKey(), now)) continue;
            if (unresponsive(entry.getKey(), entry.getValue(), now)) continue;
            if (selected == null || currentUnresponsive || improves(entry.getKey(), entry.getValue(), selected, candidates.get(selected))) {
                selected = entry.getKey();
                currentUnresponsive = false;
            }
        }
        return selected;
    }

    private boolean unresponsive(InetSocketAddress endpoint, Candidate path, long now) {
        long timeout = Math.max(TimeUnit.MILLISECONDS.toNanos(300), Math.min(TimeUnit.MILLISECONDS.toNanos(1500), path.rtt * 4));
        return pending.values().stream().anyMatch(check -> check.target.equals(endpoint)
                && check.at > path.pongAt && now - check.at >= timeout);
    }

    private static boolean improves(InetSocketAddress next, Candidate nextPath, InetSocketAddress current, Candidate currentPath) {
        if (next.equals(current)) return false;
        boolean nextLan = HostNetworks.privateAddress(next.getAddress()), currentLan = HostNetworks.privateAddress(current.getAddress());
        if (nextLan && !currentLan && nextPath.rtt <= currentPath.rtt + TimeUnit.MILLISECONDS.toNanos(5)) return true;
        // A small jitter change or late reply must not keep moving audio between paths.
        long margin = Math.max(TimeUnit.MILLISECONDS.toNanos(15), currentPath.rtt / 5);
        if (!nextLan && currentLan) margin = Math.max(margin, TimeUnit.MILLISECONDS.toNanos(25));
        return nextPath.rtt + margin < currentPath.rtt;
    }

    private InetSocketAddress backup(InetSocketAddress active, long now) {
        InetSocketAddress result = null;
        for (var entry : candidates.entrySet()) {
            if (entry.getKey().equals(active) || !entry.getValue().fresh(now) || !permits(entry.getKey(), now)) continue;
            if (result == null || entry.getValue().rtt < candidates.get(result).rtt) result = entry.getKey();
        }
        return result;
    }

    synchronized Probe probe(long now, BooleanSupplier budget) {
        return probe(now,budget,ignored -> true);
    }
    synchronized Probe probe(long now, BooleanSupplier budget, Predicate<InetSocketAddress> reachable) {
        hosts.entrySet().removeIf(e -> now - e.getValue() >= TimeUnit.SECONDS.toNanos(30));
        var iterator = pending.values().iterator();
        while (iterator.hasNext()) {
            Pending check=iterator.next();
            if(now-check.at>CHECK_TIMEOUT) {
                iterator.remove();expiredChecks++;
                Candidate candidate=candidates.get(check.target);if(candidate!=null)candidate.expired++;
            }
        }
        candidates.keySet().removeIf(e -> !permits(e, now));
        evaluated = false;
        InetSocketAddress active = selected(now); trim();
        if(wasActive && active==null)restart(now);
        wasActive=active!=null;
        InetSocketAddress target = null;
        boolean exploration = false;
        if (active != null) {
            InetSocketAddress reserve = backup(active, now);
            if (reachable.test(active) && candidates.get(active).due(now, HEARTBEAT)) target = active;
            else if (reserve != null && reachable.test(reserve) && candidates.get(reserve).due(now, BACKUP_HEARTBEAT)) target = reserve;
            else if (!explored || now - exploredAt >= EXPLORATION) {
                target = oldest(active, reserve, now, EXPLORATION,reachable);
                exploration = target != null;
            }
        } else {
            long interval = now - startedAt < CHECK_TIMEOUT ? TimeUnit.MILLISECONDS.toNanos(400) : EXPLORATION;
            target = oldest(null, null, now, interval,reachable);
        }
        boolean predicted=false;
        if(target==null && active==null && !predictions.isEmpty() && now>=predictionAt
                && (!predictionChecked || now-predictionCheckAt>=TimeUnit.MILLISECONDS.toNanos(100))) {
            InetSocketAddress meeting=meetingPoint();
            if(meeting!=null && reachable.test(meeting)) { target=meeting;predicted=true; }
            else for(int n=0;n<predictions.size();n++) {
                var candidate=predictions.get((predictionCursor+n)%predictions.size());
                if(reachable.test(candidate)){target=candidate;predicted=true;break;}
            }
        }
        if (target == null || !budget.getAsBoolean()) return null;
        if(predicted) {
            predictionCursor=(predictions.indexOf(target)+1)%predictions.size();
            predictionChecked=true;predictionCheckAt=now;predictedChecks++;
            if(++predictionTries>=32) { predictionTries=0;predictionAt=now+TimeUnit.SECONDS.toNanos(30); }
        } else {
            Candidate path = candidates.get(target); path.checked = true; path.checkedAt = now;path.checks++;
        }
        if (exploration) { explored = true; exploredAt = now; }
        byte[] nonce = Wire.random(16);
        if (pending.size() >= 32) pending.remove(pending.keySet().iterator().next());
        pending.put(Wire.base64(nonce), new Pending(target, now,predicted)); checks++;
        return new Probe(target, nonce,predicted);
    }

    private InetSocketAddress oldest(InetSocketAddress except, InetSocketAddress backup, long now, long interval,
                                     Predicate<InetSocketAddress> reachable) {
        Candidate reflexive = candidates.get(learned);
        if (reflexive != null && !reflexive.checked && !learned.equals(except) && !learned.equals(backup) && reachable.test(learned)) return learned;
        InetSocketAddress result = null;
        for (var entry : candidates.entrySet()) {
            if (entry.getKey().equals(except) || entry.getKey().equals(backup) || !entry.getValue().due(now, interval)
                    || !reachable.test(entry.getKey())) continue;
            Candidate previous = candidates.get(result), candidate = entry.getValue();
            if (result == null || previous.checked && (!candidate.checked || candidate.checkedAt < previous.checkedAt)) result = entry.getKey();
        }
        return result;
    }

    synchronized Diagnostics diagnostics(long now) {
        InetSocketAddress active = selected(now);
        int confirmed = (int)candidates.values().stream().filter(c -> c.fresh(now)).count();
        return new Diagnostics(candidates.size(), confirmed, checks, replies, expiredChecks,
                active == null ? -1 : (int)TimeUnit.NANOSECONDS.toMillis(candidates.get(active).rtt),predictedChecks,predictedReplies);
    }
    synchronized int count() { return candidates.size(); }
    synchronized long checks() { return checks; }
    synchronized List<CandidateDiagnostics> candidateDiagnostics(long now) {
        return candidates.entrySet().stream().map(entry -> {
            Candidate value=entry.getValue();
            return new CandidateDiagnostics(entry.getKey(),value.checks,value.replies,value.expired,value.fresh(now),
                    value.confirmed?(int)TimeUnit.NANOSECONDS.toMillis(value.rtt):-1,
                    value.checked?TimeUnit.NANOSECONDS.toMillis(Math.max(0,now-value.checkedAt)):-1,
                    value.confirmed?TimeUnit.NANOSECONDS.toMillis(Math.max(0,now-value.pongAt)):-1);
        }).toList();
    }
}
