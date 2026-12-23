package dev.eyecrasher.everywhere.core;

import java.net.URI;
import java.util.List;
import java.util.concurrent.*;

/** Decides when every voice node counts as unreachable, and quietly looks for them again afterwards. */
public final class NodeFallback {
    private static final long FIRST=TimeUnit.SECONDS.toNanos(45),LONGEST=TimeUnit.MINUTES.toNanos(10),STABLE=TimeUnit.SECONDS.toNanos(60);
    private static final int LIMIT=3;
    private int failures;
    private long interval=FIRST,nextProbe,connectedAt;
    private boolean active,probing,nodeConnected;

    /** True: connect without a node. */
    public synchronized boolean active() { return active; }
    /** The player asked for a fresh attempt, or a node answered again. */
    public synchronized void reset() { active=false;failures=0; }
    public void connected(boolean nodeless) { connected(nodeless,System.nanoTime()); }
    synchronized void connected(boolean nodeless,long now) { nodeConnected=!nodeless;connectedAt=now; }
    /** The directory lookup already tried every node address, with and without the TLS workaround. */
    public void failed(String reason,boolean directAllowed) { failed(reason,directAllowed,System.nanoTime()); }
    synchronized void failed(String reason,boolean directAllowed,long now) {
        // Some networks let a node connection open and freeze it seconds later: such sessions still count as failures.
        if(nodeConnected && now-connectedAt>=STABLE) { failures=0;interval=FIRST; }
        nodeConnected=false;
        if(active)return;
        switch(reason) {
            case "directory" -> failures=LIMIT;
            case "connection","setup","capacity" -> failures++;
            default -> { return; }
        }
        if(directAllowed && failures>=LIMIT) { active=true;nextProbe=now+interval; }
    }
    synchronized boolean due(long now) {
        if(!active || probing || now-nextProbe<0)return false;
        probing=true;return true;
    }
    synchronized void probed(boolean answered,long now) {
        probing=false;interval=Math.min(LONGEST,interval*2);nextProbe=now+interval;
        if(answered) { active=false;failures=0; }
    }
    /** Called often from the game thread; the actual check runs elsewhere. available runs on that other thread. */
    public void probe(List<URI> directories,String room,Runnable available) {
        if(directories.isEmpty() || !due(System.nanoTime()))return;
        Thread thread=new Thread(() -> {
            boolean answered=false;
            try {
                CompletableFuture<NetworkDirectory.Route> lookup=NetworkDirectory.lookup(directories,room);
                try { lookup.get(25,TimeUnit.SECONDS);answered=true; } finally { if(!lookup.isDone())lookup.cancel(true); }
            } catch(Exception unavailable) { /* Still blocked: keep the direct-only mode. */ }
            probed(answered,System.nanoTime());
            if(answered)available.run();
        },"everywhere-node-check");
        thread.setDaemon(true);thread.start();
    }
}
