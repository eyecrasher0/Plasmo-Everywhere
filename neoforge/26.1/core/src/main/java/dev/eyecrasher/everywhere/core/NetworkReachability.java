package dev.eyecrasher.everywhere.core;

import java.net.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Short-lived local routing failures shared by direct UDP and TCP checks. */
final class NetworkReachability {
    record Diagnostics(boolean ipv6Paused,int pausedDestinations) {}
    private final Map<InetAddress,Long> destinations=new LinkedHashMap<>();
    private long ipv6Until;
    synchronized boolean permits(InetSocketAddress target,long now) {
        if(target==null || target.isUnresolved())return false;
        if(target.getAddress() instanceof Inet6Address && ipv6Until>now)return false;
        Long until=destinations.get(target.getAddress());
        return until==null || now>=until;
    }
    synchronized void failed(InetSocketAddress target,Throwable error,long now) {
        if(target==null || target.isUnresolved())return;
        String reason=NetworkDetail.socketReason(error);
        if((reason.equals("NETWORK_UNREACHABLE") || reason.equals("ADDRESS_FAMILY_UNSUPPORTED"))
                && target.getAddress() instanceof Inet6Address) {
            ipv6Until=now+TimeUnit.SECONDS.toNanos(10);
        } else if(Set.of("NETWORK_UNREACHABLE","HOST_UNREACHABLE","ADDRESS_NOT_AVAILABLE").contains(reason)) {
            if(destinations.size()>=128 && !destinations.containsKey(target.getAddress()))
                destinations.remove(destinations.keySet().iterator().next());
            destinations.put(target.getAddress(),now+TimeUnit.SECONDS.toNanos(5));
        }
        // Refused ports, timeouts and authentication failures say nothing about a family.
    }
    synchronized void succeeded(InetSocketAddress target) {
        if(target==null)return;
        destinations.remove(target.getAddress());
        if(target.getAddress() instanceof Inet6Address)ipv6Until=0;
    }
    synchronized void changed() { ipv6Until=0;destinations.clear(); }
    synchronized Diagnostics diagnostics(long now) {
        return new Diagnostics(ipv6Until>now,(int)destinations.values().stream().filter(until -> until>now).count());
    }
}
