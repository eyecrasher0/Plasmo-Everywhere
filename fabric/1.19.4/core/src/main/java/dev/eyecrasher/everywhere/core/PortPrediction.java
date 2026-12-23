package dev.eyecrasher.everywhere.core;

import java.net.*;
import java.util.*;

/** Small deterministic extension of multiple observed mappings; never an address/port scan. */
final class PortPrediction {
    static List<InetSocketAddress> candidates(Collection<InetSocketAddress> observed) {
        Map<InetAddress,SortedSet<Integer>> groups=groups(observed);
        Set<InetSocketAddress> result=new LinkedHashSet<>();
        for(var entry:groups.entrySet()) {
            var ports=entry.getValue();
            if(!sequential(ports))continue;
            int step=step(ports);
            for(int n=1;n<=8 && result.size()<16;n++) {
                add(result,entry.getKey(),ports.last()+n,ports);
                add(result,entry.getKey(),ports.last()+n*step,ports);
                if(n<=4)add(result,entry.getKey(),ports.first()-n,ports);
                if(n<=2)add(result,entry.getKey(),ports.first()-n*step,ports);
            }
        }
        return List.copyOf(result);
    }
    /** A router that hands out the next port for every new destination. */
    record Sequence(InetAddress address,int last,int step) {
        InetSocketAddress at(int index) {
            int port=last+index*step;
            return index<1 || index>MAX_INDEX || port>65535?null:new InetSocketAddress(address,port);
        }
    }
    static final int MAX_INDEX=256;
    static Sequence sequence(Collection<InetSocketAddress> observed) {
        for(var entry:groups(observed).entrySet())if(sequential(entry.getValue()))
            return new Sequence(entry.getKey(),entry.getValue().last(),step(entry.getValue()));
        return null;
    }
    private static Map<InetAddress,SortedSet<Integer>> groups(Collection<InetSocketAddress> observed) {
        Map<InetAddress,SortedSet<Integer>> groups=new LinkedHashMap<>();
        for(var endpoint:observed)if(endpoint.getAddress() instanceof Inet4Address && Endpoints.isPublic(endpoint.getAddress()))
            groups.computeIfAbsent(endpoint.getAddress(),ignored -> new TreeSet<>()).add(endpoint.getPort());
        return groups;
    }
    static boolean sequential(SortedSet<Integer> ports) { return ports.size()>=2 && ports.last()-ports.first()<=256; }
    private static int step(SortedSet<Integer> ports) {
        int step=0,previous=ports.first();
        for(int port:ports) { step=gcd(step,port-previous);previous=port; }
        return Math.max(1,Math.min(16,step));
    }
    private static void add(Set<InetSocketAddress> result,InetAddress ip,int port,Set<Integer> observed) {
        if(result.size()<16 && port>=1024 && port<=65535 && !observed.contains(port))result.add(new InetSocketAddress(ip,port));
    }
    private static int gcd(int a,int b) { while(b!=0){int c=a%b;a=b;b=c;}return a; }
    private PortPrediction() {}
}
