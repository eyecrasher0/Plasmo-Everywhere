package dev.eyecrasher.everywhere.core;

import java.net.*;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static dev.eyecrasher.everywhere.core.ProtocolTest.check;

/** Real pair crypto over a deterministic NAT model, plus route failure/recovery boundaries. */
final class TraversalRecoveryTest {
    private record Packet(InetSocketAddress source,InetSocketAddress target,Wire.Frame frame) {}
    private static final class Side {
        final DirectPath path=new DirectPath();final PeerCrypto crypto;final InetSocketAddress external;
        final Set<InetSocketAddress> contacts=new HashSet<>();
        Side(PeerCrypto crypto,InetSocketAddress external){this.crypto=crypto;this.external=external;}
        void send(InetSocketAddress target,Wire.Frame frame,List<Packet> packets) {
            contacts.add(target);packets.add(new Packet(external,target,frame));
        }
        void probe(long now,List<Packet> packets) {
            var probe=path.probe(now,() -> true);
            if(probe!=null)send(probe.target(),crypto.seal(Wire.PING,probe.nonce()),packets);
        }
        void receive(Packet packet,long now,List<Packet> packets) {
            if(!packet.target.equals(external) || !contacts.contains(packet.source) || !path.permits(packet.source))return;
            byte[] plain=crypto.open(packet.frame);if(plain==null)return;
            if(packet.frame.kind()==Wire.PING) {
                path.authenticatedPing(packet.source,now);send(packet.source,crypto.seal(Wire.PONG,plain),packets);
            } else if(packet.frame.kind()==Wire.PONG)path.pong(plain,packet.source,now);
        }
    }
    static void verify() throws Exception {
        sequentialRouters();
        predictionScope();asymmetricNat();predictionConsentAndBudget();reachability();
        System.out.println("Traversal recovery: encrypted endpoint-dependent NAT model, predicted-port consent/bounds, shared routing cooldown and automatic retry passed");
    }
    private static void predictionScope() throws Exception {
        var observed=List.of(endpoint("8.8.8.8",8333),endpoint("8.8.8.8",8336),endpoint("8.8.8.8",8339),endpoint("8.8.8.8",8340));
        var predicted=PortPrediction.candidates(observed);
        check(predicted.size()<=16 && predicted.contains(endpoint("8.8.8.8",8341)),"Adjacent sequential NAT allocation included");
        check(predicted.stream().allMatch(e -> e.getAddress().equals(observed.getFirst().getAddress()) && e.getPort()>=1024
                && !observed.contains(e)),"Prediction remains on the validated public peer address and skips announced/reserved ports");
        for(var endpoints:List.of(List.of(endpoint("8.8.8.8",45000)),
                List.of(endpoint("8.8.8.8",10000),endpoint("8.8.8.8",30000)),
                List.of(endpoint("192.168.1.2",8333),endpoint("192.168.1.2",8334)),
                List.of(endpoint("2606:4700:4700::1111",8333),endpoint("2606:4700:4700::1111",8334))))
            check(PortPrediction.candidates(endpoints).isEmpty(),"No blind/random/private/IPv6 port prediction");
        for(int base:new int[]{1,1022,65534}) {
            var ports=PortPrediction.candidates(List.of(endpoint("8.8.8.8",base),endpoint("8.8.8.8",base+1)));
            check(ports.size()<=16 && ports.stream().allMatch(e -> e.getPort()>=1024 && e.getPort()<=65535),"Prediction port bounds");
        }
    }
    private static void asymmetricNat() throws Exception {
        UUID a=UUID.randomUUID(),b=UUID.randomUUID();var ka=PeerCrypto.keyPair();var kb=PeerCrypto.keyPair();
        Side owner=new Side(new PeerCrypto(ka,a,b,kb.getPublic().getEncoded()),endpoint("8.8.8.8",8341));
        Side friend=new Side(new PeerCrypto(kb,b,a,ka.getPublic().getEncoded()),endpoint("1.1.1.1",4319));
        long start=TimeUnit.SECONDS.toNanos(100),now=start;
        owner.path.candidates(List.of(friend.external),now);
        friend.path.candidates(List.of(endpoint("8.8.8.8",8333),endpoint("8.8.8.8",8336),endpoint("8.8.8.8",8339),endpoint("8.8.8.8",8340)),now);
        List<Packet> packets=new ArrayList<>();
        for(;now<start+millis(6000);now+=millis(20)) {
            owner.probe(now,packets);friend.probe(now,packets);
            var delivery=List.copyOf(packets);packets.clear();
            for(var packet:delivery){owner.receive(packet,now,packets);friend.receive(packet,now,packets);}
            if(now<start+millis(800))check(owner.path.selected(now)==null && friend.path.selected(now)==null,"Observed-only ports cannot cross this NAT pair");
        }
        check(friend.external.equals(owner.path.selected(now)) && owner.external.equals(friend.path.selected(now)),"Both peers obtain authenticated direct UDP without a relay");
        check(friend.path.diagnostics(now).predictedReplies()>0,"Successful route came from the predicted external port");
        long before=friend.path.diagnostics(now).predictedChecks();
        for(int i=0;i<50;i++){friend.probe(now,packets);owner.probe(now,packets);var delivery=List.copyOf(packets);packets.clear();
            for(var packet:delivery){owner.receive(packet,now,packets);friend.receive(packet,now,packets);}now+=millis(20);}
        check(friend.path.diagnostics(now).predictedChecks()==before,"Prediction stops when direct UDP works");
    }
    private static void predictionConsentAndBudget() throws Exception {
        DirectPath path=new DirectPath();long now=TimeUnit.SECONDS.toNanos(100),start=now;
        path.candidates(List.of(endpoint("8.8.8.8",8339),endpoint("8.8.8.8",8340)),now);
        DirectPath.Probe predicted=null;
        for(;now<start+millis(12000);now+=millis(20)) {
            var probe=path.probe(now,() -> true);if(probe!=null && probe.predicted() && predicted==null)predicted=probe;
        }
        check(path.diagnostics(now).predictedChecks()==32 && path.count()==2,"Exactly one bounded prediction burst, no candidate-map expansion");
        check(path.selected(now)==null,"Checks alone never grant voice consent");
        check(predicted!=null,"Prediction was attempted after normal checks");
        path.pong(predicted.nonce(),predicted.target(),now);
        check(path.selected(now)==null,"Expired predicted nonce rejected");
        long before=path.checks();
        for(int i=0;i<500;i++)path.probe(now+i,() -> false);
        check(path.checks()==before,"Global budget also gates prediction");
        path.networkChanged(now);
        DirectPath.Probe fresh=null;
        for(long end=now+millis(2500);now<end;now+=millis(20)) {
            var probe=path.probe(now,() -> true);if(probe!=null && probe.predicted()){fresh=probe;break;}
        }
        check(fresh!=null,"Network change restarts bounded traversal without reconnecting identity");
        path.pong(fresh.nonce(),endpoint("9.9.9.9",fresh.target().getPort()),now+1);
        check(path.selected(now+1)==null,"Predicted nonce cannot authorize a new IP");
        path.pong(fresh.nonce(),fresh.target(),now+millis(20));
        check(fresh.target().equals(path.selected(now+millis(21))),"Fresh exact predicted response independently confirms route");
        path.networkChanged(now+millis(22));
        check(fresh.target().equals(path.selected(now+millis(23))),"Network refresh preserves a still-confirmed route");
    }
    private static void reachability() throws Exception {
        var v6=endpoint("2606:4700:4700::1111",30000);var v6other=endpoint("2001:4860:4860::8888",31000);
        var v4=endpoint("8.8.8.8",30000);var v4other=endpoint("1.1.1.1",30000);
        long now=TimeUnit.SECONDS.toNanos(100);NetworkReachability reach=new NetworkReachability();
        reach.failed(v6,new SocketException("Network is unreachable"),now);
        check(!reach.permits(v6other,now+1) && reach.permits(v4,now+1),"Unavailable IPv6 shared between transports, IPv4 unaffected");
        check(reach.permits(v6,now+TimeUnit.SECONDS.toNanos(11)),"IPv6 automatically retried");
        reach.failed(v4,new NoRouteToHostException(),now);
        check(!reach.permits(endpoint("8.8.8.8",30001),now+1) && reach.permits(v4other,now+1),"No-route failure is destination scoped");
        check(reach.permits(v4,now+TimeUnit.SECONDS.toNanos(6)),"Destination retry after cooldown");
        reach.failed(v4other,new SocketTimeoutException(),now);
        check(reach.permits(v4other,now+1),"Timeout never disables family or destination");
        reach.changed();check(reach.permits(v6,now) && reach.permits(v4,now),"Network change immediately resets cooldown");
        reach.failed(v6,new IOException(new SocketException("Address family not supported")),now);
        reach.succeeded(v6other);check(reach.permits(v6,now+1),"Authenticated/reachable IPv6 resets family failure early");
        DirectPath path=new DirectPath();path.candidates(List.of(v6,v4),now);
        reach.failed(v6,new SocketException("Network is unreachable"),now);
        var probe=path.probe(now,() -> true,e -> reach.permits(e,now));
        check(probe!=null && probe.target().equals(v4),"Unreachable candidate does not spend the UDP check slot");
    }
    private static InetSocketAddress endpoint(String ip,int port) throws Exception { return new InetSocketAddress(InetAddress.getByName(ip),port); }
    private static long millis(long n){return TimeUnit.MILLISECONDS.toNanos(n);}
    /** Both routers drop unknown senders and give every new destination their next port, some of them taken by other devices. */
    private static void sequentialRouters() throws Exception {
        for(int seed=0;seed<400;seed++) {
            java.util.Random random=new java.util.Random(seed);
            java.net.InetAddress[] ip={java.net.InetAddress.getByName("8.8.1.1"),java.net.InetAddress.getByName("8.8.2.1")};
            int[] next={40000+random.nextInt(500),50000+random.nextInt(500)},contacts={0,0};
            var maps=List.of(new HashMap<java.net.InetSocketAddress,Integer>(),new HashMap<java.net.InetSocketAddress,Integer>());
            DirectPath[] paths={new DirectPath(),new DirectPath()};long start=1_000_000_000L;
            for(int side=0;side<2;side++) {
                var seen=new ArrayList<java.net.InetSocketAddress>();for(int n=0;n<3;n++)seen.add(new java.net.InetSocketAddress(ip[side],next[side]++));
                paths[1-side].candidates(seen,start);
            }
            int late=random.nextInt(20);boolean met=false;
            for(int tick=0;tick<120 && !met;tick++)for(int side=0;side<2;side++) {
                if(side==1 && tick<late)continue;
                int own=side;paths[side].ownSequence(contacts[side]+1,side==0);
                var probe=paths[side].probe(start+tick*50_000_000L,() -> true);if(probe==null)continue;
                var map=maps.get(side);
                if(!map.containsKey(probe.target())) {
                    contacts[own]++;if(random.nextInt(16)==0)next[own]++;
                    map.put(probe.target(),next[own]++);
                }
                var source=new java.net.InetSocketAddress(ip[side],map.get(probe.target()));
                Integer opened=maps.get(1-side).get(source);
                met=opened!=null && probe.target().getPort()==opened;
            }
            if(!met && ++sequentialMisses>12)throw new AssertionError("Sequential routers missed each other too often");
        }
    }
    private static int sequentialMisses;
}
