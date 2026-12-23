package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import dev.eyecrasher.everywhere.relay.*;
import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import org.java_websocket.WebSocket;
import org.java_websocket.drafts.Draft_6455;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.protocols.Protocol;
import org.java_websocket.server.WebSocketServer;

/** Players without any voice node: introductions over MQTT/Nostr stand-ins, audio only over direct paths. */
public final class PublicFallbackTest {
    private static final class Sink implements VoiceClient.Listener {
        final BlockingQueue<byte[]> audio=new LinkedBlockingQueue<>();
        public void audio(VoiceClient.PeerInfo peer,long sequence,int distance,byte[] bytes,boolean end) { if(!end)audio.add(bytes); }
    }
    /** Minimal public service: forwards everything to every subscriber, exactly like an indifferent broker. */
    private static final class Board extends WebSocketServer {
        final boolean mqtt;final CountDownLatch started=new CountDownLatch(1);
        final List<byte[]> seen=new CopyOnWriteArrayList<>();final Set<WebSocket> subscribed=ConcurrentHashMap.newKeySet();
        volatile boolean corrupt;
        Board(boolean mqtt) {
            super(new InetSocketAddress("127.0.0.1",0),1,List.of(new Draft_6455(List.of(),List.of(new Protocol(mqtt?"mqtt":""),new Protocol("")))));
            this.mqtt=mqtt;setReuseAddr(true);setDaemon(true);
        }
        URI uri() { return URI.create((mqtt?"mqtt":"nostr")+"-test://127.0.0.1:"+getPort()+"/"); }
        public void onStart() { started.countDown(); }
        public void onOpen(WebSocket ws,ClientHandshake handshake) {}
        public void onClose(WebSocket ws,int code,String reason,boolean remote) { subscribed.remove(ws); }
        public void onError(WebSocket ws,Exception error) {}
        public void onMessage(WebSocket ws,String text) {
            JsonArray j=JsonParser.parseString(text).getAsJsonArray();String type=j.get(0).getAsString();
            if(type.equals("REQ"))subscribed.add(ws);
            else if(type.equals("EVENT")) {
                JsonObject event=j.get(1).getAsJsonObject();seen.add(text.getBytes(StandardCharsets.UTF_8));
                check(event.get("sig").getAsString().length()==128 && event.get("id").getAsString().length()==64,"Nostr event shape");
                JsonArray out=new JsonArray();out.add("EVENT");out.add("pe");out.add(event);subscribed.forEach(s -> s.send(out.toString()));
            }
        }
        public void onMessage(WebSocket ws,ByteBuffer data) {
            byte[] bytes=new byte[data.remaining()];data.get(bytes);
            switch(bytes[0]&0xF0) {
                case 0x10 -> ws.send(new byte[]{0x20,2,0,0});
                case 0x80 -> subscribed.add(ws);
                case 0x30 -> {
                    seen.add(bytes);byte[] out=bytes.clone();if(corrupt)out[out.length-1]^=1;
                    // Split across WebSocket frames: MQTT allows it.
                    byte[] a=Arrays.copyOf(out,9),b=Arrays.copyOfRange(out,9,out.length);subscribed.forEach(s -> { s.send(a);s.send(b); });
                }
                case 0xC0 -> ws.send(new byte[]{(byte)0xD0,0});
                default -> {}
            }
        }
        void replay() { for(byte[] old:List.copyOf(seen))subscribed.forEach(s -> s.send(old)); }
    }
    private static final class Player implements AutoCloseable {
        final UUID id;final String name;final int entity;final Sink sink=new Sink();VoiceClient client;long sequence;
        Player(String name,int entity) { this.name=name;id=Wire.offlineUuid(name);this.entity=entity; }
        Player connect(URI uri,RelayServer stun,DatagramSocket socket,URI... boards) throws Exception {
            client=TestClients.create(uri,null,new VoiceClient.Identity(id,name,id,name,"a".repeat(64),"overworld"),true,true,c -> CompletableFuture.completedFuture(false),sink,
                    List.of(new NetworkDirectory.Probe(URI.create("ws://127.0.0.1:"+stun.getPort()+"/voice"),stun.udpPort())),socket);
            if(boards.length>0)client.boardServices(List.of(boards));
            client.connect().get(8,TimeUnit.SECONDS);return this;
        }
        void sees(Player other,int shownEntity) { sees(other,shownEntity,100); }
        void sees(Player other,int shownEntity,long ticks) {
            client.nearby(Set.of(other.id),new WorldPresence.Snapshot(id,"overworld",WorldPresence.UNSEEDED,ticks,new WorldPresence.Point(entity,entity,64,0),
                    Map.of(other.id,new WorldPresence.Point(shownEntity,other.entity,64,0))));
        }
        boolean direct() { return client.peers().stream().anyMatch(VoiceClient.PeerInfo::direct); }
        public void close() { if(client!=null)client.close(); }
    }
    private static final URI NODELESS=URI.create("p2p://127.0.0.1/voice");

    public static void main(String[] args) throws Exception {
        if(args.length>0 && args[0].equals("live")) { live();return; }
        signature();policy();
        try(RelayServer stun=TestRelays.create("127.0.0.1",0,0,null)) {
            stun.start();await(() -> stun.getPort()>0,"STUN start");
            pair(stun,true);pair(stun,false);blocked(stun);strangers(stun);
        }
        withNode();
        System.out.println("Public fallback passed: MQTT, Nostr, node bridge, replay/forgery/privacy checks, no relaying, node return policy");
    }
    private static void signature() {
        var key=new MessageBoard.Schnorr(HexFormat.of().parseHex("0".repeat(63)+"3"));
        check(key.publicKey().equals("f9308a019258c31049344f85f89d5229b531c845836f99b08601f113bce036f9"),"BIP-340 public key");
        check(HexFormat.of().formatHex(key.sign(new byte[32],new byte[32])).equals("e907831f80848d1069a5371b402410364bdf1c5f8307b0084c55f1ce2dca821525f66a4a85ea8b71e482a74f382d2ce5ebeee8fdb2172f477df4900d310536c0"),"BIP-340 signature");
    }
    private static void policy() {
        long s=TimeUnit.SECONDS.toNanos(1),t=1000*s;
        NodeFallback f=new NodeFallback();f.failed("directory",false,t);check(!f.active(),"Fallback used although direct links are off");
        f=new NodeFallback();f.failed("connection",true,t);f.failed("audio",true,t);f.failed("connection",true,t);check(!f.active(),"Fallback before other nodes were tried");
        f.failed("connection",true,t);check(f.active() && !f.due(t+44*s) && f.due(t+45*s) && !f.due(t+46*s),"First node check");
        f.probed(false,t+50*s);check(f.active() && !f.due(t+139*s) && f.due(t+140*s),"Node check back-off");
        f.probed(true,t+141*s);check(!f.active(),"Return to nodes");
        // A connection that opens and freezes every time must not hide the outage.
        for(int n=0;n<3;n++) { f.connected(false,t);f.failed("connection",true,t+20*s); }
        check(f.active(),"Frozen sessions counted");
        f.reset();f.failed("connection",true,t);f.failed("connection",true,t);f.connected(false,t);f.failed("connection",true,t+90*s);check(!f.active(),"A stable session clears old failures");
        f=new NodeFallback();f.failed("directory",true,t);check(f.active(),"All node addresses unreachable");
    }
    private static Board board(boolean mqtt) throws Exception { Board b=new Board(mqtt);b.start();check(b.started.await(5,TimeUnit.SECONDS),"Board start");return b; }
    private static void pair(RelayServer stun,boolean mqtt) throws Exception {
        Board board=board(mqtt);
        try(Player a=new Player("FirstPlayer",11);Player b=new Player("OtherPlayer",22)) {
            a.connect(NODELESS,stun,new DatagramSocket(),board.uri());b.connect(NODELESS,stun,new DatagramSocket(),board.uri());
            a.sees(b,22);b.sees(a,11);
            long started=System.nanoTime();await(() -> a.direct() && b.direct(),"Nodeless direct path "+(mqtt?"MQTT":"Nostr"));
            System.out.println((mqtt?"MQTT":"Nostr")+": direct after "+TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started)+" ms");
            exchange(a,b);
            UUID session=b.client.sessionId();board.replay();board.replay();Thread.sleep(300);
            exchange(a,b);check(b.client.sessionId().equals(session) && a.client.peers().size()==1,"Replayed posts changed the session");
            // A restarted game replaces its old session.
            b.client.close();Player c=new Player("OtherPlayer",22).connect(NODELESS,stun,new DatagramSocket(),board.uri());
            try(c) { a.sees(c,22,400);c.sees(a,11,400);await(() -> a.direct() && c.direct() && a.client.peers().stream().anyMatch(p -> p.session().equals(c.client.sessionId())),"Reconnected player");exchange(a,c); }
            for(byte[] post:board.seen) {
                String text=new String(post,StandardCharsets.ISO_8859_1);
                if(!mqtt)text+=new String(Base64.getDecoder().decode(JsonParser.parseString(text).getAsJsonArray().get(1).getAsJsonObject().get("content").getAsString()),StandardCharsets.ISO_8859_1);
                for(String secret:List.of("FirstPlayer","OtherPlayer","127.0.0.1","overworld",a.id.toString(),b.id.toString(),"a".repeat(64)))check(!text.contains(secret),"Public post reveals "+secret);
            }
        } finally { board.stop(); }
    }
    /** No direct path: silence is reported honestly and nothing is relayed. */
    private static void blocked(RelayServer stun) throws Exception {
        Board board=board(true);
        class Mute extends DatagramSocket { Mute() throws SocketException {} public void send(DatagramPacket p) throws IOException { if(p.getPort()==stun.udpPort())super.send(p); } }
        try(Player a=new Player("MuteOne",1);Player b=new Player("MuteTwo",2)) {
            a.connect(NODELESS,stun,new Mute(),board.uri());b.connect(NODELESS,stun,new Mute(),board.uri());a.sees(b,2);b.sees(a,1);
            await(() -> a.client.peers().size()==1 && b.client.peers().size()==1,"Introduced");Thread.sleep(700);
            if(!a.direct()) {
                a.client.sendAudio(Set.of(b.id),0,16,new byte[]{1},false);Thread.sleep(400);
                check(b.sink.audio.isEmpty(),"Audio without a path");check(a.client.paths().get(0).route().equals("none") && a.client.networkStats().relayedVoicePackets()==0,"Route must be none");
            }
        } finally { board.stop(); }
    }
    /** Wrong entity id, stale world time or damaged posts never introduce anybody. */
    private static void strangers(RelayServer stun) throws Exception {
        Board board=board(true);
        try(Player a=new Player("Local",5);Player b=new Player("Remote",6)) {
            a.connect(NODELESS,stun,new DatagramSocket(),board.uri());b.connect(NODELESS,stun,new DatagramSocket(),board.uri());
            a.sees(b,6);b.sees(a,99);Thread.sleep(2500);check(a.client.peers().isEmpty() && b.client.peers().isEmpty(),"Different entity id");
            b.sees(a,5,100_000);Thread.sleep(2500);check(a.client.peers().isEmpty() && b.client.peers().isEmpty(),"Different world time");
            board.corrupt=true;b.sees(a,5);Thread.sleep(2500);check(a.client.peers().isEmpty() && b.client.peers().isEmpty(),"Damaged post");
            board.corrupt=false;await(() -> a.direct() && b.direct(),"Recovery after bad posts",22);exchange(a,b);
        } finally { board.stop(); }
    }
    /** One player still reaches a node, the other does not. */
    private static void withNode() throws Exception {
        Board first=board(true),second=board(false);
        try(RelayServer relay=TestRelays.create("127.0.0.1",0,0,null)) {
            TestRelays.boards(relay,List.of(first.uri(),second.uri()));relay.start();await(() -> relay.getPort()>0,"Relay start");
            await(() -> relay.health().get("publicServices").getAsInt()==2,"Node reaches the services");
            URI node=URI.create("ws://127.0.0.1:"+relay.getPort()+"/voice");
            try(Player a=new Player("NodePlayer",31);Player b=new Player("CutOff",32);Player c=new Player("NodeTwo",33)) {
                a.connect(node,relay,new DatagramSocket());b.connect(NODELESS,relay,new DatagramSocket(),first.uri(),second.uri());
                a.sees(b,32);b.sees(a,31);await(() -> a.direct() && b.direct(),"Node player meets cut-off player");exchange(a,b);
                check(relay.health().get("relayedUdpVoicePackets").getAsLong()+relay.health().get("relayedWssVoicePackets").getAsLong()==0,"Audio reached the node");
                // Two node players never use the public services at all.
                int before=first.seen.size()+second.seen.size();b.client.close();Thread.sleep(200);before=first.seen.size()+second.seen.size();
                c.connect(node,relay,new DatagramSocket());a.sees(c,33);c.sees(a,31);await(() -> a.direct() && c.direct(),"Ordinary node pair");exchange(a,c);
                Thread.sleep(1500);check(first.seen.size()+second.seen.size()-before<=2,"Ordinary players posted publicly: "+(first.seen.size()+second.seen.size()-before));
            }
        } finally { first.stop();second.stop(); }
    }
    /** Manual: the real public services and real STUN, one service at a time. */
    private static void live() throws Exception {
        for(URI service:MessageBoard.PUBLIC) {
            Player a=new Player("LiveOne",(int)(Wire.RANDOM.nextInt()&0xffffff)),b=new Player("LiveTwo",(int)(Wire.RANDOM.nextInt()&0xffffff));
            for(Player p:List.of(a,b)) {
                p.client=new VoiceClient(VoiceClient.NODELESS,null,new VoiceClient.Identity(p.id,p.name,p.id,p.name,"b".repeat(64),"overworld"),true,true,c -> CompletableFuture.completedFuture(false),p.sink,
                        List.of(),new DatagramSocket(),null,true,new ConnectionTrace(),TestClients.TRANSPORT_ONLY);
                p.client.boardServices(List.of(service));p.client.connect().get(10,TimeUnit.SECONDS);
            }
            long started=System.nanoTime();a.sees(b,b.entity);b.sees(a,a.entity);
            try { await(() -> a.direct() && b.direct(),"direct",25);exchange(a,b);System.out.println(service+" OK "+TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started)+" ms "+a.client.paths().get(0).route()+" stun="+a.client.diagnostics()); }
            catch(AssertionError failed) { System.out.println(service+" FAILED "+failed.getMessage()+" ready="+a.client.publicServiceReady()+"/"+b.client.publicServiceReady()+" peers="+a.client.peers().size()+"/"+b.client.peers().size()+" "+a.client.diagnostics()); }
            a.close();b.close();
        }
    }
    private static void exchange(Player a,Player b) throws Exception {
        for(Player[] way:new Player[][]{{a,b},{b,a}}) {
            byte[] sample=Wire.random(60);way[1].sink.audio.clear();way[0].client.sendAudio(Set.of(way[1].id),way[0].sequence++,16,sample,false);
            byte[] got=way[1].sink.audio.poll(3,TimeUnit.SECONDS);check(Arrays.equals(sample,got),"Audio "+way[0].name+" to "+way[1].name);
        }
    }
    private static void await(BooleanSupplier ready,String what) throws Exception { await(ready,what,12); }
    private static void await(BooleanSupplier ready,String what,int seconds) throws Exception {
        long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(seconds);
        while(!ready.getAsBoolean()) { if(System.nanoTime()>until)throw new AssertionError("Timed out: "+what);Thread.sleep(20); }
    }
    private static void check(boolean ok,String what) { if(!ok)throw new AssertionError(what); }
}
