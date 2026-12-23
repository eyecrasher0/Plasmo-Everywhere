package dev.eyecrasher.everywhere.relay;

import dev.eyecrasher.everywhere.core.*;
import java.net.URI;
import java.util.*;
import java.util.concurrent.*;

/** Actual sockets and ordinary identity policy; no log may contain the synthetic private payload. */
public final class NetworkDiagnosticsTest {
    private static final class Sink implements VoiceClient.Listener {
        final BlockingQueue<byte[]> audio=new LinkedBlockingQueue<>();
        public void audio(VoiceClient.PeerInfo peer,long seq,int distance,byte[] bytes,boolean end){if(!end)audio.add(bytes);}
    }
    public static void main(String[] args) throws Exception {
        String nameA="TraceActor",nameB="TraceFriend";UUID a=Wire.offlineUuid(nameA),b=Wire.offlineUuid(nameB);
        String room="d".repeat(64);ConnectionTrace ta=new ConnectionTrace(),tb=new ConnectionTrace();ta.startAttempt();tb.startAttempt();
        try(RelayServer relay=new RelayServer("127.0.0.1",0,0,null)) {
            relay.start();await(() -> relay.getPort()>0);
            URI uri=URI.create("ws://127.0.0.1:"+relay.getPort()+"/voice");Sink sa=new Sink(),sb=new Sink();
            VoiceClient ca=new VoiceClient(uri,null,new VoiceClient.Identity(a,nameA,a,nameA,room,"minecraft:overworld"),false,false,
                    hash -> CompletableFuture.completedFuture(false),sa,List.of(),null,ta);
            VoiceClient cb=new VoiceClient(uri,null,new VoiceClient.Identity(b,nameB,b,nameB,room,"minecraft:overworld"),false,false,
                    hash -> CompletableFuture.completedFuture(false),sb,List.of(),null,tb);
            try(ca;cb) {
                ca.connect().get(5,TimeUnit.SECONDS);cb.connect().get(5,TimeUnit.SECONDS);ca.nearby(Set.of(b));cb.nearby(Set.of(a));
                await(() -> ca.peers().size()==1 && cb.peers().size()==1);
                byte[] payload="private-audio-not-for-logs".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                ca.sendAudio(Set.of(b),0,16,payload,false);cb.sendAudio(Set.of(a),0,16,payload,false);
                require(Arrays.equals(payload,sa.audio.poll(3,TimeUnit.SECONDS)) && Arrays.equals(payload,sb.audio.poll(3,TimeUnit.SECONDS)),"Logging broke audio");
                await(() -> ta.snapshot().stream().anyMatch(e -> e.stage().equals("PATH_CHANGE")));
            }
            for(ConnectionTrace trace:List.of(ta,tb)) {
                var events=trace.snapshot();
                require(events.stream().anyMatch(e -> e.stage().equals("NETWORK_RUNTIME")),"Missing runtime/family context");
                require(events.stream().anyMatch(e -> e.stage().equals("PEER_CANDIDATE")),"Missing candidate negotiation");
                var summary=events.stream().filter(e -> e.stage().equals("NETWORK_SNAPSHOT")).reduce((first,last) -> last).orElseThrow();
                require(((Number)summary.details().get("relay")).longValue()==1,"Final outgoing counter missing without manual report");
                require(((Number)summary.details().get("audio_received")).longValue()==1,"Final incoming counter missing without manual report");
                String output=Wire.GSON.toJson(events);
                for(String privateText:List.of("private-audio-not-for-logs",nameA,nameB,a.toString(),b.toString(),"127.0.0.1",room))
                    require(!output.contains(privateText),"Private data escaped into automatic log");
            }
        }
        System.out.println("Detailed automatic logs: runtime, candidates, live route, bidirectional counters and final snapshot; no payload/identity/address leakage passed");
    }
    private static void await(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5);
        while(!condition.getAsBoolean()){if(System.nanoTime()>deadline)throw new AssertionError("Network test deadline");Thread.sleep(10);}
    }
    private static void require(boolean value,String label){if(!value)throw new AssertionError(label);}
}
