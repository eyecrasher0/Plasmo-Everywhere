package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.TimeUnit;
import javax.crypto.*;
import javax.crypto.spec.*;

/**
 * Introduces two players who stand near each other when at least one of them cannot reach a voice node.
 *
 * Both sides derive the same topic and key from what only players in that world see: each other's UUID and
 * entity id. The first message carries the voice key, account proof and world evidence. Network addresses are
 * sent later, encrypted for that one voice key, after the identity was accepted. Nothing here is a relay:
 * voice still needs a direct path.
 */
final class Rendezvous {
    interface Host {
        /** Sends one opaque post through every service that is available now. */
        void post(String topic,byte[] data);
        void topics(Set<String> topics);
        /** Same shape as the node's "identity" message. */
        void identity(JsonObject message);
        /** True once the identity check allowed this session. */
        boolean allowed(UUID session);
        boolean direct(UUID session);
        /** The node already introduced this player. */
        boolean known(UUID player);
        void changed();
    }
    private static final long SECOND=TimeUnit.SECONDS.toNanos(1);
    private static final byte HELLO=1,OFFER=2;
    private static final int MAX_REMOTES=24;
    private static final class Pair {
        final UUID player;final int own,other;final String topic;final byte[] key;
        long nextHello,helloCount;Remote remote;final RateLimit incoming=new RateLimit(2,12);
        Pair(UUID player,int own,int other,String topic,byte[] key) { this.player=player;this.own=own;this.other=other;this.topic=topic;this.key=key; }
    }
    private static final class Remote {
        final UUID session;final String name,key;final JsonObject hello;final byte[] send,receive;
        long counter,offer=-1,seen,nextOffer,ticks;String sentOffer="";
        JsonArray candidates=new JsonArray(),tcp=new JsonArray();boolean transports,greeted;
        Remote(UUID session,String name,String key,JsonObject hello,byte[] send,byte[] receive) {
            this.session=session;this.name=name;this.key=key;this.hello=hello;this.send=send;this.receive=receive;
        }
    }
    private final Host host;
    private final KeyPair keys;
    private final UUID session;
    private final VoiceClient.Identity identity;
    private final JsonObject proof;
    private final Map<UUID,Pair> pairs=new HashMap<>();
    private final RateLimit outgoing=new RateLimit(4,24);
    private WorldPresence.Snapshot presence;
    private JsonArray candidates=new JsonArray(),tcp=new JsonArray();
    private Set<String> announced=Set.of();
    private long counter;
    // Host calls take the voice client's lock, which itself calls us: run them only after releasing ours.
    private final List<Runnable> outbox=new ArrayList<>();

    Rendezvous(Host host,KeyPair keys,UUID session,VoiceClient.Identity identity,JsonObject proof) {
        this.host=host;this.keys=keys;this.session=session;this.identity=identity;this.proof=proof;
    }
    synchronized void presence(WorldPresence.Snapshot next) { presence=next; }
    synchronized void candidates(JsonArray udp,JsonArray tcpEndpoints) { candidates=udp.deepCopy();tcp=tcpEndpoints.deepCopy(); }

    /** initiate: we have no node, so we speak first. Otherwise only answer somebody who does. */
    void tick(long now,boolean initiate) {
        List<Runnable> actions;
        synchronized(this) { update(now,initiate);actions=List.copyOf(outbox);outbox.clear(); }
        actions.forEach(Runnable::run);
    }
    private void update(long now,boolean initiate) {
        WorldPresence.Snapshot current=presence;
        boolean lost=false;
        for(var i=pairs.values().iterator();i.hasNext();) {
            Pair pair=i.next();WorldPresence.Point point=current==null?null:current.nearby().get(pair.player);
            boolean keep=point!=null && point.entity()==pair.other && current.self().entity()==pair.own;
            if(!keep || host.known(pair.player)) { lost|=pair.remote!=null;i.remove(); }
            else if(pair.remote!=null && now-pair.remote.seen>100*SECOND && !host.direct(pair.remote.session)) { pair.remote=null;pair.nextHello=now;pair.helloCount=0;lost=true; }
        }
        if(current!=null)current.nearby().forEach((player,point) -> {
            if(!pairs.containsKey(player) && !host.known(player))pairs.put(player,pair(current,player,point,now));
        });
        Set<String> topics=new HashSet<>();pairs.values().forEach(pair -> topics.add(pair.topic));
        if(!topics.equals(announced)) { Set<String> next=Set.copyOf(topics);announced=next;outbox.add(() -> host.topics(next)); }
        if(lost)outbox.add(host::changed);
        if(current==null)return;
        for(Pair pair:pairs.values()) {
            Remote remote=pair.remote;boolean direct=remote!=null && host.direct(remote.session);
            if((initiate || remote!=null) && now>=pair.nextHello && outgoing.take()) {
                post(pair,HELLO,hello(current,pair));
                // Quick at first, then rare: most players nearby do not have the mod at all.
                long wait=direct?40:pair.helloCount<4?2:pair.helloCount<10?6:20;
                pair.helloCount++;pair.nextHello=now+wait*SECOND+Math.floorMod(Wire.RANDOM.nextLong(),SECOND/2);
            }
            if(remote!=null && host.allowed(remote.session)) {
                if(!remote.greeted) { remote.greeted=true;outbox.add(host::changed); }
                String offer=candidates.toString()+tcp;
                if((!offer.equals(remote.sentOffer) || now>=remote.nextOffer) && outgoing.take()) {
                    remote.sentOffer=offer;remote.nextOffer=now+(direct?40:5)*SECOND;post(pair,OFFER,offer(remote));
                }
            }
        }
    }
    private Pair pair(WorldPresence.Snapshot own,UUID player,WorldPresence.Point point,long now) {
        boolean first=own.player().compareTo(player)<0;
        String text="everywhere/rendezvous/v1/"+own.dimension()+"/"+(first?own.player()+"/"+own.self().entity()+"/"+player+"/"+point.entity()
                :player+"/"+point.entity()+"/"+own.player()+"/"+own.self().entity());
        byte[] secret=MessageBoard.sha256(text.getBytes(StandardCharsets.UTF_8));
        Pair pair=new Pair(player,own.self().entity(),point.entity(),
                HexFormat.of().formatHex(Arrays.copyOf(hmac(secret,"topic"),16)),hmac(secret,"seal"));
        pair.nextHello=now;return pair;
    }
    private JsonObject hello(WorldPresence.Snapshot current,Pair pair) {
        JsonObject j=new JsonObject();j.addProperty("session",session.toString());j.addProperty("player",identity.player().toString());
        j.addProperty("name",identity.name());j.addProperty("room",identity.room());j.addProperty("key",Wire.base64(keys.getPublic().getEncoded()));
        if(proof!=null)j.add("proof",proof);
        // Evidence about this pair only; other players nearby are never mentioned.
        j.add("presence",WorldPresence.write(new WorldPresence.Snapshot(current.player(),current.dimension(),current.world(),current.ticks(),
                current.self(),Map.of(pair.player,current.nearby().get(pair.player)))));
        j.addProperty("n",++counter);return j;
    }
    private JsonObject offer(Remote remote) {
        JsonObject inner=new JsonObject();inner.add("candidates",candidates);inner.add("tcp",tcp);inner.addProperty("transports",1);
        JsonObject j=new JsonObject();long n=++counter;j.addProperty("from",session.toString());j.addProperty("to",remote.session.toString());j.addProperty("n",n);
        j.addProperty("box",Wire.base64(crypt(Cipher.ENCRYPT_MODE,remote.send,aad(session,remote.session,n),inner.toString().getBytes(StandardCharsets.UTF_8))));
        return j;
    }
    private void post(Pair pair,byte type,JsonObject message) {
        byte[] plain=message.toString().getBytes(StandardCharsets.UTF_8),body=ByteBuffer.allocate(plain.length+1).put(type).put(plain).array();
        byte[] sealed=crypt(Cipher.ENCRYPT_MODE,pair.key,pair.topic.getBytes(StandardCharsets.US_ASCII),body);
        if(sealed.length<=MessageBoard.MAX_POST)outbox.add(() -> host.post(pair.topic,sealed));
    }
    /** Untrusted input from a public service. */
    void receive(String topic,byte[] data) {
        JsonObject introduce=null;boolean updated=false;
        synchronized(this) {
            Pair pair=null;for(Pair item:pairs.values())if(item.topic.equals(topic)) { pair=item;break; }
            if(pair==null || presence==null)return;
            byte[] body=crypt(Cipher.DECRYPT_MODE,pair.key,topic.getBytes(StandardCharsets.US_ASCII),data);
            if(body==null || body.length<2)return;
            try {
                JsonObject j=JsonParser.parseString(new String(body,1,body.length-1,StandardCharsets.UTF_8)).getAsJsonObject();
                if(session.toString().equals(string(j,body[0]==HELLO?"session":"from")))return; // Our own post came back.
                if(!pair.incoming.take())return;
                if(body[0]==HELLO)introduce=acceptHello(pair,j);else if(body[0]==OFFER)updated=acceptOffer(pair,j);
            } catch(RuntimeException invalid) { return; }
        }
        // Outside our lock: the host has its own.
        if(introduce!=null)host.identity(introduce);
        if(introduce!=null || updated)host.changed();
    }
    private JsonObject acceptHello(Pair pair,JsonObject j) {
        long now=System.nanoTime(),n=j.get("n").getAsLong();
        UUID other=Wire.id(j,"session"),player=Wire.id(j,"player");
        String name=Wire.string(j,"name",16),room=Wire.string(j,"room",64),key=Wire.string(j,"key",128);
        if(!player.equals(pair.player) || !name.matches("[A-Za-z0-9_]{1,16}") || !room.matches("[a-f0-9]{64}"))throw new IllegalArgumentException("Introduction");
        Remote current=pair.remote;
        if(current!=null && current.session.equals(other)) {
            if(!current.key.equals(key) || n<=current.counter)return null;
            current.counter=n;current.seen=now;return null;
        }
        // An introduction must describe this very moment in the same world, so an old recorded post is useless.
        WorldPresence.Snapshot claimed=WorldPresence.read(j.getAsJsonObject("presence"));
        if(!claimed.player().equals(player) || !WorldPresence.matches(presence,claimed) || current!=null && claimed.ticks()<=current.ticks)return null;
        if(pairs.values().stream().filter(p -> p.remote!=null).count()>=MAX_REMOTES)return null;
        byte[][] derived=derive(key,other);
        Remote remote=new Remote(other,name,key,j,derived[0],derived[1]);remote.counter=n;remote.seen=now;remote.ticks=claimed.ticks();
        pair.remote=remote;pair.nextHello=now;pair.helloCount=0;
        JsonObject message=Wire.message("identity");message.addProperty("session",other.toString());message.addProperty("player",player.toString());
        message.addProperty("name",name);message.addProperty("room",room);message.addProperty("key",key);
        // A stranger's claim of being verified is never accepted; only the certificate counts.
        if(j.has("proof"))message.add("proof",j.getAsJsonObject("proof"));
        message.addProperty("verified",false);return message;
    }
    private boolean acceptOffer(Pair pair,JsonObject j) {
        Remote remote=pair.remote;UUID from=Wire.id(j,"from");long n=j.get("n").getAsLong();
        if(remote==null || !remote.session.equals(from) || !session.equals(Wire.id(j,"to")) || n<=remote.offer)return false;
        byte[] plain=crypt(Cipher.DECRYPT_MODE,remote.receive,aad(from,session,n),Wire.unbase64(Wire.string(j,"box",4096),3072));
        if(plain==null)return false;
        JsonObject inner=JsonParser.parseString(new String(plain,StandardCharsets.UTF_8)).getAsJsonObject();
        JsonArray udp=inner.getAsJsonArray("candidates"),direct=inner.getAsJsonArray("tcp");
        if(udp.size()>5 || direct.size()>4)throw new IllegalArgumentException("Candidate limit");
        remote.offer=n;remote.seen=System.nanoTime();
        boolean changed=!udp.equals(remote.candidates) || !direct.equals(remote.tcp) || !remote.transports;
        remote.candidates=udp;remote.tcp=direct;remote.transports=true;
        return changed;
    }
    /** Same shape as entries of the node's "peers" message. */
    synchronized JsonArray peers() {
        JsonArray list=new JsonArray();
        for(Pair pair:pairs.values()) {
            Remote remote=pair.remote;if(remote==null)continue;
            JsonObject p=new JsonObject();p.addProperty("session",remote.session.toString());p.addProperty("player",pair.player.toString());
            p.addProperty("name",remote.name);p.addProperty("key",remote.key);
            JsonArray extra=new JsonArray();
            for(int n=0;n<remote.candidates.size();n++) {
                JsonElement endpoint=remote.candidates.get(n);
                if(n==0) { JsonObject first=endpoint.getAsJsonObject();p.add("ip",first.get("ip"));p.add("port",first.get("port")); }
                else extra.add(endpoint);
            }
            p.add("candidates",extra);if(remote.transports)p.addProperty("transports",1);p.add("tcp",remote.tcp);list.add(p);
        }
        return list;
    }
    private byte[][] derive(String publicKey,UUID other) {
        try {
            PublicKey remote=KeyFactory.getInstance("X25519").generatePublic(new X509EncodedKeySpec(Wire.unbase64(publicKey,64)));
            KeyAgreement agreement=KeyAgreement.getInstance("X25519");agreement.init(keys.getPrivate());agreement.doPhase(remote,true);
            byte[] shared=hmac("PlasmoEverywhere/rendezvous/v1".getBytes(StandardCharsets.UTF_8),agreement.generateSecret());
            return new byte[][]{hmac(shared,"offer/"+session+"/"+other),hmac(shared,"offer/"+other+"/"+session)};
        } catch(GeneralSecurityException error) { throw new IllegalArgumentException("Peer key",error); }
    }
    private static byte[] aad(UUID from,UUID to,long n) { return (from+"/"+to+"/"+n).getBytes(StandardCharsets.US_ASCII); }
    private static String string(JsonObject j,String field) { return j.has(field) && j.get(field).isJsonPrimitive()?j.get(field).getAsString():""; }
    private static byte[] hmac(byte[] key,String text) { return hmac(key,text.getBytes(StandardCharsets.UTF_8)); }
    private static byte[] hmac(byte[] key,byte[] value) {
        try { Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(key,"HmacSHA256"));return mac.doFinal(value); }
        catch(GeneralSecurityException impossible) { throw new IllegalStateException(impossible); }
    }
    /** AES-256-GCM with a random nonce in front. Returns null when the data is not authentic. */
    private static byte[] crypt(int mode,byte[] key,byte[] aad,byte[] input) {
        try {
            Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");boolean seal=mode==Cipher.ENCRYPT_MODE;
            if(!seal && input.length<28)return null;
            byte[] iv=seal?Wire.random(12):Arrays.copyOf(input,12);
            cipher.init(mode,new SecretKeySpec(key,"AES"),new GCMParameterSpec(128,iv));cipher.updateAAD(aad);
            if(!seal)return cipher.doFinal(input,12,input.length-12);
            byte[] body=cipher.doFinal(input);return ByteBuffer.allocate(12+body.length).put(iv).put(body).array();
        } catch(AEADBadTagException forged) { return null; }
        catch(GeneralSecurityException impossible) { throw new IllegalStateException(impossible); }
    }
}
