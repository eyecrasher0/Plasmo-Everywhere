package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import java.io.*;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

/**
 * One public message service that needs no registration. It only ever carries small encrypted introductions
 * under random-looking topics; voice never goes through it.
 */
public abstract class MessageBoard implements AutoCloseable {
    public static final int MAX_POST=6000;
    static final String APP="plasmo-everywhere-4";
    /** Independent operators and protocols, so one outage or block does not remove the whole fallback. */
    public static final List<URI> PUBLIC=List.of(URI.create("mqtts://broker.emqx.io:8084/mqtt"),URI.create("mqtts://broker.hivemq.com:8884/mqtt"),
            URI.create("nostr://relay.primal.net/"),URI.create("nostr://nos.lol/"));
    /** topics==null in subscribe means every topic of this mod; only voice nodes use it. */
    private final URI uri;
    private final HttpClient http;
    private final ScheduledExecutorService clock;
    private final BiConsumer<String,byte[]> receiver;
    private final RateLimit incoming=new RateLimit(40,80);
    private final ArrayDeque<Object> queue=new ArrayDeque<>();
    private Set<String> topics=Set.of();
    private boolean everything,sending,closed;
    private WebSocket socket;
    private TlsFallback tls;
    private int failures;
    private long lastReceived,lastPing;
    private volatile boolean ready;

    public static MessageBoard open(URI service,HttpClient http,ScheduledExecutorService clock,BiConsumer<String,byte[]> receiver) {
        String scheme=service.getScheme();boolean plain=scheme.endsWith("-test");
        if(plain && !"127.0.0.1".equals(service.getHost()))throw new IllegalArgumentException("Encrypted board required");
        URI target=URI.create((plain?"ws":"wss")+service.toString().substring(scheme.length()));
        MessageBoard board=scheme.startsWith("mqtt")?new Mqtt(target,http,clock,receiver):new Nostr(target,http,clock,receiver);
        clock.execute(board::connect);clock.scheduleWithFixedDelay(board::maintain,5,5,TimeUnit.SECONDS);
        return board;
    }
    private MessageBoard(URI uri,HttpClient http,ScheduledExecutorService clock,BiConsumer<String,byte[]> receiver) {
        this.uri=uri;this.http=http;this.clock=clock;this.receiver=receiver;
    }
    public static HttpClient client() { return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(8)).build(); }
    public boolean ready() { return ready; }
    public synchronized void subscribe(Set<String> next) {
        boolean all=next==null;Set<String> wanted=all?Set.of():Set.copyOf(next);
        if(all==everything && wanted.equals(topics))return;
        Set<String> previous=topics;topics=wanted;everything=all;
        if(ready)topicsChanged(previous);
    }
    public synchronized boolean publish(String topic,byte[] data) {
        if(!ready || data.length>MAX_POST || queue.size()>=32)return false;
        post(topic,data);return true;
    }
    protected abstract String subprotocol();
    protected abstract void opened();
    protected abstract void topicsChanged(Set<String> previous);
    protected abstract void post(String topic,byte[] data);
    protected abstract void ping();
    protected abstract void received(byte[] data,boolean text) throws Exception;
    protected final Set<String> topics() { return topics; }
    protected final boolean everything() { return everything; }
    protected final synchronized void established() { ready=true;failures=0;topicsChanged(Set.of()); }
    protected final void deliver(String topic,byte[] data) {
        if(topic.matches("[a-f0-9]{32}") && data.length<=MAX_POST && incoming.take() && (everything || topics.contains(topic)))receiver.accept(topic,data);
    }
    protected final synchronized void send(Object message) { queue.add(message);drain(); }
    private synchronized void drain() {
        if(sending || closed || socket==null || queue.isEmpty())return;
        Object next=queue.poll();sending=true;WebSocket current=socket;
        CompletableFuture<WebSocket> sent;
        try { sent=next instanceof String text?current.sendText(text,true):current.sendBinary(ByteBuffer.wrap((byte[])next),true); }
        catch(RuntimeException error) { sending=false;lost(current);return; }
        sent.whenComplete((ok,error) -> {
            synchronized(this) { sending=false; }
            if(error!=null)lost(current);else drain();
        });
    }
    private synchronized void connect() {
        if(closed || socket!=null)return;
        if(tls!=null)tls.close();
        tls=new TlsFallback(http);lastReceived=System.nanoTime();queue.clear();sending=false;
        tls.connect(uri,subprotocol(),new WebSocket.Listener() {
            private final ByteArrayOutputStream buffer=new ByteArrayOutputStream();
            private final StringBuilder text=new StringBuilder();
            @Override public void onOpen(WebSocket opened) {
                synchronized(MessageBoard.this) {
                    if(closed) { opened.abort();return; }
                    socket=opened;lastReceived=System.nanoTime();MessageBoard.this.opened();
                }
                opened.request(1);
            }
            private boolean current(WebSocket source) { return source==socket; }
            @Override public CompletionStage<?> onBinary(WebSocket source,ByteBuffer data,boolean last) {
                byte[] bytes=new byte[data.remaining()];data.get(bytes);buffer.writeBytes(bytes);
                if(buffer.size()>65536) { lost(source);return null; }
                if(last) { byte[] whole=buffer.toByteArray();buffer.reset();handle(source,whole,false); }
                source.request(1);return null;
            }
            @Override public CompletionStage<?> onText(WebSocket source,CharSequence data,boolean last) {
                text.append(data);if(text.length()>65536) { lost(source);return null; }
                if(last) { byte[] whole=text.toString().getBytes(StandardCharsets.UTF_8);text.setLength(0);handle(source,whole,true); }
                source.request(1);return null;
            }
            private void handle(WebSocket source,byte[] data,boolean isText) {
                if(!current(source))return;
                lastReceived=System.nanoTime();
                try { received(data,isText); } catch(Exception invalid) { /* Untrusted public data: skip it. */ }
            }
            @Override public CompletionStage<?> onPong(WebSocket source,ByteBuffer data) { lastReceived=System.nanoTime();source.request(1);return null; }
            @Override public CompletionStage<?> onClose(WebSocket source,int code,String reason) { lost(source);return null; }
            @Override public void onError(WebSocket source,Throwable error) { lost(source); }
        }).whenComplete((opened,error) -> { if(error!=null)retry(); });
    }
    private void lost(WebSocket source) {
        synchronized(this) { if(source!=socket)return;socket=null;ready=false; }
        source.abort();retry();
    }
    private synchronized void retry() {
        if(closed)return;
        failures=Math.min(failures+1,7);
        long delay=Math.min(120_000,1000L<<failures)+ThreadLocalRandom.current().nextInt(1000);
        try { clock.schedule(this::connect,delay,TimeUnit.MILLISECONDS); } catch(RejectedExecutionException stopped) {}
    }
    private void maintain() {
        WebSocket stale=null;
        synchronized(this) {
            if(closed || socket==null)return;
            long now=System.nanoTime();
            // Some networks silently freeze a foreign connection after a few kilobytes: notice it and reopen.
            if(now-lastReceived>TimeUnit.SECONDS.toNanos(35))stale=socket;
            else if(now-lastPing>TimeUnit.SECONDS.toNanos(20) && now-lastReceived>TimeUnit.SECONDS.toNanos(15)) { lastPing=now;if(ready)ping(); }
        }
        if(stale!=null)lost(stale);
    }
    protected final void websocketPing() {
        WebSocket current=socket;if(current!=null)try { current.sendPing(ByteBuffer.wrap(new byte[]{1})).exceptionally(error -> null); } catch(RuntimeException ignored) {}
    }
    @Override public void close() {
        WebSocket current;TlsFallback connection;
        synchronized(this) { if(closed)return;closed=true;ready=false;current=socket;socket=null;connection=tls; }
        if(current!=null)current.abort();if(connection!=null)connection.close();
    }

    /** MQTT 3.1.1 over WebSocket, QoS 0 only. */
    private static final class Mqtt extends MessageBoard {
        private static final String PREFIX=APP.replace("-4","/4/");
        private byte[] pending=new byte[0];
        private int packet;
        private Mqtt(URI uri,HttpClient http,ScheduledExecutorService clock,BiConsumer<String,byte[]> receiver) { super(uri,http,clock,receiver); }
        @Override protected String subprotocol() { return "mqtt"; }
        @Override protected void opened() {
            pending=new byte[0];
            send(frame(0x10,join(string("MQTT"),new byte[]{4,2,0,60},string("pe"+HexFormat.of().formatHex(Wire.random(10))))));
        }
        @Override protected void topicsChanged(Set<String> previous) {
            if(everything()) { send(frame(0x82,join(id(),string(PREFIX+"#"),new byte[]{0})));return; }
            var added=new ByteArrayOutputStream();var removed=new ByteArrayOutputStream();
            for(String topic:topics())if(!previous.contains(topic)) { added.writeBytes(string(PREFIX+topic));added.write(0); }
            for(String topic:previous)if(!topics().contains(topic))removed.writeBytes(string(PREFIX+topic));
            if(added.size()>0)send(frame(0x82,join(id(),added.toByteArray())));
            if(removed.size()>0)send(frame(0xA2,join(id(),removed.toByteArray())));
        }
        @Override protected void post(String topic,byte[] data) { send(frame(0x30,join(string(PREFIX+topic),data))); }
        @Override protected void ping() { send(new byte[]{(byte)0xC0,0}); }
        @Override protected void received(byte[] data,boolean text) {
            byte[] all=join(pending,data);int at=0;
            while(all.length-at>=2) {
                int length=0,shift=0,n=at+1;boolean complete=false;
                while(n<all.length && shift<=21) { int b=all[n++]&255;length|=(b&127)<<shift;shift+=7;if((b&128)==0) { complete=true;break; } }
                if(!complete || all.length-n<length)break;
                int type=all[at]&0xF0;
                if(type==0x20 && length==2 && all[n+1]==0)established();
                else if(type==0x30 && length>=2) {
                    int size=(all[n]&255)<<8|all[n+1]&255,from=n+2+size+((all[at]&6)==0?0:2);
                    if(from<=n+length) {
                        String topic=new String(all,n+2,size,StandardCharsets.UTF_8);
                        if(topic.startsWith(PREFIX))deliver(topic.substring(PREFIX.length()),Arrays.copyOfRange(all,from,n+length));
                    }
                }
                at=n+length;
            }
            pending=Arrays.copyOfRange(all,at,all.length);if(pending.length>65536)pending=new byte[0];
        }
        private byte[] id() { packet=packet%65535+1;return new byte[]{(byte)(packet>>8),(byte)packet}; }
        private static byte[] string(String value) {
            byte[] bytes=value.getBytes(StandardCharsets.UTF_8);return join(new byte[]{(byte)(bytes.length>>8),(byte)bytes.length},bytes);
        }
        private static byte[] frame(int type,byte[] body) {
            var out=new ByteArrayOutputStream();out.write(type);int length=body.length;
            do { int b=length&127;length>>=7;out.write(length>0?b|128:b); } while(length>0);
            out.writeBytes(body);return out.toByteArray();
        }
        private static byte[] join(byte[]... parts) { var out=new ByteArrayOutputStream();for(byte[] part:parts)out.writeBytes(part);return out.toByteArray(); }
    }

    /** Nostr ephemeral events, signed by a throwaway key made for this one connection. */
    private static final class Nostr extends MessageBoard {
        private static final int KIND=24454;
        private Schnorr key;
        private Nostr(URI uri,HttpClient http,ScheduledExecutorService clock,BiConsumer<String,byte[]> receiver) { super(uri,http,clock,receiver); }
        @Override protected String subprotocol() { return null; }
        @Override protected void opened() { key=new Schnorr(Wire.random(32));established(); }
        @Override protected void topicsChanged(Set<String> previous) {
            if(!everything() && topics().isEmpty()) { if(!previous.isEmpty())send("[\"CLOSE\",\"pe\"]");return; }
            JsonObject filter=new JsonObject();JsonArray kinds=new JsonArray();kinds.add(KIND);filter.add("kinds",kinds);
            JsonArray values=new JsonArray();if(everything())values.add(APP);else topics().forEach(values::add);
            filter.add(everything()?"#t":"#x",values);filter.addProperty("limit",0);
            JsonArray request=new JsonArray();request.add("REQ");request.add("pe");request.add(filter);send(Wire.GSON.toJson(request));
        }
        @Override protected void post(String topic,byte[] data) {
            long now=System.currentTimeMillis()/1000;String content=Wire.base64(data);
            JsonArray tags=new JsonArray();tags.add(tag("t",APP));tags.add(tag("x",topic));
            JsonArray signed=new JsonArray();signed.add(0);signed.add(key.publicKey());signed.add(now);signed.add(KIND);signed.add(tags);signed.add(content);
            byte[] id=sha256(new GsonBuilder().disableHtmlEscaping().create().toJson(signed).getBytes(StandardCharsets.UTF_8));
            JsonObject event=new JsonObject();event.addProperty("id",HexFormat.of().formatHex(id));event.addProperty("pubkey",key.publicKey());
            event.addProperty("created_at",now);event.addProperty("kind",KIND);event.add("tags",tags);event.addProperty("content",content);
            event.addProperty("sig",HexFormat.of().formatHex(key.sign(id,Wire.random(32))));
            JsonArray message=new JsonArray();message.add("EVENT");message.add(event);send(new GsonBuilder().disableHtmlEscaping().create().toJson(message));
        }
        private static JsonArray tag(String name,String value) { JsonArray tag=new JsonArray();tag.add(name);tag.add(value);return tag; }
        @Override protected void ping() { websocketPing(); }
        @Override protected void received(byte[] data,boolean text) {
            JsonArray message=JsonParser.parseString(new String(data,StandardCharsets.UTF_8)).getAsJsonArray();
            if(message.size()<3 || !message.get(0).getAsString().equals("EVENT"))return;
            JsonObject event=message.get(2).getAsJsonObject();if(event.get("kind").getAsInt()!=KIND)return;
            // The event signature is meaningless to us: the content authenticates itself.
            for(JsonElement item:event.getAsJsonArray("tags")) {
                JsonArray tag=item.getAsJsonArray();
                if(tag.size()==2 && tag.get(0).getAsString().equals("x")) { deliver(tag.get(1).getAsString(),Wire.unbase64(event.get("content").getAsString(),MAX_POST));return; }
            }
        }
    }
    static byte[] sha256(byte[]... parts) {
        try { MessageDigest digest=MessageDigest.getInstance("SHA-256");for(byte[] part:parts)digest.update(part);return digest.digest(); }
        catch(NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    /** BIP-340 signing. The key protects nothing: Nostr servers just refuse unsigned events. */
    static final class Schnorr {
        private static final BigInteger P=new BigInteger("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEFFFFFC2F",16),
                N=new BigInteger("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141",16);
        private static final BigInteger[] G={new BigInteger("79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798",16),
                new BigInteger("483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8",16)};
        private final BigInteger secret;
        private final byte[] x;
        Schnorr(byte[] seed) {
            BigInteger d=new BigInteger(1,seed).mod(N.subtract(BigInteger.ONE));if(d.signum()==0)d=BigInteger.ONE;
            BigInteger[] point=multiply(d);secret=point[1].testBit(0)?N.subtract(d):d;x=bytes(point[0]);
        }
        String publicKey() { return HexFormat.of().formatHex(x); }
        byte[] sign(byte[] message,byte[] random) {
            byte[] mask=bytes(secret.xor(new BigInteger(1,tagged("BIP0340/aux",random))));
            BigInteger k=new BigInteger(1,tagged("BIP0340/nonce",mask,x,message)).mod(N);
            BigInteger[] r=multiply(k);if(r[1].testBit(0))k=N.subtract(k);
            byte[] rx=bytes(r[0]);BigInteger e=new BigInteger(1,tagged("BIP0340/challenge",rx,x,message)).mod(N);
            return ByteBuffer.allocate(64).put(rx).put(bytes(k.add(e.multiply(secret)).mod(N))).array();
        }
        private static byte[] tagged(String tag,byte[]... parts) {
            byte[] name=sha256(tag.getBytes(StandardCharsets.UTF_8));byte[][] all=new byte[parts.length+2][];
            all[0]=name;all[1]=name;System.arraycopy(parts,0,all,2,parts.length);return sha256(all);
        }
        private static byte[] bytes(BigInteger value) {
            byte[] raw=value.toByteArray(),out=new byte[32];int n=Math.min(32,raw.length);System.arraycopy(raw,raw.length-n,out,32-n,n);return out;
        }
        private static BigInteger[] multiply(BigInteger k) {
            BigInteger[] result=null,add=G;
            for(int bit=0;bit<k.bitLength();bit++) { if(k.testBit(bit))result=result==null?add:add(result,add);add=add(add,add); }
            return result;
        }
        private static BigInteger[] add(BigInteger[] a,BigInteger[] b) {
            BigInteger slope=a[0].equals(b[0])?a[0].pow(2).multiply(BigInteger.valueOf(3)).multiply(a[1].shiftLeft(1).modInverse(P))
                    :b[1].subtract(a[1]).multiply(b[0].subtract(a[0]).mod(P).modInverse(P));
            slope=slope.mod(P);BigInteger px=slope.pow(2).subtract(a[0]).subtract(b[0]).mod(P);
            return new BigInteger[]{px,slope.multiply(a[0].subtract(px)).subtract(a[1]).mod(P)};
        }
    }
}
