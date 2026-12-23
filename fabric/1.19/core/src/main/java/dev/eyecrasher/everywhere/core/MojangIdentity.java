package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/** Fixed official HTTPS endpoints; neither tokens nor private keys go to nodes. */
public final class MojangIdentity {
    // The wrapper is created while capturing game state. Defer all HTTP/TLS
    // initialization until its first use on the authentication/network worker.
    private static final class Network {
        static final HttpClient HTTP=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER).build();
    }
    private static final Map<UUID,CachedCredential> CREDENTIALS=new LinkedHashMap<>();
    private static final Map<UUID,Lookup> PROFILES=new LinkedHashMap<>();
    private static final Semaphore REQUESTS=new Semaphore(8);
    private static CompletableFuture<Void> issuerRefresh;
    private static long nextIssuerRefresh;
    private record CachedCredential(IdentityProof.Credential credential,long at,boolean nameReady) {}
    private record Lookup(CompletableFuture<Boolean> unregistered,long at) {}
    private record ResponseKeys(JsonObject certificate,JsonObject profile) {}
    private MojangIdentity() {}

    public static VoiceClient.Authenticator withCredentials(VoiceClient.Authenticator game,
                                                           VoiceClient.Identity identity,String token) {
        return new VoiceClient.Authenticator() {
            private volatile JsonObject joinedProfile;
            private volatile String joinedServerId;
            public CompletableFuture<Boolean> authenticate(String serverId) {
                return game.authenticate(serverId).thenCompose(online -> Boolean.TRUE.equals(online)?
                        profileForJoin(identity.account(),identity.accountName(),serverId):CompletableFuture.completedFuture(null))
                        .thenApply(profile -> {joinedProfile=profile;joinedServerId=serverId;return profile!=null;})
                        .exceptionally(unavailable -> false);
            }
            public CompletableFuture<JsonObject> proof(IdentityProof.Binding binding,String serverId) {
                if(token==null || token.length()<20 || token.length()>16384)return CompletableFuture.completedFuture(null);
                // Check the official session service before forwarding a launcher token to
                // Minecraft Services. An alternate auth service cannot grant Mojang trust.
                CompletableFuture<JsonObject> confirmation=serverId.equals(joinedServerId)?CompletableFuture.completedFuture(joinedProfile):
                        profileForJoin(identity.account(),identity.accountName(),serverId);
                return confirmation.thenCompose(profile -> {
                    if(profile==null)return CompletableFuture.completedFuture(null);
                    return credential(identity.account(),token,profile,true);
                }).thenApply(credential -> credential==null?null:IdentityProof.sign(credential,binding))
                        .exceptionally(unavailable -> null);
            }
            @Override public String toString(){return "MojangIdentity.Authenticator[redacted]";}
        };
    }
    private static CompletableFuture<IdentityProof.Credential> credential(UUID account,String token,JsonObject profile,boolean offlineName) {
        long now=System.currentTimeMillis();
        synchronized(CREDENTIALS) {
            CachedCredential cached=CREDENTIALS.get(account);
            if(cached!=null && cached.credential.validAt(now) && (!offlineName || cached.nameReady)
                    && now-cached.at<Duration.ofHours(1).toMillis())
                return CompletableFuture.completedFuture(cached.credential);
        }
        CompletableFuture<JsonObject> name=CompletableFuture.completedFuture(profile);
        if(offlineName && !signedName(profile))name=signedProfile(account);
        CompletableFuture<JsonObject> certificate=json(HttpRequest.newBuilder(URI.create("https://api.minecraftservices.com/player/certificates"))
                .timeout(Duration.ofSeconds(5)).header("Authorization","Bearer "+token).POST(HttpRequest.BodyPublishers.noBody()).build());
        return certificate.thenCombine(name,ResponseKeys::new).thenCombine(refreshIssuers(),(response,ignored) -> {
            JsonObject keys=response.certificate,signedProfile=response.profile;
            if(keys==null)return null;
            IdentityProof.Credential credential=IdentityProof.credential(account,keys,signedProfile);
            synchronized(CREDENTIALS) {
                if(CREDENTIALS.size()>=4 && !CREDENTIALS.containsKey(account))CREDENTIALS.remove(CREDENTIALS.keySet().iterator().next());
                CREDENTIALS.put(account,new CachedCredential(credential,System.currentTimeMillis(),signedName(signedProfile)));
            }
            return credential;
        });
    }
    static synchronized CompletableFuture<Void> refreshIssuers() {
        long now=System.nanoTime();
        if(issuerRefresh!=null && !issuerRefresh.isDone())return issuerRefresh.thenApply(ignored -> null);
        if(now<nextIssuerRefresh)return CompletableFuture.completedFuture(null);
        nextIssuerRefresh=now+Duration.ofMinutes(1).toNanos();
        issuerRefresh=json(get(URI.create("https://api.minecraftservices.com/publickeys"))).thenAccept(keys -> {
            if(keys==null)throw new IllegalArgumentException("Minecraft issuer service unavailable");
            IdentityProof.updateIssuers(keys);
            synchronized(MojangIdentity.class){nextIssuerRefresh=System.nanoTime()+Duration.ofHours(6).toNanos();}
        }).exceptionally(unavailable -> null);
        return issuerRefresh.thenApply(ignored -> null);
    }
    private static boolean signedName(JsonObject profile) {
        if(profile==null)return false;
        JsonArray properties=profile.getAsJsonArray("properties");if(properties==null || properties.size()>16)return false;
        for(JsonElement property:properties) {
            JsonObject item=property.getAsJsonObject();
            if(item.has("name") && item.get("name").getAsString().equals("textures") && item.has("signature"))return true;
        }
        return false;
    }
    private static CompletableFuture<JsonObject> profileForJoin(UUID account,String name,String serverId) {
        if(!name.matches("[A-Za-z0-9_]{1,16}") || !serverId.matches("[a-f0-9]{40}"))
            return CompletableFuture.completedFuture(null);
        URI uri=URI.create("https://sessionserver.mojang.com/session/minecraft/hasJoined?username="+name+"&serverId="+serverId);
        return json(get(uri)).thenApply(profile -> matches(profile,account,name)?profile:null);
    }
    /** Node-side licence check for a player whose certificate is unavailable. Failure is never success. */
    public static CompletableFuture<Boolean> joined(String serverId,String name,UUID account) {
        return profileForJoin(account,name,serverId).thenApply(Objects::nonNull).exceptionally(unavailable -> false);
    }
    private static CompletableFuture<JsonObject> signedProfile(UUID account) {
        return json(get(URI.create("https://sessionserver.mojang.com/session/minecraft/profile/"+compact(account)+"?unsigned=false")));
    }
    /** False includes service failure: uncertainty must not authorize an official UUID. */
    public static CompletableFuture<Boolean> unregistered(UUID player) {
        synchronized(PROFILES) {
            long now=System.nanoTime();Lookup cached=PROFILES.get(player);
            if(cached!=null && now-cached.at<Duration.ofMinutes(5).toNanos())return cached.unregistered.thenApply(Boolean.TRUE::equals);
            if(PROFILES.size()>=512 && !PROFILES.containsKey(player))PROFILES.remove(PROFILES.keySet().iterator().next());
            HttpRequest request=get(URI.create("https://sessionserver.mojang.com/session/minecraft/profile/"+compact(player)));
            CompletableFuture<HttpResponse<byte[]>> raw=request(request);
            CompletableFuture<Boolean> result=raw.thenApply(response -> response.statusCode()==204)
                    .exceptionally(unavailable -> false);
            Lookup lookup=new Lookup(result,now);PROFILES.put(player,lookup);
            raw.whenComplete((response,error) -> {
                if(error!=null || response.statusCode()!=200 && response.statusCode()!=204)
                    synchronized(PROFILES){PROFILES.remove(player,lookup);}
            });
            return result.thenApply(Boolean.TRUE::equals);
        }
    }
    public static boolean canonicalOffline(UUID player,String name){return name.matches("[A-Za-z0-9_]{1,16}") && player.equals(Wire.offlineUuid(name));}
    private static String compact(UUID account){return account.toString().replace("-","");}
    private static boolean matches(JsonObject profile,UUID account,String name) {
        try{return profile!=null && profile.get("id").getAsString().equalsIgnoreCase(compact(account))
                && profile.get("name").getAsString().equalsIgnoreCase(name);}
        catch(RuntimeException invalid){return false;}
    }
    private static HttpRequest get(URI uri){return HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).GET().build();}
    private static CompletableFuture<JsonObject> json(HttpRequest request) {
        return request(request).thenApply(response -> response.statusCode()==200?
                Wire.parse(new String(response.body(),StandardCharsets.UTF_8)):null);
    }
    private static CompletableFuture<HttpResponse<byte[]>> request(HttpRequest request) {
        if(!REQUESTS.tryAcquire())return CompletableFuture.failedFuture(new IOException("Identity service busy"));
        try {
            CompletableFuture<HttpResponse<byte[]>> future=Network.HTTP.sendAsync(request,ignored -> new LimitedBody());
            future.whenComplete((response,error) -> REQUESTS.release());return future;
        }catch(RuntimeException failure){REQUESTS.release();return CompletableFuture.failedFuture(failure);}
    }
    private static final class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> body=new CompletableFuture<>();
        private final ByteArrayOutputStream bytes=new ByteArrayOutputStream();
        private Flow.Subscription subscription;
        public CompletionStage<byte[]> getBody(){return body;}
        public void onSubscribe(Flow.Subscription value){subscription=value;subscription.request(1);}
        public void onNext(List<ByteBuffer> chunks) {
            for(ByteBuffer chunk:chunks) {
                if(chunk.remaining()>16384-bytes.size()) {
                    subscription.cancel();body.completeExceptionally(new IOException("Identity response size"));return;
                }
                byte[] data=new byte[chunk.remaining()];chunk.get(data);bytes.writeBytes(data);
            }
            subscription.request(1);
        }
        public void onError(Throwable error){body.completeExceptionally(error);}
        public void onComplete(){body.complete(bytes.toByteArray());}
    }
}
