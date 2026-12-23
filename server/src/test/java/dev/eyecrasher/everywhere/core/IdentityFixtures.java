package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

/** A synthetic issuer and registry exercise the production policy without Mojang accounts. */
public final class IdentityFixtures {
    private final KeyPair issuer;
    private final IdentityProof.Issuers roots;
    private final Map<UUID,String> names=new ConcurrentHashMap<>();
    private final Map<UUID,IdentityProof.Credential> credentials=new ConcurrentHashMap<>();
    private final Map<UUID,String> joins=new ConcurrentHashMap<>();
    public final IdentityPolicy policy;
    public IdentityFixtures() throws Exception {
        issuer=rsa();roots=new IdentityProof.Issuers(List.of(issuer.getPublic()),List.of(issuer.getPublic()));
        policy=IdentityPolicy.checked((proof,binding) -> IdentityProof.verify(proof,binding,roots,System.currentTimeMillis()),
                id -> CompletableFuture.completedFuture(!names.containsKey(id)));
    }
    public UUID account(String name) throws Exception {
        UUID account=UUID.randomUUID();KeyPair key=rsa();long now=System.currentTimeMillis(),expires=now+3_600_000;
        JsonObject certificate=new JsonObject(),pair=new JsonObject();
        pair.addProperty("publicKey",pem("RSA PUBLIC KEY",key.getPublic().getEncoded()));
        pair.addProperty("privateKey",pem("RSA PRIVATE KEY",key.getPrivate().getEncoded()));certificate.add("keyPair",pair);
        certificate.addProperty("expiresAt",Instant.ofEpochMilli(expires).toString());
        byte[] der=key.getPublic().getEncoded();byte[] assertion=ByteBuffer.allocate(24+der.length)
                .putLong(account.getMostSignificantBits()).putLong(account.getLeastSignificantBits()).putLong(expires).put(der).array();
        certificate.addProperty("publicKeySignatureV2",signature("SHA1withRSA",assertion));
        JsonObject texture=new JsonObject();texture.addProperty("timestamp",now);texture.addProperty("profileId",account.toString().replace("-",""));texture.addProperty("profileName",name);
        String value=Wire.base64(texture.toString().getBytes(StandardCharsets.UTF_8));JsonObject property=new JsonObject();
        property.addProperty("name","textures");property.addProperty("value",value);property.addProperty("signature",signature("SHA1withRSA",value.getBytes(StandardCharsets.UTF_8)));
        JsonArray properties=new JsonArray();properties.add(property);JsonObject profile=new JsonObject();profile.add("properties",properties);
        credentials.put(account,IdentityProof.credential(account,certificate,profile,roots,now));names.put(account,name);return account;
    }
    public JsonObject proof(UUID account,IdentityProof.Binding binding){return IdentityProof.sign(credentials.get(account),binding,roots,System.currentTimeMillis());}
    public VoiceClient.Authenticator authenticator(UUID account) {
        return new VoiceClient.Authenticator() {
            public CompletableFuture<Boolean> authenticate(String hash){joins.put(account,hash);return CompletableFuture.completedFuture(true);}
            public CompletableFuture<JsonObject> proof(IdentityProof.Binding binding,String serverId){return CompletableFuture.completedFuture(IdentityFixtures.this.proof(account,binding));}
        };
    }
    public CompletableFuture<Boolean> joined(String hash,String name,UUID account) {
        return CompletableFuture.completedFuture(name.equalsIgnoreCase(names.get(account)) && hash.equals(joins.get(account)));
    }
    public VoiceClient client(URI uri,VoiceClient.Identity identity,boolean direct,boolean udp,
                              VoiceClient.Authenticator auth,VoiceClient.Listener listener) throws Exception {
        return new VoiceClient(uri,null,identity,direct,udp,auth,listener,List.of(),udp?new DatagramSocket():null,null,true,new ConnectionTrace(),policy);
    }
    private static KeyPair rsa() throws Exception {var generator=KeyPairGenerator.getInstance("RSA");generator.initialize(2048);return generator.generateKeyPair();}
    private String signature(String algorithm,byte[] bytes) throws Exception {Signature signature=Signature.getInstance(algorithm);signature.initSign(issuer.getPrivate());signature.update(bytes);return Wire.base64(signature.sign());}
    private static String pem(String type,byte[] der){return "-----BEGIN "+type+"-----\n"+Base64.getMimeEncoder(76,new byte[]{'\n'}).encodeToString(der)+"\n-----END "+type+"-----\n";}
}
