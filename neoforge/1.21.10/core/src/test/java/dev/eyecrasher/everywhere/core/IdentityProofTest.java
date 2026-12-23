package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Instant;
import java.util.*;

/** Synthetic credentials only. No game tokens, player data or public endpoints. */
public final class IdentityProofTest {
    public static void main(String[] args) throws Exception { verify(); }
    static void verify() throws Exception {
        long now=System.currentTimeMillis(),expires=now+3_600_000;
        KeyPairGenerator generator=KeyPairGenerator.getInstance("RSA");generator.initialize(2048);
        KeyPair issuer=generator.generateKeyPair(),owner=generator.generateKeyPair(),attacker=generator.generateKeyPair();
        var roots=new IdentityProof.Issuers(List.of(issuer.getPublic()),List.of(issuer.getPublic()));
        UUID account=UUID.randomUUID(),session=UUID.randomUUID();String name="PremiumOwner",room="a".repeat(64);
        KeyPair voice=PeerCrypto.keyPair();String key=Wire.base64(voice.getPublic().getEncoded());
        var binding=new IdentityProof.Binding(session,account,name,room,key);
        JsonObject response=certificate(account,expires,owner,issuer);
        var credential=IdentityProof.credential(account,response,profile(account,name,now,issuer),roots,now);
        JsonObject proof=IdentityProof.sign(credential,binding,roots,now);
        check(IdentityProof.verify(proof,binding,roots,now),"Valid independent voice-key proof");
        check(!IdentityProof.verify(proof,binding),"Synthetic issuer must not enter production trust roots");
        check(!credential.toString().contains("BEGIN") && credential.toString().contains("redacted"),"Credential redaction");
        String other=Wire.base64(PeerCrypto.keyPair().getPublic().getEncoded());
        check(!IdentityProof.verify(proof,new IdentityProof.Binding(session,account,name,room,other),roots,now),"Malicious node substituted X25519 key");
        check(!IdentityProof.verify(proof,new IdentityProof.Binding(UUID.randomUUID(),account,name,room,key),roots,now),"Session substitution");
        check(!IdentityProof.verify(proof,new IdentityProof.Binding(session,UUID.randomUUID(),name,room,key),roots,now),"Player substitution");
        check(!IdentityProof.verify(proof,new IdentityProof.Binding(session,account,"AnotherName",room,key),roots,now),"Name substitution");
        check(!IdentityProof.verify(proof,new IdentityProof.Binding(session,account,name,"b".repeat(64),key),roots,now),"Room substitution");
        check(!IdentityProof.verify(proof,binding,roots,expires),"Expired certificate");
        for(String field:List.of("account","expires","key","certificate","signature")) {
            JsonObject changed=proof.deepCopy();changed.remove(field);
            check(!IdentityProof.verify(changed,binding,roots,now),"Stripped "+field);
        }
        JsonObject changed=proof.deepCopy();changed.addProperty("signature",Wire.base64(new byte[256]));
        check(!IdentityProof.verify(changed,binding,roots,now),"Forged voice signature");
        UUID fakeAccount=UUID.randomUUID();
        var fakeCredential=IdentityProof.credential(fakeAccount,certificate(fakeAccount,expires,attacker,issuer),null,roots,now);
        rejects(() -> IdentityProof.sign(fakeCredential,binding,roots,now),"Own certificate cannot claim somebody else's UUID");
        JsonObject swapped=response.deepCopy();swapped.getAsJsonObject("keyPair").addProperty("privateKey",pem("RSA PRIVATE KEY",attacker.getPrivate().getEncoded()));
        rejects(() -> IdentityProof.credential(account,swapped,null,roots,now),"Mismatched certificate private key");

        // A license playing on an offline-mode Minecraft server must prove its name
        // independently; certificate v2 alone binds only the account UUID.
        var offline=new IdentityProof.Binding(session,Wire.offlineUuid(name),name,room,key);
        var bareCredential=IdentityProof.credential(account,response,null,roots,now);
        rejects(() -> IdentityProof.sign(bareCredential,binding,roots,now),"Certificate alone cannot authorize a name");
        rejects(() -> IdentityProof.sign(bareCredential,offline,roots,now),"Certificate alone cannot authorize an offline nickname");
        JsonObject profile=profile(account,name,now,issuer);
        var offlineCredential=IdentityProof.credential(account,response,profile,roots,now);
        check(IdentityProof.verify(IdentityProof.sign(offlineCredential,offline,roots,now),offline,roots,now),"Signed offline-name mapping");
        var otherOffline=new IdentityProof.Binding(session,Wire.offlineUuid("SomebodyElse"),"SomebodyElse",room,key);
        rejects(() -> IdentityProof.sign(offlineCredential,otherOffline,roots,now),"Own license cannot claim another offline name");
        var stale=IdentityProof.credential(account,response,profile(account,name,now-86_400_001,issuer),roots,now);
        rejects(() -> IdentityProof.sign(stale,offline,roots,now),"Expired name assertion");

        byte[] nonce=Wire.random(32);
        String challenge="1".repeat(40),login=AuthenticationContext.serverId(challenge,nonce,session,account,account,name,room,key);
        check(login.matches("[a-f0-9]{40}") && !login.equals(challenge),"Raw node challenge never reaches joinServer");
        check(login.equals(AuthenticationContext.serverId(challenge,nonce,session,account,account,name,room,key)),"Deterministic context serialization");
        check(!login.equals(AuthenticationContext.serverId(challenge,Wire.random(32),session,account,account,name,room,key)),"Client randomness binds login");
        check(!login.equals(AuthenticationContext.serverId(challenge,nonce,session,account,account,name,room,other)),"Voice key binds login");
        check(!login.equals(AuthenticationContext.serverId(challenge,nonce,UUID.randomUUID(),account,account,name,room,key)),"Session binds login");
        check(!login.equals(AuthenticationContext.serverId(challenge,nonce,session,UUID.randomUUID(),account,name,room,key)),"Account binds login");
        check(!login.equals(AuthenticationContext.serverId(challenge,nonce,session,account,Wire.offlineUuid(name),name,room,key)),"Player binds login");
        check(!login.equals(AuthenticationContext.serverId(challenge,nonce,session,account,account,name,"b".repeat(64),key)),"Room binds login");
        System.out.println("Identity proofs: independent issuer, voice/session/account/room binding, node key substitution, offline name, expiry and domain-separated login checks passed");
    }
    private static JsonObject certificate(UUID account,long expires,KeyPair owner,KeyPair issuer) throws Exception {
        JsonObject json=new JsonObject(),keys=new JsonObject();
        keys.addProperty("publicKey",pem("RSA PUBLIC KEY",owner.getPublic().getEncoded()));
        keys.addProperty("privateKey",pem("RSA PRIVATE KEY",owner.getPrivate().getEncoded()));
        json.add("keyPair",keys);json.addProperty("expiresAt",Instant.ofEpochMilli(expires).toString());
        byte[] der=owner.getPublic().getEncoded();
        byte[] bytes=ByteBuffer.allocate(24+der.length).putLong(account.getMostSignificantBits()).putLong(account.getLeastSignificantBits()).putLong(expires).put(der).array();
        json.addProperty("publicKeySignatureV2",signature(issuer,"SHA1withRSA",bytes));return json;
    }
    private static JsonObject profile(UUID account,String name,long at,KeyPair issuer) throws Exception {
        JsonObject texture=new JsonObject();texture.addProperty("profileId",account.toString().replace("-",""));
        texture.addProperty("profileName",name);texture.addProperty("timestamp",at);
        String value=Wire.base64(texture.toString().getBytes(StandardCharsets.UTF_8));
        JsonObject property=new JsonObject();property.addProperty("name","textures");property.addProperty("value",value);
        property.addProperty("signature",signature(issuer,"SHA1withRSA",value.getBytes(StandardCharsets.UTF_8)));
        JsonArray properties=new JsonArray();properties.add(property);JsonObject profile=new JsonObject();profile.add("properties",properties);return profile;
    }
    private static String pem(String type,byte[] der){return "-----BEGIN "+type+"-----\n"+Base64.getMimeEncoder(76,new byte[]{'\n'}).encodeToString(der)+"\n-----END "+type+"-----\n";}
    private static String signature(KeyPair pair,String algorithm,byte[] bytes) throws Exception {
        Signature signature=Signature.getInstance(algorithm);signature.initSign(pair.getPrivate());signature.update(bytes);return Wire.base64(signature.sign());
    }
    private static void check(boolean value,String message){if(!value)throw new AssertionError(message);}
    private static void rejects(Runnable action,String message){try{action.run();}catch(IllegalArgumentException expected){return;}throw new AssertionError(message);}
}
