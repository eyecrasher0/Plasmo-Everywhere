package dev.eyecrasher.everywhere.core;

import com.google.gson.*;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.*;
import java.time.*;
import java.util.*;

/** A Mojang certificate signs a voice key independently of the discovery node. */
public final class IdentityProof {
    public record Binding(UUID session, UUID player, String name, String room, String voiceKey) {
        public Binding {
            Objects.requireNonNull(session); Objects.requireNonNull(player);
            if (name == null || !name.matches("[A-Za-z0-9_]{1,16}")
                    || room == null || !room.matches("[a-f0-9]{64}")
                    || voiceKey == null || voiceKey.length() > 128)
                throw new IllegalArgumentException("Identity binding");
            try { KeyFactory.getInstance("X25519").generatePublic(new X509EncodedKeySpec(Wire.unbase64(voiceKey,64))); }
            catch (GeneralSecurityException invalid) { throw new IllegalArgumentException("Voice key",invalid); }
        }
    }
    /** Private key stays in memory; this object must never enter logs or diagnostics. */
    public static final class Credential {
        private final UUID account;
        private final KeyPair keys;
        private final long expires;
        private final String certificate;
        private final JsonObject nameProperty;
        private Credential(UUID account, KeyPair keys, long expires, String certificate, JsonObject nameProperty) {
            this.account=account;this.keys=keys;this.expires=expires;this.certificate=certificate;
            this.nameProperty=nameProperty==null?null:nameProperty.deepCopy();
        }
        public boolean validAt(long now) { return now < expires-60_000; }
        @Override public String toString() { return "IdentityProof.Credential[redacted]"; }
    }
    record Issuers(List<PublicKey> certificates,List<PublicKey> properties) {}
    private static final class Official { static volatile Issuers ISSUERS=loadIssuers(); }
    private IdentityProof() {}

    /** Official response formats, never credentials supplied by a voice node. */
    public static Credential credential(UUID account, JsonObject response, JsonObject signedProfile) {
        return credential(account,response,signedProfile,Official.ISSUERS,System.currentTimeMillis());
    }
    static void updateIssuers(JsonObject response) {
        try {Official.ISSUERS=new Issuers(roots(response,"playerCertificateKeys"),roots(response,"profilePropertyKeys"));}
        catch(GeneralSecurityException invalid){throw new IllegalArgumentException("Minecraft issuer keys",invalid);}
    }
    static Credential credential(UUID account,JsonObject response,JsonObject profile,Issuers issuers,long now) {
        try {
            long expires=Instant.parse(Wire.string(response,"expiresAt",40)).toEpochMilli();
            JsonObject pair=response.getAsJsonObject("keyPair");
            PublicKey publicKey=rsa(pem(Wire.string(pair,"publicKey",3000),"PUBLIC KEY"));
            PrivateKey privateKey=privateKey(pem(Wire.string(pair,"privateKey",6000),"PRIVATE KEY"));
            String signature=Wire.string(response,"publicKeySignatureV2",1400);
            if (!certificate(account,expires,publicKey,signature,issuers.certificates,now))
                throw new IllegalArgumentException("Invalid Minecraft certificate");
            byte[] check=Wire.random(32);
            if (!verify("SHA256withRSA",publicKey,check,sign(privateKey,check)))
                throw new IllegalArgumentException("Minecraft key pair mismatch");
            JsonObject property=null;
            if (profile!=null) {
                JsonArray properties=profile.getAsJsonArray("properties");
                if (properties!=null && properties.size()<=16)
                    for (JsonElement element:properties) {
                        JsonObject value=element.getAsJsonObject();
                        if ("textures".equals(Wire.string(value,"name",32))) { property=value;break; }
                    }
            }
            return new Credential(account,new KeyPair(publicKey,privateKey),expires,signature,property);
        } catch (GeneralSecurityException invalid) { throw new IllegalArgumentException("Minecraft profile key",invalid); }
    }
    public static JsonObject sign(Credential credential,Binding binding) {
        return sign(credential,binding,Official.ISSUERS,System.currentTimeMillis());
    }
    static JsonObject sign(Credential credential,Binding binding,Issuers issuers,long now) {
        if (!credential.validAt(now)) throw new IllegalArgumentException("Expired Minecraft certificate");
        JsonObject proof=new JsonObject();
        proof.addProperty("account",credential.account.toString()); proof.addProperty("expires",credential.expires);
        proof.addProperty("key",Wire.base64(credential.keys.getPublic().getEncoded()));
        proof.addProperty("certificate",credential.certificate);
        proof.addProperty("signature",Wire.base64(sign(credential.keys.getPrivate(),payload(binding,credential.account,credential.expires))));
        if (credential.nameProperty!=null)
            proof.add("nameProperty",credential.nameProperty.deepCopy());
        if (!verify(proof,binding,issuers,now)) throw new IllegalArgumentException("Minecraft identity mismatch");
        return proof;
    }
    /** An invalid or stripped proof never becomes a verified identity. */
    public static boolean verify(JsonObject proof,Binding binding) {
        return verify(proof,binding,Official.ISSUERS,System.currentTimeMillis());
    }
    static boolean verify(JsonObject proof,Binding binding,Issuers issuers,long now) {
        try {
            if (proof==null || proof.toString().length()>8192) return false;
            UUID account=Wire.id(proof,"account"); long expires=proof.get("expires").getAsLong();
            PublicKey key=rsa(Wire.unbase64(Wire.string(proof,"key",1400),1024));
            if (!certificate(account,expires,key,Wire.string(proof,"certificate",1400),issuers.certificates,now))return false;
            if (!binding.player.equals(account) && !binding.player.equals(Wire.offlineUuid(binding.name)))return false;
            if (!name(proof.getAsJsonObject("nameProperty"),account,binding.name,issuers.properties,now))return false;
            return verify("SHA256withRSA",key,payload(binding,account,expires),
                    Wire.unbase64(Wire.string(proof,"signature",1400),1024));
        } catch (RuntimeException | GeneralSecurityException invalid) { return false; }
    }
    public static long expiresAt(JsonObject proof) {
        long certificate=proof.get("expires").getAsLong();
        JsonObject property=proof.getAsJsonObject("nameProperty");
        JsonObject data=Wire.parse(new String(Wire.unbase64(Wire.string(property,"value",4096),3072),StandardCharsets.UTF_8));
        return Math.min(certificate,Math.addExact(data.get("timestamp").getAsLong(),Duration.ofHours(24).toMillis()));
    }
    private static boolean certificate(UUID account,long expires,PublicKey key,String signature,List<PublicKey> roots,long now) {
        if (expires<=now)return false;
        byte[] der=key.getEncoded();
        ByteBuffer payload=ByteBuffer.allocate(24+der.length).putLong(account.getMostSignificantBits())
                .putLong(account.getLeastSignificantBits()).putLong(expires).put(der);
        byte[] bytes=Wire.unbase64(signature,1024);
        for (PublicKey root:roots)if(verify("SHA1withRSA",root,payload.array(),bytes))return true;
        return false;
    }
    private static boolean name(JsonObject property,UUID account,String name,List<PublicKey> roots,long now) {
        if(property==null)return false;
        String value=Wire.string(property,"value",4096),signature=Wire.string(property,"signature",1400);
        byte[] bytes=Wire.unbase64(signature,1024); boolean valid=false;
        for(PublicKey root:roots)if(verify("SHA1withRSA",root,value.getBytes(StandardCharsets.UTF_8),bytes)){valid=true;break;}
        if(!valid)return false;
        JsonObject data=Wire.parse(new String(Wire.unbase64(value,3072),StandardCharsets.UTF_8));
        long age=now-data.get("timestamp").getAsLong();
        return age>=-300_000 && age<=Duration.ofHours(24).toMillis()
                && data.get("profileId").getAsString().equals(account.toString().replace("-",""))
                && data.get("profileName").getAsString().equalsIgnoreCase(name);
    }
    private static byte[] payload(Binding binding,UUID account,long expires) {
        try {
            var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes);
            AuthenticationContext.write(out,"Plasmo Everywhere / peer voice key / v1");
            AuthenticationContext.uuid(out,account);out.writeLong(expires);
            AuthenticationContext.uuid(out,binding.session);AuthenticationContext.uuid(out,binding.player);
            AuthenticationContext.write(out,binding.name);AuthenticationContext.write(out,binding.room);
            AuthenticationContext.write(out,binding.voiceKey);return bytes.toByteArray();
        }catch(IOException impossible){throw new IllegalStateException(impossible);}
    }
    private static PublicKey rsa(byte[] bytes) throws GeneralSecurityException {
        PublicKey key;
        try{key=KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(bytes));}
        catch(InvalidKeySpecException pkcs1){key=KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(
                der(0x30,join(ALGORITHM,der(3,join(new byte[]{0},bytes))))));}
        int bits=((RSAPublicKey)key).getModulus().bitLength();
        if(bits<2048 || bits>4096)throw new InvalidKeySpecException("RSA key size");return key;
    }
    private static final byte[] ALGORITHM=HexFormat.of().parseHex("300d06092a864886f70d0101010500");
    private static PrivateKey privateKey(byte[] bytes) throws GeneralSecurityException {
        try{return KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(bytes));}
        catch(InvalidKeySpecException pkcs1){return KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(
                der(0x30,join(new byte[]{2,1,0},ALGORITHM,der(4,bytes)))));}
    }
    private static byte[] pem(String text,String kind) {
        for(String prefix:List.of("","RSA ")) {
            String begin="-----BEGIN "+prefix+kind+"-----",end="-----END "+prefix+kind+"-----";
            if(text.startsWith(begin) && text.stripTrailing().endsWith(end))
                return Base64.getDecoder().decode(text.substring(begin.length(),text.lastIndexOf(end)).replaceAll("\\s", ""));
        }
        throw new IllegalArgumentException("Minecraft key encoding");
    }
    private static byte[] der(int tag,byte[] bytes) {
        if(bytes.length>8192)throw new IllegalArgumentException("Key size");
        byte[] size=bytes.length<128?new byte[]{(byte)bytes.length}:bytes.length<256?
                new byte[]{(byte)0x81,(byte)bytes.length}:new byte[]{(byte)0x82,(byte)(bytes.length>>>8),(byte)bytes.length};
        return join(new byte[]{(byte)tag},size,bytes);
    }
    private static byte[] join(byte[]... values) {
        var bytes=new ByteArrayOutputStream();for(byte[] value:values)bytes.writeBytes(value);return bytes.toByteArray();
    }
    private static byte[] sign(PrivateKey key,byte[] bytes) {
        try{Signature signature=Signature.getInstance("SHA256withRSA");signature.initSign(key);signature.update(bytes);return signature.sign();}
        catch(GeneralSecurityException invalid){throw new IllegalArgumentException("Identity signature",invalid);}
    }
    private static boolean verify(String algorithm,PublicKey key,byte[] bytes,byte[] proof) {
        try{Signature signature=Signature.getInstance(algorithm);signature.initVerify(key);signature.update(bytes);return signature.verify(proof);}
        catch(GeneralSecurityException invalid){return false;}
    }
    private static Issuers loadIssuers() {
        try(InputStream stream=IdentityProof.class.getResourceAsStream("/dev/eyecrasher/everywhere/core/mojang-publickeys.json")) {
            if(stream==null)throw new IOException("Minecraft issuer keys missing");
            JsonObject json=Wire.parse(new String(stream.readNBytes(16385),StandardCharsets.UTF_8));
            return new Issuers(roots(json,"playerCertificateKeys"),roots(json,"profilePropertyKeys"));
        }catch(IOException | GeneralSecurityException invalid){throw new ExceptionInInitializerError(invalid);}
    }
    private static List<PublicKey> roots(JsonObject json,String field) throws GeneralSecurityException {
        JsonArray keys=json.getAsJsonArray(field);if(keys.isEmpty() || keys.size()>8)throw new IllegalArgumentException("Issuer keys");
        List<PublicKey> values=new ArrayList<>();
        for(JsonElement key:keys)values.add(rsa(Wire.unbase64(Wire.string(key.getAsJsonObject(),"publicKey",1400),1024)));
        return List.copyOf(values);
    }
}
