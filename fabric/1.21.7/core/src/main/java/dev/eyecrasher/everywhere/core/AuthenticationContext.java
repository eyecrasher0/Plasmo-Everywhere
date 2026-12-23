package dev.eyecrasher.everywhere.core;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;

/** A node cannot choose the Minecraft login hash. The client adds fresh entropy. */
public final class AuthenticationContext {
    public static final int VERSION = 2;
    public static final String HEADER="X-Everywhere-Protocol",HEADER_VALUE=Integer.toString(VERSION);
    private AuthenticationContext() {}

    public static String serverId(String challenge, byte[] nonce, UUID session,
                                  UUID account, UUID player, String name, String room, String key) {
        if (challenge == null || !challenge.matches("[a-f0-9]{40}") || nonce.length != 32
                || name == null || !name.matches("[A-Za-z0-9_]{1,16}")
                || room == null || !room.matches("[a-f0-9]{64}")
                || key == null || key.length() > 128)
            throw new IllegalArgumentException("Authentication context");
        try {
            var bytes = new ByteArrayOutputStream();
            var out = new DataOutputStream(bytes);
            write(out, "Plasmo Everywhere / Minecraft session authentication / v2");
            write(out, challenge); out.write(nonce);
            uuid(out, session); uuid(out, account); uuid(out, player);
            write(out, name); write(out, room); write(out, key);
            // Mojang accepts at most 40 characters. Truncating SHA-256 leaves 160 bits;
            // this is a domain-separated login identifier, not an encryption key.
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray());
            return HexFormat.of().formatHex(Arrays.copyOf(hash, 20));
        } catch (IOException | GeneralSecurityException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
    static void uuid(DataOutputStream out, UUID id) throws IOException {
        out.writeLong(id.getMostSignificantBits()); out.writeLong(id.getLeastSignificantBits());
    }
    static void write(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length); out.write(bytes);
    }
}
