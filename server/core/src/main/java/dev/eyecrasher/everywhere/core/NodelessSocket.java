package dev.eyecrasher.everywhere.core;

import com.google.gson.JsonObject;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Stands in for a node connection. Control messages stay in this process and audio has nowhere to go. */
final class NodelessSocket implements WebSocket {
    private final Consumer<JsonObject> control;
    private volatile boolean closed;
    NodelessSocket(Consumer<JsonObject> control) { this.control=control; }
    @Override public CompletableFuture<WebSocket> sendText(CharSequence data,boolean last) {
        if(closed)return CompletableFuture.failedFuture(new java.io.IOException("Closed"));
        control.accept(Wire.parse(data.toString()));return CompletableFuture.completedFuture(this);
    }
    @Override public CompletableFuture<WebSocket> sendBinary(ByteBuffer data,boolean last) { return CompletableFuture.completedFuture(this); }
    @Override public CompletableFuture<WebSocket> sendPing(ByteBuffer message) { return CompletableFuture.completedFuture(this); }
    @Override public CompletableFuture<WebSocket> sendPong(ByteBuffer message) { return CompletableFuture.completedFuture(this); }
    @Override public CompletableFuture<WebSocket> sendClose(int code,String reason) { closed=true;return CompletableFuture.completedFuture(this); }
    @Override public void request(long n) {}
    @Override public String getSubprotocol() { return ""; }
    @Override public boolean isOutputClosed() { return closed; }
    @Override public boolean isInputClosed() { return closed; }
    @Override public void abort() { closed=true; }
}
