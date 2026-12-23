package dev.eyecrasher.everywhere.relay;

import dev.eyecrasher.everywhere.core.*;
import java.net.URI;
import java.net.http.HttpClient;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

/** Lets players on a node meet players who can reach only the public message services. */
final class PublicBoards implements AutoCloseable {
    private final HttpClient http=MessageBoard.client();
    private final ScheduledExecutorService clock=Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread=new Thread(task,"everywhere-boards");thread.setDaemon(true);return thread;
    });
    private final List<MessageBoard> boards=new ArrayList<>();
    /** The same post arrives through several services; players need it once. */
    private final Map<String,Boolean> recent=new LinkedHashMap<>() {
        @Override protected boolean removeEldestEntry(Map.Entry<String,Boolean> eldest) { return size()>2048; }
    };
    private final RateLimit outgoing=new RateLimit(20,60);

    PublicBoards(List<URI> services,BiConsumer<String,byte[]> receiver) {
        if(services.isEmpty() || services.size()>8)throw new IllegalArgumentException("Public services");
        for(URI service:services) {
            MessageBoard board=MessageBoard.open(service,http,clock,(topic,data) -> { if(fresh(topic,data))receiver.accept(topic,data); });
            board.subscribe(null);boards.add(board);
        }
    }
    private synchronized boolean fresh(String topic,byte[] data) {
        return recent.put(topic+Wire.base64(Arrays.copyOf(data,Math.min(28,data.length))),true)==null;
    }
    void publish(String topic,byte[] data) {
        if(!outgoing.take())return;
        fresh(topic,data); // Our own post comes back from every service.
        clock.execute(() -> boards.forEach(board -> board.publish(topic,data)));
    }
    int ready() { return (int)boards.stream().filter(MessageBoard::ready).count(); }
    @Override public void close() { boards.forEach(MessageBoard::close);clock.shutdownNow(); }
}
