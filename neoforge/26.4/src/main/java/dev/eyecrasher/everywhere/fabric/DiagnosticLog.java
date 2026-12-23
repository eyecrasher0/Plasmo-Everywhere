package dev.eyecrasher.everywhere.fabric;

import dev.eyecrasher.everywhere.core.ConnectionTrace;
import dev.eyecrasher.everywhere.core.BuildVersion;
import dev.eyecrasher.everywhere.core.Wire;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Only sanitized events enter this bounded local writer. Network and game threads never wait for disk. */
final class DiagnosticLog implements AutoCloseable {
    static final long MAX_BYTES=4L*1024*1024;
    private final Path file;
    private final String run=UUID.randomUUID().toString().substring(0,8);
    private final AtomicLong dropped=new AtomicLong();
    private final ThreadPoolExecutor writer=new ThreadPoolExecutor(1,1,0,TimeUnit.MILLISECONDS,new ArrayBlockingQueue<>(1024), task -> {
        Thread thread=new Thread(task,"everywhere-diagnostic-log"); thread.setDaemon(true); return thread;
    },new ThreadPoolExecutor.AbortPolicy());
    private volatile boolean failed;
    private String build;
    DiagnosticLog(Path folder) { file=folder.resolve("connection.log"); }
    void append(ConnectionTrace.Event event) {
        long queued=System.nanoTime();
        try { writer.execute(() -> write(event,queued)); }
        catch(RejectedExecutionException ignored) { dropped.incrementAndGet(); }
    }
    private void write(ConnectionTrace.Event event,long queued) {
        if(failed) { dropped.incrementAndGet(); return; }
        try {
            if(build==null) {
                build="unknown";
                try(var input=DiagnosticLog.class.getResourceAsStream("/META-INF/plasmo-everywhere/build.json")) {
                    if(input!=null) {
                        byte[] bytes=input.readNBytes(512*1024+1);
                        if(bytes.length<=512*1024)build=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
                    }
                }
            }
            byte[] line=(Wire.GSON.toJson(Map.of("schema",2,"modVersion",BuildVersion.VERSION,"build",build,
                    "utc",Instant.now().toString(),"run",run,"writerLagMillis",Math.max(0,TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-queued)),
                    "queuedEvents",writer.getQueue().size(),"droppedEvents",dropped.get(),
                    "event",event))+"\n").getBytes(StandardCharsets.UTF_8);
            Files.createDirectories(file.getParent());
            if(Files.exists(file) && Files.size(file)+line.length>MAX_BYTES) {
                for(int n=2;n>=1;n--) {
                    Path previous=file.resolveSibling(n==1?"connection.previous.log":"connection.previous."+n+".log");
                    if(Files.exists(previous))Files.move(previous,file.resolveSibling("connection.previous."+(n+1)+".log"),StandardCopyOption.REPLACE_EXISTING);
                }
                Files.move(file,file.resolveSibling("connection.previous.log"),StandardCopyOption.REPLACE_EXISTING);
            }
            Files.write(file,line,StandardOpenOption.CREATE,StandardOpenOption.APPEND);
        } catch(Exception error) {
            failed=true; dropped.incrementAndGet();
            EverywhereMod.LOG.warn("Local connection log unavailable: {}",error.getClass().getSimpleName());
        }
    }
    long dropped() { return dropped.get(); }
    boolean writeFailed() { return failed; }
    @Override public void close() {
        writer.shutdown();
        try { if(!writer.awaitTermination(1,TimeUnit.SECONDS))writer.shutdownNow(); }
        catch(InterruptedException error) { Thread.currentThread().interrupt(); writer.shutdownNow(); }
    }
}
