package dev.eyecrasher.everywhere.fabric;

import dev.eyecrasher.everywhere.core.Wire;
import net.fabricmc.loader.api.FabricLoader;
import java.net.URI;
import java.nio.file.*;
import java.util.*;

final class EverywhereConfig {
    static final String DEFAULT_DIRECTORY = "https://158.178.153.219/route";
    /** Defaults saved by beta.3 and older; that server no longer exists. */
    private static final String RETIRED_DIRECTORY = "https://79.76.120.82/route";
    boolean enabled = true;
    boolean direct = true;
    boolean udp = true;
    String relay = "wss://158.178.153.219/voice";
    String directory = DEFAULT_DIRECTORY;
    List<String> backupDirectories = List.of("https://134.98.140.201/route", "https://141.148.239.42/route", "https://158.179.207.22/route");
    private static Path path() { return FabricLoader.getInstance().getConfigDir().resolve("plasmo-everywhere.json"); }
    static EverywhereConfig load() {
        try {
            if (Files.exists(path())) {
                if (Files.size(path()) > 8192) throw new IllegalArgumentException("Config too large");
                EverywhereConfig config = Wire.GSON.fromJson(Files.readString(path()), EverywhereConfig.class);
                if (config == null || config.relay == null) throw new IllegalArgumentException("Config empty");
                if (RETIRED_DIRECTORY.equals(config.directory)) {
                    EverywhereConfig current = new EverywhereConfig();
                    config.directory = current.directory; config.relay = current.relay; config.backupDirectories = current.backupDirectories;
                    config.save();
                }
                return config;
            }
        } catch (Exception e) { EverywhereMod.LOG.warn("Cannot read Everywhere config; using defaults"); }
        EverywhereConfig config = new EverywhereConfig(); config.save(); return config;
    }
    List<URI> directoryUris() {
        // A custom legacy directory is an explicit override. Never send its rooms to our defaults.
        if (directory == null || directory.isBlank()) return List.of();
        LinkedHashSet<URI> urls = new LinkedHashSet<>(); urls.add(URI.create(directory));
        if (DEFAULT_DIRECTORY.equals(directory) && backupDirectories != null)
            backupDirectories.stream().filter(Objects::nonNull).filter(s -> !s.isBlank()).limit(3)
                    .map(URI::create).forEach(urls::add);
        return List.copyOf(urls);
    }
    void save() {
        try { Files.writeString(path(), Wire.GSON.toJson(this)); }
        catch (Exception e) { EverywhereMod.LOG.warn("Cannot save Everywhere config"); }
    }
}
