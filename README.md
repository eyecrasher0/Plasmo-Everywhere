# Plasmo Everywhere

A client-side addon for Plasmo Voice that lets nearby players talk on Minecraft servers without a voice chat plugin. Nothing needs to be installed on the Minecraft server.

Download from [CurseForge](https://www.curseforge.com/minecraft/mc-mods/plasmo-everywhere) or [GitHub](https://github.com/eyecrasher0/Plasmo-Everywhere/releases).

## Requirements

Choose the JAR for your Minecraft version and loader: **Fabric, Forge or NeoForge**. Install the matching **Plasmo Voice** client. Fabric also requires Fabric API. Available combinations are listed with the release files.

Use the Java runtime required by your Minecraft version. Builds for Minecraft releases through 1.20.4 require Java 17 or later.

## Installation and use

Put the Plasmo Everywhere JAR and its dependencies in your `mods` folder. Everyone you want to talk to needs the addon and Plasmo Voice installed. Use the same, newest version on every client: versions before 1.0.0-beta.4 are not supported.

Join the same Minecraft server. Voice connects automatically, including nearby player discovery across different server addresses when both players use compatible builds. Use the normal Plasmo Voice controls for your microphone, push-to-talk and volume. Open **Esc → Everywhere** to check the connection, see how each nearby player is reached and why, or reconnect. When a newer version is released, the game shows a notice and the menu gets a download button.

The number of players on the Minecraft server does not matter. Each player can talk with up to 24 of the nearest players at the same time.

The addon automatically selects a low-latency relay. Players connected through different project relays can still talk together. It tries to connect players directly and uses a relay when a direct connection is unavailable. Servers with their own Plasmo Voice setup take priority automatically.

If no project relay can be reached, players find each other through public message services (EMQX, HiveMQ and two Nostr relays) and public STUN servers. In this mode voice works only between players who can connect directly; the menu shows it. The mod keeps looking for a relay and returns to it automatically.

Direct connections reveal your IP to peers. Relays process temporary player and world data for discovery. Licensed voice keys are independently verified. If Mojang’s player certificates are unavailable, the relay checks the account login instead, and the menu says so. Offline-mode accounts work too, but cannot be fully authenticated on first contact.

Introductions sent through public services are encrypted and can be opened only by someone who sees both players on the same Minecraft server. Voice and your network address are never sent there in readable form. As with any website, the service operator sees the IP address that connects to it. Public services are contacted only when the relays are unreachable.

Relay statistics are anonymous totals: the number of sessions, their length and how they ended, and how many player connections were direct or relayed. They contain no names, addresses or server details.

## Build

Each `<loader>/<minecraft-version>/` folder is a standalone Gradle project. Use its Gradle wrapper and a compatible JDK. For example, with Java 25:

```sh
cd fabric/26.4
./gradlew build
```

The client JAR is written to that folder’s `build/libs/`. Choose the JAR without `sources`, `thin` or `dev` in its name.

The backend is built separately in `server/` with Java 21 and `./gradlew build`.
Run `python3 tools/verify_shared_core.py` to check that all projects use the same protocol sources.

## License

[GPL-3.0-only](LICENSE).
