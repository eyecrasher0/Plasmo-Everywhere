package dev.eyecrasher.everywhere.relay;

import com.google.gson.*;
import dev.eyecrasher.everywhere.core.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.security.KeyPair;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

/** Real sockets, production identity decisions, synthetic issuer/registry only. */
public final class IdentitySecurityTest {
    private static final String ROOM="e".repeat(64),DIM="minecraft:overworld";
    private static final VoiceClient.Authenticator OFFLINE=hash -> CompletableFuture.completedFuture(false);
    private static final class Sink implements VoiceClient.Listener {
        final BlockingQueue<byte[]> audio=new LinkedBlockingQueue<>();
        public void audio(VoiceClient.PeerInfo peer,long sequence,int distance,byte[] opus,boolean end){if(!end)audio.add(opus);}
    }
    public static void main(String[] args) throws Exception {
        productionOfflinePair();claimedRegisteredUuid();accountProofBinding();federatedAccounts(false);federatedAccounts(true);
        maliciousNode("valid");maliciousNode("key");maliciousNode("stripped");maliciousNode("attested");
        certificateOutage(false);certificateOutage(true);
        System.out.println("Identity security: production offline audio, registered UUID claim rejection, mixed accounts, licensed offline mapping, independent relay-key and downgrade rejection passed");
    }
    private static void accountProofBinding() throws Exception {
        IdentityFixtures fixtures=new IdentityFixtures();UUID owner=fixtures.account("AliasOwner"),other=fixtures.account("OtherOwner");
        // No extra simulated hasJoined constraint: the certificate policy itself
        // must bind the account field used by verified reconnection and ownership.
        try(RelayServer relay=new RelayServer("127.0.0.1",0,"127.0.0.1",0,null,false,8,0,null,fixtures.policy)) {
            URI uri=start(relay);UUID player=Wire.offlineUuid("AliasOwner");
            try(VoiceClient invalid=fixtures.client(uri,identity(player,"AliasOwner",other),false,false,fixtures.authenticator(owner),new Sink())) {
                rejects(invalid,"Valid certificate claimed a different account field");
            }
            try(VoiceClient valid=fixtures.client(uri,identity(player,"AliasOwner",owner),false,false,fixtures.authenticator(owner),new Sink())) {
                valid.connect().get(5,TimeUnit.SECONDS);
                require(valid.diagnostics().verified(),"Certificate-only production verification rejected its owner");
            }
        }
    }
    private static void federatedAccounts(boolean direct) throws Exception {
        IdentityFixtures fixtures=new IdentityFixtures();UUID a=fixtures.account("MeshOwnerA"),b=fixtures.account("MeshOwnerB");
        String roomA="a".repeat(64),roomB="b".repeat(64),key=HexFormat.of().formatHex(Wire.random(32));
        RelayServer first=new RelayServer("127.0.0.1",0,"127.0.0.1",0,null,false,8,0,fixtures::joined,fixtures.policy);
        RelayServer second=new RelayServer("127.0.0.1",0,"127.0.0.1",0,null,false,8,0,fixtures::joined,fixtures.policy);
        try {
            URI ua=start(first),ub=start(second);
            first.enableFederation(new Federation.Config("identity-test","node-a",key,Map.of("node-b",URI.create(ub.toString().replace("/voice","/federation")))));
            second.enableFederation(new Federation.Config("identity-test","node-b",key,Map.of("node-a",URI.create(ua.toString().replace("/voice","/federation")))));
            Sink sa=new Sink(),sb=new Sink();
            try(VoiceClient ca=fixtures.client(ua,new VoiceClient.Identity(a,"MeshOwnerA",a,"MeshOwnerA",roomA,DIM),direct,direct,fixtures.authenticator(a),sa);
                VoiceClient cb=fixtures.client(ub,new VoiceClient.Identity(b,"MeshOwnerB",b,"MeshOwnerB",roomB,DIM),direct,direct,fixtures.authenticator(b),sb)) {
                ca.connect().get(5,TimeUnit.SECONDS);cb.connect().get(5,TimeUnit.SECONDS);
                String world=WorldPresence.fingerprint(123,DIM);
                var pa=new WorldPresence.Point(1,0,80,0);var pb=new WorldPresence.Point(2,3,80,0);
                ca.nearby(Set.of(b),new WorldPresence.Snapshot(a,DIM,world,100,pa,Map.of(b,pb)));
                cb.nearby(Set.of(a),new WorldPresence.Snapshot(b,DIM,world,101,pb,Map.of(a,pa)));
                await(() -> ca.peers().size()==1 && cb.peers().size()==1,"Certified cross-node/cross-address discovery");
                require(ca.peers().iterator().next().verified() && cb.peers().iterator().next().verified(),"Federation lost independent identity proof");
                if(direct)await(() -> ca.peers().iterator().next().direct() && cb.peers().iterator().next().direct(),"Certified P2P path");
                ca.sendAudio(Set.of(b),0,16,new byte[]{1,7},false);cb.sendAudio(Set.of(a),0,16,new byte[]{8,2},false);
                require(Arrays.equals(sb.audio.poll(3,TimeUnit.SECONDS),new byte[]{1,7}) && Arrays.equals(sa.audio.poll(3,TimeUnit.SECONDS),new byte[]{8,2}),"Certified mesh audio");
                // Subsequent federation members omit the certificate. Losing and
                // rediscovering proximity must still use the original cached proof.
                ca.nearby(Set.of());cb.nearby(Set.of());await(() -> ca.peers().isEmpty() && cb.peers().isEmpty(),"Certified mesh withdrawal");
                ca.nearby(Set.of(b),new WorldPresence.Snapshot(a,DIM,world,103,pa,Map.of(b,pb)));
                cb.nearby(Set.of(a),new WorldPresence.Snapshot(b,DIM,world,104,pb,Map.of(a,pa)));
                await(() -> ca.peers().size()==1 && cb.peers().size()==1,"Certificate cache after member updates");
                ca.sendAudio(Set.of(b),1,16,new byte[]{3,9},false);
                require(Arrays.equals(sb.audio.poll(3,TimeUnit.SECONDS),new byte[]{3,9}),"Cached certificate stopped voice");
            }
            System.out.println("Certified federation passed: direct="+direct+", cross-address=true, proofCache=true, bidirectionalAudio=true");
        }finally{first.close();second.close();}
    }
    private static VoiceClient.Identity identity(UUID player,String name,UUID account){return new VoiceClient.Identity(player,name,account,name,ROOM,DIM);}
    private static URI start(RelayServer relay) throws Exception {
        relay.start();await(() -> relay.getPort()>0,"Relay start");return URI.create("ws://127.0.0.1:"+relay.getPort()+"/voice");
    }
    private static void productionOfflinePair() throws Exception {
        // This test deliberately uses the default constructors and official policy.
        // Canonical offline players need no HTTP registry or account service.
        try(RelayServer relay=new RelayServer("127.0.0.1",0,0,null)) {
            URI uri=start(relay);UUID a=Wire.offlineUuid("OfflineAlpha"),b=Wire.offlineUuid("OfflineBeta");Sink sa=new Sink(),sb=new Sink();
            try(VoiceClient ca=new VoiceClient(uri,null,identity(a,"OfflineAlpha",a),false,false,OFFLINE,sa);
                VoiceClient cb=new VoiceClient(uri,null,identity(b,"OfflineBeta",b),false,false,OFFLINE,sb)) {
                ca.connect().get(5,TimeUnit.SECONDS);cb.connect().get(5,TimeUnit.SECONDS);
                ca.nearby(Set.of(b));cb.nearby(Set.of(a));await(() -> ca.peers().size()==1 && cb.peers().size()==1,"Production offline discovery");
                ca.sendAudio(Set.of(b),0,16,new byte[]{1,2,3},false);
                require(Arrays.equals(sb.audio.poll(3,TimeUnit.SECONDS),new byte[]{1,2,3}),"Production offline voice");
                ca.nearby(Set.of());cb.nearby(Set.of());await(() -> ca.peers().isEmpty() && cb.peers().isEmpty(),"Withdrawal");
                ca.nearby(Set.of(b));cb.nearby(Set.of(a));await(() -> ca.peers().size()==1 && cb.peers().size()==1,"Proof retained on re-entry");
                require(ca.peers().stream().noneMatch(VoiceClient.PeerInfo::verified),"Offline identity became verified");
            }
        }
    }
    private static void claimedRegisteredUuid() throws Exception {
        IdentityFixtures fixtures=new IdentityFixtures();UUID owner=fixtures.account("PremiumOwner");
        UUID witness=Wire.offlineUuid("OfflineWitness");Sink so=new Sink(),sw=new Sink();
        try(RelayServer relay=new RelayServer("127.0.0.1",0,"127.0.0.1",0,null,false,8,0,fixtures::joined,fixtures.policy)) {
            URI uri=start(relay);
            try(VoiceClient attacker=fixtures.client(uri,identity(owner,"PremiumOwner",owner),false,false,OFFLINE,new Sink());
                VoiceClient observer=fixtures.client(uri,identity(witness,"OfflineWitness",witness),false,false,OFFLINE,sw)) {
                observer.connect().get(5,TimeUnit.SECONDS);
                rejects(attacker,"Unverified client claimed a free registered UUID");
                require(relay.health().get("connections").getAsInt()==1,"Rejected UUID occupied a slot");
                try(VoiceClient licensed=fixtures.client(uri,identity(owner,"PremiumOwner",owner),false,false,fixtures.authenticator(owner),so)) {
                    licensed.connect().get(5,TimeUnit.SECONDS);licensed.nearby(Set.of(witness));observer.nearby(Set.of(owner));
                    await(() -> observer.peers().size()==1 && licensed.peers().size()==1,"Mixed licensed/offline discovery");
                    require(observer.peers().iterator().next().verified(),"License proof was not independently checked");
                    observer.sendAudio(Set.of(owner),1,16,new byte[]{7,8},false);
                    require(Arrays.equals(so.audio.poll(3,TimeUnit.SECONDS),new byte[]{7,8}),"Mixed accounts lost voice");
                }
            }
            await(() -> relay.health().get("connections").getAsInt()==0,"Mixed-account cleanup");
            UUID offlinePlayer=Wire.offlineUuid("PremiumOwner");
            try(VoiceClient licensed=fixtures.client(uri,identity(offlinePlayer,"PremiumOwner",owner),false,false,fixtures.authenticator(owner),new Sink())) {
                licensed.connect().get(5,TimeUnit.SECONDS);
                require(relay.health().get("verifiedConnections").getAsInt()==1,"License on offline Minecraft server lost verification");
            }
        }
    }
    /** Mojang's certificate service is down: the node checks the login itself and nobody is refused. */
    private static void certificateOutage(boolean mesh) throws Exception {
        IdentityFixtures fixtures=new IdentityFixtures();UUID owner=fixtures.account("CertlessOwner"),stranger=fixtures.account("OtherPremium");
        UUID friend=Wire.offlineUuid("OfflineFriend");String key=HexFormat.of().formatHex(Wire.random(32));Sink so=new Sink(),sf=new Sink();
        RelayServer first=new RelayServer("127.0.0.1",0,"127.0.0.1",0,null,false,8,0,fixtures::joined,fixtures.policy);
        RelayServer second=mesh?new RelayServer("127.0.0.1",0,"127.0.0.1",0,null,false,8,0,fixtures::joined,fixtures.policy):null;
        try {
            URI ua=start(first),ub=mesh?start(second):ua;
            if(mesh) {
                first.enableFederation(new Federation.Config("outage-test","node-a",key,Map.of("node-b",URI.create(ub.toString().replace("/voice","/federation")))));
                second.enableFederation(new Federation.Config("outage-test","node-b",key,Map.of("node-a",URI.create(ua.toString().replace("/voice","/federation")))));
            }
            VoiceClient.Authenticator source=fixtures.authenticator(owner);
            VoiceClient.Authenticator noCertificate=new VoiceClient.Authenticator() {
                public CompletableFuture<Boolean> authenticate(String hash){return source.authenticate(hash);}
                public CompletableFuture<JsonObject> proof(IdentityProof.Binding binding,String hash){return CompletableFuture.failedFuture(new java.io.IOException("certificate service"));}
            };
            // Claims a login that Mojang never saw: the node must refuse it.
            try(VoiceClient liar=fixtures.client(ua,identity(stranger,"OtherPremium",stranger),false,false,hash -> CompletableFuture.completedFuture(true),new Sink())) {
                rejects(liar,"A login unknown to Mojang was attested");
            }
            try(VoiceClient licensed=fixtures.client(ua,identity(owner,"CertlessOwner",owner),false,false,noCertificate,so);
                VoiceClient offline=fixtures.client(ub,identity(friend,"OfflineFriend",friend),false,false,OFFLINE,sf)) {
                licensed.connect().get(5,TimeUnit.SECONDS);offline.connect().get(5,TimeUnit.SECONDS);
                require(licensed.accountStatus().equals("node") && !licensed.diagnostics().verified(),"Attested account was presented as a certificate");
                require(first.health().get("verifiedConnections").getAsInt()==1,"Attested account lost its slot priority");
                licensed.nearby(Set.of(friend));offline.nearby(Set.of(owner));
                await(() -> licensed.paths().size()==1 && offline.paths().size()==1,"Attested discovery");
                require(offline.paths().get(0).account().equals("node") && !offline.peers().iterator().next().verified(),"Peer hides that only the node checked the account");
                require(licensed.paths().get(0).account().equals("none"),"Offline player gained account status");
                licensed.sendAudio(Set.of(friend),0,16,new byte[]{4,2},false);offline.sendAudio(Set.of(owner),0,16,new byte[]{2,4},false);
                require(Arrays.equals(sf.audio.poll(3,TimeUnit.SECONDS),new byte[]{4,2}) && Arrays.equals(so.audio.poll(3,TimeUnit.SECONDS),new byte[]{2,4}),"Voice during certificate outage");
            }
        }finally{first.close();if(second!=null)second.close();}
        System.out.println("Certificate outage passed: mesh="+mesh+", login checked by node, honest status, bidirectionalAudio=true");
    }
    private static void maliciousNode(String mode) throws Exception {
        IdentityFixtures fixtures=new IdentityFixtures();UUID owner=fixtures.account("PeerOwner"),self=fixtures.account("Listener");
        UUID session=UUID.randomUUID(),peerSession=UUID.randomUUID();KeyPair real=PeerCrypto.keyPair(),replacement=PeerCrypto.keyPair();
        String realKey=Wire.base64(real.getPublic().getEncoded()),fakeKey=Wire.base64(replacement.getPublic().getEncoded());
        JsonObject proof=fixtures.proof(owner,new IdentityProof.Binding(peerSession,owner,"PeerOwner",ROOM,realKey));
        AtomicInteger sends=new AtomicInteger(),binary=new AtomicInteger();AtomicReference<String> login=new AtomicReference<>();
        WebSocketServer node=new WebSocketServer(new InetSocketAddress("127.0.0.1",0),1,List.of(new BoundedRelayDraft())) {
            public void onStart() {}
            public void onOpen(WebSocket ws,ClientHandshake handshake) {
                JsonObject message=Wire.message("challenge");message.addProperty("protocol",1);message.addProperty("authentication",2);
                message.addProperty("challenge","f".repeat(40));message.addProperty("session",session.toString());send(ws,message);
            }
            public void onMessage(WebSocket ws,String text) {
                JsonObject request=Wire.parse(text);String type=request.get("type").getAsString();
                if(type.equals("join")) {
                    JsonObject welcome=Wire.message("welcome");welcome.addProperty("session",session.toString());
                    welcome.addProperty("udpKey",Wire.base64(Wire.random(32)));welcome.addProperty("udpPort",24454);
                    welcome.addProperty("verified",true);welcome.addProperty("identity",1);send(ws,welcome);
                } else if(type.equals("nearby") && sends.getAndIncrement()==0) {
                    JsonObject identity=Wire.message("identity");identity.addProperty("session",peerSession.toString());identity.addProperty("player",owner.toString());
                    identity.addProperty("name","PeerOwner");identity.addProperty("room",ROOM);identity.addProperty("key",mode.equals("valid")?realKey:fakeKey);
                    identity.addProperty("verified",!mode.equals("stripped"));
                    if(!mode.equals("stripped") && !mode.equals("attested"))identity.add("proof",proof);send(ws,identity);
                    JsonObject peer=identity.deepCopy();peer.remove("proof");peer.remove("room");peer.remove("type");
                    JsonArray peers=new JsonArray();peers.add(peer);JsonObject list=Wire.message("peers");list.add("peers",peers);send(ws,list);
                }
            }
            public void onMessage(WebSocket ws,ByteBuffer data){binary.incrementAndGet();}
            public void onClose(WebSocket ws,int code,String reason,boolean remote) {}
            public void onError(WebSocket ws,Exception error) {}
            private void send(WebSocket ws,JsonObject message){ws.send(Wire.GSON.toJson(message));}
        };
        node.setDaemon(true);node.start();await(() -> node.getPort()>0,"Synthetic malicious node start");
        VoiceClient.Authenticator source=fixtures.authenticator(self);
        VoiceClient.Authenticator auth=new VoiceClient.Authenticator() {
            public CompletableFuture<Boolean> authenticate(String hash){login.set(hash);return source.authenticate(hash);}
            public CompletableFuture<JsonObject> proof(IdentityProof.Binding binding,String hash){return source.proof(binding,hash);}
        };
        try(VoiceClient client=fixtures.client(URI.create("ws://127.0.0.1:"+node.getPort()+"/voice"),identity(self,"Listener",self),false,false,auth,new Sink())) {
            client.nearby(Set.of(owner));client.connect().get(5,TimeUnit.SECONDS);
            await(() -> client.connectionTrace().snapshot().stream().anyMatch(event -> event.stage().equals("PEER_IDENTITY")),"Peer identity decision");
            if(mode.equals("valid")) {
                await(() -> client.peers().size()==1,"Positive peer-proof control");
                require(client.peers().iterator().next().verified(),"Valid issuer not accepted");
            }else if(mode.equals("attested")) {
                // The deliberate fallback: such a peer may be heard, but is never shown as certificate-verified.
                await(() -> client.peers().size()==1 && client.paths().size()==1,"Node-attested peer");
                require(!client.peers().iterator().next().verified() && client.paths().get(0).account().equals("node"),"Node claim displayed as an independent certificate");
            }else {
                require(client.peers().isEmpty(),"Malicious node accepted: "+mode);
                client.sendAudio(Set.of(owner),3,16,new byte[]{9,9},false);
                require(binary.get()==0 && client.networkStats().relayedVoicePackets()==0,"Audio leaked to rejected peer: "+mode);
            }
            require(login.get()!=null && !login.get().equals("f".repeat(40)),"Node chose raw joinServer hash");
        }finally{node.stop(1000);}
    }
    private static void rejects(VoiceClient client,String message) throws Exception {
        try{client.connect().get(5,TimeUnit.SECONDS);}catch(ExecutionException expected){return;}throw new AssertionError(message);
    }
    private static void await(BooleanSupplier condition,String message) throws Exception {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5);while(!condition.getAsBoolean()){
            if(System.nanoTime()>deadline)throw new AssertionError(message);Thread.sleep(10);
        }
    }
    private static void require(boolean value,String message){if(!value)throw new AssertionError(message);}
}
