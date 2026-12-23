package dev.eyecrasher.everywhere.core;

import java.net.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import javax.net.ssl.SSLContext;

/** Transport fixtures only. Security tests use real validation or a synthetic issuer. */
public final class TestClients {
    public static final IdentityPolicy TRANSPORT_ONLY=(binding,proof,claim) ->
            CompletableFuture.completedFuture(new IdentityPolicy.Decision(true,claim));
    private TestClients() {}
    public static VoiceClient create(URI uri,SSLContext tls,VoiceClient.Identity id,boolean direct,boolean udp,
                                     VoiceClient.Authenticator auth,VoiceClient.Listener listener) throws Exception {
        return create(uri,tls,id,direct,udp,auth,listener,List.of());
    }
    public static VoiceClient create(URI uri,SSLContext tls,VoiceClient.Identity id,boolean direct,boolean udp,
                                     VoiceClient.Authenticator auth,VoiceClient.Listener listener,List<NetworkDirectory.Probe> probes) throws Exception {
        return create(uri,tls,id,direct,udp,auth,listener,probes,(VoiceClient.Resumption)null);
    }
    public static VoiceClient create(URI uri,SSLContext tls,VoiceClient.Identity id,boolean direct,boolean udp,
                                     VoiceClient.Authenticator auth,VoiceClient.Listener listener,List<NetworkDirectory.Probe> probes,VoiceClient.Resumption previous) throws Exception {
        return create(uri,tls,id,direct,udp,auth,listener,probes,previous,new ConnectionTrace());
    }
    public static VoiceClient create(URI uri,SSLContext tls,VoiceClient.Identity id,boolean direct,boolean udp,
                                     VoiceClient.Authenticator auth,VoiceClient.Listener listener,List<NetworkDirectory.Probe> probes,
                                     VoiceClient.Resumption previous,ConnectionTrace trace) throws Exception {
        return new VoiceClient(uri,tls,id,direct,udp,auth,listener,probes,udp?new DatagramSocket():null,previous,true,trace,TRANSPORT_ONLY);
    }
    static VoiceClient create(URI uri,SSLContext tls,VoiceClient.Identity id,boolean direct,boolean udp,
                              VoiceClient.Authenticator auth,VoiceClient.Listener listener,List<NetworkDirectory.Probe> probes,DatagramSocket socket) throws Exception {
        return create(uri,tls,id,direct,udp,auth,listener,probes,socket,false);
    }
    static VoiceClient create(URI uri,SSLContext tls,VoiceClient.Identity id,boolean direct,boolean udp,
                              VoiceClient.Authenticator auth,VoiceClient.Listener listener,List<NetworkDirectory.Probe> probes,DatagramSocket socket,boolean routes) throws Exception {
        return new VoiceClient(uri,tls,id,direct,udp,auth,listener,probes,socket,null,routes,new ConnectionTrace(),TRANSPORT_ONLY);
    }
}
