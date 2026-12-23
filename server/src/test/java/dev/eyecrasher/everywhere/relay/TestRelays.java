package dev.eyecrasher.everywhere.relay;

import dev.eyecrasher.everywhere.core.TestClients;
import javax.net.ssl.SSLContext;

/** Mock authentication is constructor-injected and never part of relay.jar. */
public final class TestRelays {
    private TestRelays() {}
    public static RelayServer create(String host,int port,int udpPort,SSLContext tls) throws Exception {
        return create(host,port,host,udpPort,tls,false);
    }
    public static RelayServer create(String host,int port,String udpHost,int udpPort,SSLContext tls,boolean proxy) throws Exception {
        return create(host,port,udpHost,udpPort,tls,proxy,256);
    }
    public static RelayServer create(String host,int port,String udpHost,int udpPort,SSLContext tls,boolean proxy,int capacity) throws Exception {
        return create(host,port,udpHost,udpPort,tls,proxy,capacity,RelayServer.defaultReserve(capacity));
    }
    public static RelayServer create(String host,int port,String udpHost,int udpPort,SSLContext tls,boolean proxy,int capacity,int reserve) throws Exception {
        return create(host,port,udpHost,udpPort,tls,proxy,capacity,reserve,null);
    }
    static RelayServer create(String host,int port,String udpHost,int udpPort,SSLContext tls,boolean proxy,int capacity,int reserve,RelayServer.AccountVerifier verifier) throws Exception {
        return new RelayServer(host,port,udpHost,udpPort,tls,proxy,capacity,reserve,verifier,TestClients.TRANSPORT_ONLY);
    }
    public static void boards(RelayServer relay,java.util.List<java.net.URI> services) { relay.enableBoards(services); }
}
