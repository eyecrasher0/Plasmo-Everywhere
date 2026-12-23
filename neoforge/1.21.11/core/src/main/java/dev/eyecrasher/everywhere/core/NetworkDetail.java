package dev.eyecrasher.everywhere.core;

import java.net.*;
import java.nio.channels.*;
import java.util.*;

/** Structured local observations. No arbitrary strings, raw addresses or packet contents. */
public final class NetworkDetail {
    public enum Field {
        PEER, LOCAL, REMOTE, MAPPED, SOURCE, TARGET, TRANSPORT, OPERATION, REASON, ROUTE,
        COUNT, BYTES, CHECKS, REPLIES, EXPIRED, CONFIRMED, RTT_MS, ATTEMPTS, FAILURES,
        IPV4, IPV6, GATEWAYS, UDP_MAPPINGS, TCP_MAPPINGS, MAPPING_VARIES, REUSE_ADDRESS,
        REUSE_PORT, SHARED_PORT, REQUIRED_SHARED_PORT, PREFERRED_PORT, ACTUAL_PORT,
        DIRECT_ENABLED, UDP_ENABLED, VERIFIED, READY, PENDING, DROPPED, SENT, RECEIVED,
        DIRECT_UDP, DIRECT_TCP, RELAY, UDP_BOUND, TCP_READY, MTU, INTERFACE, UP, LOOPBACK,
        VIRTUAL, POINT_TO_POINT, MULTICAST, PREFIX, JAVA, PLATFORM, PREFER_IPV4,
        PREFER_IPV6, NODE, METHOD, RESULT_CODE, LIFETIME, CHANGED, LIMIT, SUPPRESSED,
        STUN_REQUESTS, STUN_REPLIES, UDP_RECEIVED, UDP_SENT, UDP_SEND_FAILURES,
        UNKNOWN_PEER, UNEXPECTED_SOURCE, AUTH_REJECTED, RATE_REJECTED, MALFORMED,
        TCP_CANDIDATES, UDP_CANDIDATES, QUEUED, EPOCH, SINCE_CHECK_MS, SINCE_REPLY_MS,
        AUDIO_RECEIVED, AUDIO_BYTES, AUDIO_END, INVALID_AUDIO, SOCKS_PROXY, HTTP_PROXY, HTTPS_PROXY,
        SYSTEM_PROXY, IPV6_SYSTEM, CRYPTO_WRONG_SESSION, CRYPTO_AUTH_FAILURES, CRYPTO_REPLAY,
        INTERFACE_KIND, REUSE_PORT_SUPPORTED, PREDICTED, PREDICTED_CHECKS, PREDICTED_REPLIES,
        IPV6_PAUSED, PAUSED_DESTINATIONS
    }
    public enum Tag {
        UDP, TCP, LAN, WSS, STUN, PCP, NAT_PMP, UPNP, OTHER,
        BIND, CONNECT, ACCEPT, HANDSHAKE, READ, WRITE, SEND, RECEIVE, DISCOVER, RENEW,
        INTERFACE, MAPPING, CANDIDATE, PROBE, PING, PONG, VOICE, END, RELAY,
        DIRECT_UDP, DIRECT_TCP, VPS_UDP, VPS_WSS, NO_PATH, LAN_UDP,
        NO_CANDIDATES, CHECKS_PENDING, NO_CONFIRMED_UDP, DIRECT_READY, DISABLED,
        SHARED_PORT_UNAVAILABLE, ALREADY_CLOSED, CONSENT_EXPIRED, PEER_LEFT,
        UNKNOWN_PEER, UNEXPECTED_SOURCE, AUTH_REJECTED, RATE_LIMIT, BAD_FRAME,
        WINDOWS, LINUX, MACOS, SYSTEM, UNKNOWN, VPN, WIFI, ETHERNET, LOOPBACK, CONTAINER
    }
    private final ConnectionTrace owner;
    private final LinkedHashMap<String,Object> values=new LinkedHashMap<>();
    NetworkDetail(ConnectionTrace owner){this.owner=owner;}
    private static String key(Field field){return field.name().toLowerCase(Locale.ROOT);}
    public NetworkDetail number(Field field,long value){values.put(key(field),Math.max(-1,value));return this;}
    public NetworkDetail flag(Field field,boolean value){values.put(key(field),value);return this;}
    public NetworkDetail tag(Field field,Tag value){values.put(key(field),Objects.requireNonNull(value).name());return this;}
    public NetworkDetail peer(UUID peer){values.put("peer",owner.peerReference(peer));return this;}
    public NetworkDetail endpoint(Field field,InetSocketAddress endpoint) {
        if(endpoint==null)return this;
        InetAddress address=endpoint.getAddress();
        String family=address instanceof Inet4Address?"IPv4":address instanceof Inet6Address?"IPv6":"unresolved";
        String scope=address==null?"unresolved":address.isAnyLocalAddress()?"wildcard":address.isLoopbackAddress()?"loopback":
                address.isLinkLocalAddress()?"link-local":address.isMulticastAddress()?"multicast":
                address.isSiteLocalAddress() || HostNetworks.privateAddress(address) || uniqueLocal(address)?"private":"public";
        values.put(key(field),Map.of("address",owner.addressReference(address),"family",family,"scope",scope,"port",endpoint.getPort()));
        return this;
    }
    private static boolean uniqueLocal(InetAddress address){byte[] b=address.getAddress();return b.length==16 && (b[0]&0xfe)==0xfc;}
    Map<String,Object> snapshot(){return Collections.unmodifiableMap(new LinkedHashMap<>(values));}

    public record Frame(String type,String method,int line) {}
    public enum FaultCode {
        NO_UPNP_GATEWAY, NO_MAPPING_SERVICE, UPNP_DESCRIPTION_STATUS, UPNP_ADDRESS_STATUS,
        NON_PUBLIC_EXTERNAL_ADDRESS, INVALID_EXTERNAL_ADDRESS, PORT_OWNERSHIP_CONFLICT,
        UPNP_MAPPING_REJECTED, UPNP_OWNERSHIP_CONFIRMATION, FINITE_LEASE_UNAVAILABLE
    }
    static final class Fault extends java.io.IOException {
        final FaultCode reason;final int status,code;
        Fault(FaultCode reason){this(reason,-1,-1);}
        Fault(FaultCode reason,int status,int code){super("Local network protocol failure");this.reason=reason;this.status=status;this.code=code;}
    }
    public record Failure(String exception,String rootException,String reason,int httpStatus,int protocolCode,List<Frame> stack) {}
    static Failure failure(Throwable error) {
        if(error==null)return null;
        Set<Throwable> seen=Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable root=error;String reason="UNCLASSIFIED";int status=-1,code=-1;
        for(int depth=0;root!=null && depth<8 && seen.add(root);depth++) {
            String next=reason(root);if(!next.equals("UNCLASSIFIED"))reason=next;
            if(root instanceof Fault fault){status=fault.status;code=fault.code;}
            Throwable cause;try{cause=root.getCause();}catch(Throwable invalid){break;}
            if(cause==null || seen.contains(cause))break;root=cause;
        }
        List<Frame> stack=new ArrayList<>();
        try {for(StackTraceElement element:(root==null?error:root).getStackTrace()) {
            String type=element.getClassName(),method=element.getMethodName();
            if(stack.size()==10)break;
            if((type.startsWith("java.net.") || type.startsWith("java.nio.") || type.startsWith("sun.nio.")
                    || type.startsWith("jdk.internal.net.http.") || coreType(type))
                    && type.matches("[A-Za-z0-9_.$]{1,180}") && method.matches("[A-Za-z0-9_$<>]{1,100}"))
                stack.add(new Frame(type,method,Math.max(-1,Math.min(1_000_000,element.getLineNumber()))));
        }}catch(Throwable ignored){}
        return new Failure(type(error),type(root),reason,status,code,List.copyOf(stack));
    }
    private static boolean coreType(String type) {
        return Set.of("VoiceClient","TcpTransport","TcpDiscovery","RouterMapper","UpnpGateway","HostNetworks","LanDiscovery",
                "TlsFallback","TlsFragmentProxy","NetworkDirectory","NodeSelection","MojangIdentity")
                .stream().anyMatch(name -> type.equals("dev.eyecrasher.everywhere.core."+name)
                        || type.startsWith("dev.eyecrasher.everywhere.core."+name+"$"));
    }
    private static String type(Throwable error) {
        if(error==null)return "none";
        String name=error.getClass().getName();
        return name.matches("(?:java\\.(?:lang|security|net(?:\\.http)?|io|nio\\.channels|util\\.concurrent)|javax\\.(?:net\\.ssl|crypto))\\.[A-Za-z0-9_$]{1,100}")
                ?name:error instanceof TcpTransport.SharedPortUnavailableException?"SharedPortUnavailableException":error instanceof Fault?"NetworkProtocolFailure":"other";
    }
    private static String reason(Throwable error) {
        if(error instanceof Fault fault)return fault.reason.name();
        if(error instanceof UnsupportedAddressTypeException)return "ADDRESS_FAMILY_UNSUPPORTED";
        if(error instanceof AlreadyBoundException)return "ALREADY_BOUND";
        if(error instanceof UnresolvedAddressException || error instanceof UnknownHostException)return "NAME_UNRESOLVED";
        if(error instanceof ClosedChannelException || error instanceof AsynchronousCloseException)return "SOCKET_CLOSED";
        if(error instanceof PortUnreachableException)return "UDP_PORT_UNREACHABLE";
        if(error instanceof NoRouteToHostException)return "HOST_UNREACHABLE";
        if(error instanceof SocketTimeoutException || error instanceof java.util.concurrent.TimeoutException)return "TIMEOUT";
        // Only native socket failures are inspected, and only fixed labels leave this method.
        // Never retain the message: it can contain an address, URL or arbitrary server text.
        if(error instanceof SocketException) {
            String message;try{message=String.valueOf(error.getMessage()).toLowerCase(Locale.ROOT);}catch(Throwable invalid){return "UNCLASSIFIED";}
            if(message.contains("protocol family") || message.contains("address family") || message.contains("unsupported address"))return "ADDRESS_FAMILY_UNSUPPORTED";
            if(message.contains("address already in use") || message.contains("only one usage"))return "ADDRESS_IN_USE";
            if(message.contains("cannot assign requested address") || message.contains("not valid in its context"))return "ADDRESS_NOT_AVAILABLE";
            if(message.contains("permission denied") || message.contains("access permissions") || message.contains("operation not permitted"))return "ACCESS_DENIED";
            if(message.contains("network is unreachable") || message.contains("unreachable network"))return "NETWORK_UNREACHABLE";
            if(message.contains("no route to host"))return "HOST_UNREACHABLE";
            if(message.contains("connection refused"))return "CONNECTION_REFUSED";
            if(message.contains("connection reset"))return "CONNECTION_RESET";
            if(message.contains("socket closed") || message.equals("closed"))return "SOCKET_CLOSED";
            if(message.contains("invalid argument"))return "INVALID_ARGUMENT";
            if(message.contains("message too long"))return "DATAGRAM_TOO_LARGE";
        }
        return "UNCLASSIFIED";
    }
    static String socketReason(Throwable error) {
        Set<Throwable> seen=Collections.newSetFromMap(new IdentityHashMap<>());
        String result="UNCLASSIFIED";
        for(int depth=0;error!=null && depth<8 && seen.add(error);depth++,error=error.getCause()) {
            String next=reason(error);if(!next.equals("UNCLASSIFIED"))result=next;
        }
        return result;
    }
}
