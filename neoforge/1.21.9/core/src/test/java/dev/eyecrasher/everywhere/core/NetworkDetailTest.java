package dev.eyecrasher.everywhere.core;

import java.net.*;
import java.util.*;

final class NetworkDetailTest {
    static void verify() throws Exception {
        ConnectionTrace trace=new ConnectionTrace();int attempt=trace.startAttempt();UUID peer=UUID.randomUUID();
        var address=new InetSocketAddress(InetAddress.getByName("198.51.100.17"),41331);
        var detail=trace.detail().peer(peer).endpoint(NetworkDetail.Field.REMOTE,address);
        var failure=new SocketException("Protocol family unavailable secret-token https://private.invalid/198.51.100.17");
        trace.network(attempt,ConnectionTrace.Stage.UDP_SEND,ConnectionTrace.Result.FAILED,7,failure,detail);
        var first=trace.snapshot().getLast();
        require(first.failure().reason().equals("ADDRESS_FAMILY_UNSUPPORTED"),"Address family errors must differ from generic IO");
        require(first.failure().exception().equals("java.net.SocketException"),"Original safe exception class is needed");
        String text=Wire.GSON.toJson(first);
        require(!text.contains("secret-token") && !text.contains("https:") && !text.contains("198.51.100.17")
                && !text.contains(peer.toString()),"Network context leaked credentials, identities or addresses");
        require(text.contains("41331") && text.contains("IPv4"),"Family and port needed to diagnose socket failures");
        trace.network(attempt,ConnectionTrace.Stage.UDP_CHECK,ConnectionTrace.Result.SENT,0,null,trace.detail().peer(peer)
                .endpoint(NetworkDetail.Field.REMOTE,new InetSocketAddress(address.getAddress(),41332)));
        var second=trace.snapshot().getLast();
        require(first.details().get("peer").equals(second.details().get("peer")),"Anonymous peer references must correlate events");
        require(((Map<?,?>)first.details().get("remote")).get("address").equals(((Map<?,?>)second.details().get("remote")).get("address")),
                "Changing NAT port must keep the same anonymous address reference");
        detail.number(NetworkDetail.Field.COUNT,999);
        require(!first.details().containsKey("count"),"Queued event changed when its builder was reused");
        try{first.details().clear();throw new AssertionError("Mutable event details");}catch(UnsupportedOperationException expected){}
        require(NetworkDetail.failure(new BindException("Address already in use")).reason().equals("ADDRESS_IN_USE"),"Bind conflict must have a precise label");
        var fault=NetworkDetail.failure(new NetworkDetail.Fault(NetworkDetail.FaultCode.UPNP_MAPPING_REJECTED,500,718));
        require(fault.httpStatus()==500 && fault.protocolCode()==718 && fault.reason().equals("UPNP_MAPPING_REJECTED"),"Gateway rejection codes were lost");
        SocketException hostile=new SocketException(){@Override public String getMessage(){throw new AssertionError("Do not export message");}};
        trace.network(attempt,ConnectionTrace.Stage.UDP_SEND,ConnectionTrace.Result.FAILED,0,hostile,trace.detail());
        require(trace.snapshot().getLast().failure()!=null,"A broken message accessor must not break diagnostics");
        System.out.println("Network diagnostics: precise family/bind/router failures, anonymous correlation, immutable details and secret exclusion passed");
    }
    private static void require(boolean value,String label){if(!value)throw new AssertionError(label);}
}
