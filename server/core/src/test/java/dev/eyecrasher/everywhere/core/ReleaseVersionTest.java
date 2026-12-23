package dev.eyecrasher.everywhere.core;

import java.util.*;
import java.util.concurrent.TimeUnit;

final class ReleaseVersionTest {
    static void verify() {
        List<String> order=List.of("0.1.0","1.0.0-alpha","1.0.0-beta.3","1.0.0-beta.4","1.0.0-beta.10","1.0.0-rc.1","1.0.0","1.0.1-beta.1","1.0.1","1.10.0","2.0.0");
        for(int a=0;a<order.size();a++)for(int b=0;b<order.size();b++)
            require(ReleaseVersion.newer(order.get(a),order.get(b))==(a>b),order.get(a)+" > "+order.get(b));
        for(String bad:new String[]{null,"","latest","1.0","1.0.0 https://bad.example","1.0.0-","9".repeat(80)})
            require(!ReleaseVersion.newer(bad,"1.0.0"),"Accepted "+bad);
        require(!ReleaseVersion.newer("2.0.0","dev"),"Unknown own version");
        reasons();
        System.out.println("Release ordering and path explanations passed");
    }
    private static void reasons() {
        long old=TimeUnit.SECONDS.toNanos(30);
        require(VoiceClient.reason(peer("direct-UDP",3,0),true,true,old).isEmpty(),"Direct needs no excuse");
        require(VoiceClient.reason(peer("VPS-UDP",3,0),false,false,old).equals("disabled"),"Disabled");
        require(VoiceClient.reason(peer("VPS-UDP",3,0),true,true,0).equals("checking"),"Still checking");
        require(VoiceClient.reason(peer("VPS-UDP",0,0),true,true,old).equals("no-address"),"No address");
        require(VoiceClient.reason(peer("VPS-WSS",3,0),true,true,old).equals("strict-nat"),"Strict NAT");
        require(VoiceClient.reason(peer("VPS-WSS",0,2),true,false,old).equals("no-reply"),"No reply");
    }
    private static VoiceClient.PeerDiagnostics peer(String route,int udp,int tcp) {
        return new VoiceClient.PeerDiagnostics(UUID.randomUUID(),"Peer",route,udp,0,9,0,3,-1,tcp,0,0,"waiting");
    }
    private static void require(boolean value,String message) { if(!value)throw new AssertionError(message); }
}
