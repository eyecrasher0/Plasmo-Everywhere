package dev.eyecrasher.everywhere.core;

import com.google.gson.JsonObject;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiPredicate;
import java.util.function.Function;

/**
 * Peer decisions are made locally. A node's verified flag never produces "verified": without a
 * certificate it only yields the weaker, separately displayed "attested" state.
 */
@FunctionalInterface
public interface IdentityPolicy {
    /**
     * verified: a Mojang certificate was checked on this machine.
     * attested: no certificate was available; the node checked the login with Mojang and we rely on the node.
     */
    record Decision(boolean allowed,boolean verified,boolean attested) {
        public Decision(boolean allowed,boolean verified) { this(allowed,verified,false); }
    }
    CompletableFuture<Decision> check(IdentityProof.Binding binding,JsonObject proof,boolean claimedVerified);

    static IdentityPolicy official() {
        IdentityPolicy checked=checked(IdentityProof::verify,MojangIdentity::unregistered);
        return (binding,proof,claim) -> {
            if(proof==null)return checked.check(binding,null,claim);
            if(IdentityProof.verify(proof,binding)) {
                MojangIdentity.refreshIssuers();
                return CompletableFuture.completedFuture(new Decision(true,true));
            }
            return MojangIdentity.refreshIssuers().thenCompose(ignored -> checked.check(binding,proof,claim));
        };
    }
    static IdentityPolicy checked(BiPredicate<JsonObject,IdentityProof.Binding> verify,
                                  Function<UUID,CompletableFuture<Boolean>> unregistered) {
        return (binding,proof,claimedVerified) -> {
            if(proof!=null) {
                boolean verified=verify.test(proof,binding);
                return CompletableFuture.completedFuture(new Decision(verified,verified));
            }
            if(claimedVerified)return CompletableFuture.completedFuture(new Decision(true,false,true));
            if(MojangIdentity.canonicalOffline(binding.player(),binding.name()))
                return CompletableFuture.completedFuture(new Decision(true,false));
            // Custom offline auth providers may assign nonstandard UUIDs. They may
            // not occupy UUIDs that Mojang has issued to a registered player.
            return unregistered.apply(binding.player()).thenApply(available -> new Decision(available,false));
        };
    }
}
