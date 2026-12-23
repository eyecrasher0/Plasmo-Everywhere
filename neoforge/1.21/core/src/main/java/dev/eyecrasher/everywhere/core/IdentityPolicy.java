package dev.eyecrasher.everywhere.core;

import com.google.gson.JsonObject;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Peer decisions are made locally, independently of a node's verified flag. */
@FunctionalInterface
public interface IdentityPolicy {
    record Decision(boolean allowed,boolean verified) {}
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
        return (binding,proof,ignoredClaim) -> {
            if(proof!=null) {
                boolean verified=verify.test(proof,binding);
                return CompletableFuture.completedFuture(new Decision(verified,verified));
            }
            if(MojangIdentity.canonicalOffline(binding.player(),binding.name()))
                return CompletableFuture.completedFuture(new Decision(true,false));
            // Custom offline auth providers may assign nonstandard UUIDs. They may
            // not occupy UUIDs that Mojang has issued to a registered player.
            return unregistered.apply(binding.player()).thenApply(available -> new Decision(available,false));
        };
    }
}
