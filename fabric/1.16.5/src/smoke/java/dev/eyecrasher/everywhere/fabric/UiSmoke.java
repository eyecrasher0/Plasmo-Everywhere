package dev.eyecrasher.everywhere.fabric;

import net.fabricmc.api.ClientModInitializer;
import net.fabricmc.fabric.api.client.event.lifecycle.v1.ClientTickEvents;
import net.fabricmc.fabric.api.client.screen.v1.Screens;
import net.minecraft.client.Minecraft;
import net.minecraft.client.gui.screens.ChatScreen;
import com.mojang.blaze3d.platform.InputConstants;
import org.apache.logging.log4j.LogManager;

/** Development source set only: validates actual widget/render/mixin loading on an isolated display. */
public final class UiSmoke implements ClientModInitializer {
    private int ticks, opened;
    private boolean done;
    private final boolean commandMode=Boolean.getBoolean("everywhere.commandUiSmoke");
    private int commandSubmitted;
    public void onInitializeClient() {
        if(!Boolean.getBoolean("everywhere.uiSmoke") && !commandMode)return;
        ClientTickEvents.END_CLIENT_TICK.register(this::tick);
    }
    private void tick(Minecraft mc) {
        if(done)return;
        if(commandMode) { commandTick(mc); return; }
        if(++ticks>1400) { fail(mc,"Client startup timeout"); return; }
        if(mc.getOverlay()!=null || ticks<100)return;
        try {
            if(opened==0) {
                var field=EverywhereMod.class.getDeclaredField("instance"); field.setAccessible(true);
                EverywhereMod owner=(EverywhereMod)field.get(null);
                if(owner==null)throw new AssertionError("Addon not initialized");
                var update=EverywhereMod.class.getDeclaredMethod("announceUpdate",String.class); update.setAccessible(true); update.invoke(owner,"99.0.0");
                var keyField=EverywhereMod.class.getDeclaredField("settingsKey"); keyField.setAccessible(true);
                if(!((net.minecraft.client.KeyMapping)keyField.get(owner)).isUnbound())throw new AssertionError("Optional key must default to unbound");
                net.minecraft.client.KeyMapping.setAll();
                mc.setScreen(new EverywhereScreen(mc.screen,owner)); opened=ticks;
                var widgets=Screens.getButtons(mc.screen);
                if(widgets.size()!=5)throw new AssertionError("Expected four settings widgets and the update button");
                String notice=owner.saveReport().getString();
                if(notice.contains("plasmo_everywhere.report"))throw new AssertionError("Translations missing");
                LogManager.getLogger("EverywhereUiSmoke").info("EVERYWHERE_UI_SMOKE READY widgets=5 report=saved");
            }
            if(ticks-opened==20)net.minecraft.client.Screenshot.grab(mc.gameDirectory,mc.getWindow().getWidth(),mc.getWindow().getHeight(),mc.getMainRenderTarget(),result -> {});
            if(ticks-opened>600) { done=true; LogManager.getLogger("EverywhereUiSmoke").info("EVERYWHERE_UI_SMOKE PASS"); mc.stop(); }
        } catch(Throwable error) { LogManager.getLogger("EverywhereUiSmoke").error("Smoke assertion",error); fail(mc,error.getClass().getSimpleName()); }
    }
    private void commandTick(Minecraft mc) {
        if(++ticks>1400) { fail(mc,"Command UI startup timeout"); return; }
        if(mc.getOverlay()!=null || ticks<100 || mc.player==null || mc.getConnection()==null)return;
        try {
            if(commandSubmitted==0) {
                ChatScreen chat=new ChatScreen("/everywhere settings");
                mc.setScreen(chat);
                if(!chat.keyPressed(257,0,0))
                    throw new AssertionError("Chat did not submit command");
                if(mc.screen!=null)throw new AssertionError("Command must wait until ChatScreen has finished closing");
                commandSubmitted=ticks;
                return;
            }
            if(ticks==commandSubmitted+1) {
                if(!(mc.screen instanceof EverywhereScreen))throw new AssertionError("Settings command did not open on the next tick");
                mc.screen.onClose();
                if(mc.screen!=null)throw new AssertionError("Done returned to the submitted ChatScreen");
                done=true;
                LogManager.getLogger("EverywhereUiSmoke").info("EVERYWHERE_COMMAND_UI_SMOKE PASS command=chat-enter deferred=true parent=none");
                mc.stop();
            }
        } catch(Throwable error) { LogManager.getLogger("EverywhereUiSmoke").error("Smoke assertion",error); fail(mc,error.getClass().getSimpleName()); }
    }
    private void fail(Minecraft mc,String label) {
        done=true; LogManager.getLogger("EverywhereUiSmoke").error("EVERYWHERE_UI_SMOKE FAIL {}",label); mc.stop();
    }
}
