package com.degencollectibles.ops;

import android.content.Intent;
import android.net.Uri;
import androidx.activity.result.ActivityResult;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.ActivityCallback;
import com.getcapacitor.annotation.CapacitorPlugin;

@CapacitorPlugin(name = "OpsTools")
public class OpsTools extends Plugin {
    static boolean trusted(Uri url) {
        return url != null && "https".equals(url.getScheme())
            && "ops.degencollectibles.com".equals(url.getEncodedAuthority())
            && !url.toString().contains("\\");
    }

    @PluginMethod
    public void pendingAlert(PluginCall call) {
        getActivity().runOnUiThread(() -> {
            android.widget.Toast.makeText(getContext(), "Notification waiting. Close this page to view.",
                android.widget.Toast.LENGTH_LONG).show();
            call.resolve();
        });
    }

    @PluginMethod
    public void open(PluginCall call) {
        String url = call.getString("url", "");
        if (!trusted(Uri.parse(url))) {
            call.reject("Unknown destination.");
            return;
        }
        Intent intent = new Intent(getActivity(), OpsActivity.class)
            .setData(Uri.parse(url)).putExtra("light", call.getBoolean("light", false));
        startActivityForResult(call, intent, "closed");
    }

    @ActivityCallback
    private void closed(PluginCall call, ActivityResult result) {
        if (call != null) call.resolve();
    }
}
