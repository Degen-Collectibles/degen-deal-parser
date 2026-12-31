package com.degencollectibles.ops;

import static org.junit.Assert.*;
import android.content.ComponentName;
import android.content.Context;
import android.net.Uri;
import android.security.NetworkSecurityPolicy;
import androidx.test.ext.junit.runners.AndroidJUnit4;
import androidx.test.platform.app.InstrumentationRegistry;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(AndroidJUnit4.class)
public class OpsNavigationTest {
    @Test public void dedicatedBrowserIsPrivate() throws Exception {
        Context context = InstrumentationRegistry.getInstrumentation().getTargetContext();
        assertEquals("com.degencollectibles.ops.preview", context.getPackageName());
        ComponentName browser = new ComponentName(context, OpsActivity.class);
        assertFalse(context.getPackageManager().getActivityInfo(browser, 0).exported);
        assertFalse(NetworkSecurityPolicy.getInstance().isCleartextTrafficPermitted());
    }

    @Test public void firstPartyNavigation() {
        assertTrue(OpsTools.trusted(Uri.parse("https://ops.degencollectibles.com/team/requests?tab=supply")));
        assertFalse(OpsTools.trusted(Uri.parse("https://example.org/team/requests")));
        assertFalse(OpsTools.trusted(Uri.parse("http://ops.degencollectibles.com/team/")));
        assertFalse(OpsTools.trusted(null));
    }
}
