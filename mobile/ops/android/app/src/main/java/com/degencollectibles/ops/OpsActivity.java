package com.degencollectibles.ops;

import android.Manifest;
import android.app.AlertDialog;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.net.Uri;
import android.os.Bundle;
import android.view.View;
import android.webkit.*;
import android.widget.*;
import androidx.activity.OnBackPressedCallback;
import androidx.activity.result.ActivityResultLauncher;
import androidx.activity.result.contract.ActivityResultContracts;
import androidx.appcompat.app.AppCompatActivity;
import androidx.core.view.*;
import java.io.*;
import java.net.URL;
import java.util.ArrayList;
import javax.net.ssl.HttpsURLConnection;

/** Dedicated browser for Ops pages. No Capacitor bridge or JS interfaces. */
public final class OpsActivity extends AppCompatActivity {
    private WebView web;
    private ProgressBar progress;
    private PermissionRequest camera;
    private ValueCallback<Uri[]> files;
    private Uri download;
    private int accent;

    private final ActivityResultLauncher<String> cameraPermission = registerForActivityResult(
        new ActivityResultContracts.RequestPermission(), granted -> {
            if (camera == null) return;
            if (granted && OpsTools.trusted(camera.getOrigin()) && onSite()) {
                camera.grant(new String[]{PermissionRequest.RESOURCE_VIDEO_CAPTURE});
            } else camera.deny();
            camera = null;
        });

    private final ActivityResultLauncher<Intent> openFiles = registerForActivityResult(
        new ActivityResultContracts.StartActivityForResult(), result -> {
            if (files == null) return;
            ArrayList<Uri> uris = new ArrayList<>();
            Intent data = result.getData();
            if (onSite() && result.getResultCode() == RESULT_OK && data != null) {
                if (data.getClipData() != null) {
                    for (int i=0; i<data.getClipData().getItemCount(); i++)
                        uris.add(data.getClipData().getItemAt(i).getUri());
                } else uris.add(data.getData());
            }
            uris.removeIf(uri -> uri == null || !"content".equals(uri.getScheme()));
            files.onReceiveValue(uris.isEmpty() ? null : uris.toArray(new Uri[0]));
            files = null;
        });

    private final ActivityResultLauncher<Intent> saveFile = registerForActivityResult(
        new ActivityResultContracts.StartActivityForResult(), result -> {
            Uri source = download;
            download = null;
            if (source == null || result.getResultCode() != RESULT_OK || result.getData() == null) return;
            Uri dest = result.getData().getData();
            if (dest == null || !"content".equals(dest.getScheme()) || !OpsTools.trusted(source)) return;
            new Thread(() -> saveExport(source, dest), "ops-export").start();
        });

    private void saveExport(Uri source, Uri destination) {
        HttpsURLConnection conn = null;
        try {
            // Uses the app cookie handler and never follows redirects to another origin.
            conn = (HttpsURLConnection)new URL(source.toString()).openConnection();
            conn.setConnectTimeout(12000);
            conn.setReadTimeout(30000);
            conn.setUseCaches(false);
            conn.setInstanceFollowRedirects(false);
            if (conn.getResponseCode() != 200 || conn.getContentType() == null ||
                conn.getContentType().startsWith("text/html")) throw new IOException();
            try (InputStream input = conn.getInputStream();
                 OutputStream output = getContentResolver().openOutputStream(destination)) {
                if (output == null) throw new IOException();
                byte[] bytes = new byte[16384];
                int n;
                while ((n = input.read(bytes)) != -1) output.write(bytes, 0, n);
            }
            runOnUiThread(() -> show("Saved"));
        } catch (Exception error) {
            runOnUiThread(() -> show("Could not save this file. Check your connection and sign-in."));
        } finally {
            if (conn != null) conn.disconnect();
        }
    }

    private boolean onSite() {
        return web != null && web.getUrl() != null && OpsTools.trusted(Uri.parse(web.getUrl()));
    }

    private void show(String message) {
        Toast.makeText(this, message, Toast.LENGTH_LONG).show();
    }

    private Button button(String label, View.OnClickListener action) {
        Button b = new Button(this);
        b.setText(label);
        b.setAllCaps(false);
        b.setTextColor(accent);
        b.setBackgroundColor(Color.TRANSPARENT);
        b.setOnClickListener(action);
        return b;
    }

    private void back() {
        if (web.canGoBack()) web.goBack();
        else finish();
    }

    @Override protected void onCreate(Bundle state) {
        super.onCreate(state);
        Uri initial = getIntent().getData();
        if (!OpsTools.trusted(initial)) { finish(); return; }
        boolean light = getIntent().getBooleanExtra("light", false);
        accent = Color.parseColor(light ? "#19191C" : "#FFF1A1");
        LinearLayout root = new LinearLayout(this);
        root.setOrientation(LinearLayout.VERTICAL);
        root.setBackgroundColor(Color.parseColor(light ? "#FBF8F1" : "#0E1015"));
        WindowCompat.setDecorFitsSystemWindows(getWindow(), false);
        WindowInsetsControllerCompat bars = WindowCompat.getInsetsController(getWindow(), root);
        bars.setAppearanceLightStatusBars(light);
        bars.setAppearanceLightNavigationBars(light);
        ViewCompat.setOnApplyWindowInsetsListener(root, (v, window) -> {
            androidx.core.graphics.Insets in = window.getInsets(
                WindowInsetsCompat.Type.systemBars() | WindowInsetsCompat.Type.displayCutout() | WindowInsetsCompat.Type.ime());
            v.setPadding(in.left, in.top, in.right, in.bottom);
            return WindowInsetsCompat.CONSUMED;
        });
        LinearLayout toolbar = new LinearLayout(this);
        toolbar.addView(button("Back", v -> back()));
        TextView title = new TextView(this);
        title.setText("Degen Ops");
        title.setGravity(android.view.Gravity.CENTER);
        title.setTextColor(light ? Color.BLACK : Color.WHITE);
        toolbar.addView(title, new LinearLayout.LayoutParams(0,-1,1));
        toolbar.addView(button("Done", v -> finish()));
        root.addView(toolbar);
        progress = new ProgressBar(this, null, android.R.attr.progressBarStyleHorizontal);
        root.addView(progress, -1, 5);
        web = new WebView(this);
        root.addView(web, new LinearLayout.LayoutParams(-1,0,1));
        setContentView(root);
        WebSettings settings = web.getSettings();
        settings.setUserAgentString(settings.getUserAgentString() + " DegenOpsMobile/4" + (light ? " OpsPaper/1" : ""));
        settings.setJavaScriptEnabled(true);
        settings.setDomStorageEnabled(true);
        settings.setAllowFileAccess(false);
        settings.setAllowContentAccess(false);
        settings.setCacheMode(WebSettings.LOAD_NO_CACHE);
        settings.setMixedContentMode(WebSettings.MIXED_CONTENT_NEVER_ALLOW);
        CookieManager.getInstance().setAcceptThirdPartyCookies(web, false);
        web.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                if (OpsTools.trusted(uri)) return false;
                if (!request.isForMainFrame()) return !"https".equals(uri.getScheme());
                if ("https".equals(uri.getScheme()) && uri.getHost() != null && uri.getUserInfo() == null) {
                    new AlertDialog.Builder(OpsActivity.this)
                        .setMessage("Open " + uri.getHost() + " in your browser?")
                        .setNegativeButton("Cancel", null)
                        .setPositiveButton("Open", (d, i) -> {
                            try { startActivity(new Intent(Intent.ACTION_VIEW,uri)); }
                            catch (android.content.ActivityNotFoundException error) { show("No browser available."); }
                        }).show();
                } else show("Unsupported link.");
                return true;
            }
            @Override public void onReceivedError(WebView view, WebResourceRequest req, WebResourceError error) {
                if (req.isForMainFrame()) show("Page unavailable. Check your connection and try again.");
            }
        });
        web.setWebChromeClient(new WebChromeClient() {
            @Override public void onProgressChanged(WebView v, int value) {
                progress.setProgress(value);
                progress.setVisibility(value == 100 ? View.INVISIBLE : View.VISIBLE);
            }
            @Override public boolean onShowFileChooser(WebView v, ValueCallback<Uri[]> callback, FileChooserParams params) {
                if (!onSite() || files != null) return false;
                files = callback;
                Intent intent = new Intent(Intent.ACTION_OPEN_DOCUMENT).addCategory(Intent.CATEGORY_OPENABLE)
                    .setType("*/*").putExtra(Intent.EXTRA_ALLOW_MULTIPLE, params.getMode() == FileChooserParams.MODE_OPEN_MULTIPLE);
                try { openFiles.launch(intent); }
                catch (RuntimeException ex) {
                    files = null;
                    callback.onReceiveValue(null);
                    show("No file picker available.");
                }
                return true;
            }
            @Override public void onPermissionRequest(PermissionRequest request) {
                if (!onSite() || !OpsTools.trusted(request.getOrigin()) || camera != null ||
                    !java.util.Arrays.asList(request.getResources()).contains(PermissionRequest.RESOURCE_VIDEO_CAPTURE)) {
                    request.deny();
                    return;
                }
                if (checkSelfPermission(Manifest.permission.CAMERA) == PackageManager.PERMISSION_GRANTED) {
                    request.grant(new String[]{PermissionRequest.RESOURCE_VIDEO_CAPTURE});
                } else {
                    camera = request;
                    cameraPermission.launch(Manifest.permission.CAMERA);
                }
            }
            @Override public void onPermissionRequestCanceled(PermissionRequest request) {
                if (request == camera) camera = null;
            }
        });
        web.setDownloadListener((url, agent, disposition, type, length) -> {
            Uri source = Uri.parse(url);
            if (!OpsTools.trusted(source) || download != null) {
                show("This export needs the desktop site.");
                return;
            }
            download = source;
            Intent save = new Intent(Intent.ACTION_CREATE_DOCUMENT).addCategory(Intent.CATEGORY_OPENABLE)
                .setType(type == null ? "application/octet-stream" : type)
                .putExtra(Intent.EXTRA_TITLE, URLUtil.guessFileName(url,disposition,type));
            try { saveFile.launch(save); }
            catch (RuntimeException error) { download = null; show("No file picker available."); }
        });
        getOnBackPressedDispatcher().addCallback(this, new OnBackPressedCallback(true) {
            @Override public void handleOnBackPressed() { back(); }
        });
        web.loadUrl(initial.toString());
    }

    @Override protected void onPause() {
        if (web != null) web.onPause();
        super.onPause();
    }
    @Override protected void onResume() {
        super.onResume();
        if (web != null) web.onResume();
    }
    @Override protected void onDestroy() {
        if (files != null) files.onReceiveValue(null);
        if (camera != null) camera.deny();
        if (web != null) {
            web.stopLoading();
            ((android.view.ViewGroup) web.getParent()).removeView(web);
            web.destroy();
            web = null;
        }
        super.onDestroy();
    }
}
