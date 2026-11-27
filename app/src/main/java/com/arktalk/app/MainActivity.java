// ArkTalk 桌面窗口壳（安卓版）。
// 职责：拉起前台服务（桥 + P2P 内核保持运行）→ WebView 全屏加载本机桥界面。
// 与 QQ 平行：不碰任何腾讯组件，只是 SnowLuma 上游的又一个客户端（安卓端暂不接注入通道）。
package com.arktalk.app;

import android.annotation.SuppressLint;
import android.app.Activity;
import android.content.Intent;
import android.net.Uri;
import android.os.Bundle;
import android.view.View;
import android.view.ViewGroup;
import android.webkit.PermissionRequest;
import android.webkit.ValueCallback;
import android.webkit.WebResourceError;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceRequest;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;

public class MainActivity extends Activity {
    private static final String URL_BASE = "http://127.0.0.1:3020";
    private WebView web;
    private android.webkit.ValueCallback<Uri[]> fileCallback;
    private int errorRetries = 0;

    @SuppressLint("SetJavaScriptEnabled")
    @Override protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        installCrashLogger();

        // 前台服务：桥 + P2P 内核持续运行（关界面不断线）
        Intent svc = new Intent(this, BridgeService.class);
        startForegroundService(svc);

        // 沉浸式全屏：隐藏系统状态栏（下滑临时呼出，松手自动收回）
        hideSystemBars();

        web = new WebView(this);
        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);
        s.setMediaPlaybackRequiresUserGesture(false);
        s.setAllowFileAccess(false);
        s.setAllowContentAccess(false);
        web.setBackgroundColor(0xFFF2F4F7);
        web.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView v, WebResourceRequest r) {
                Uri u = r.getUrl();
                // 只允许本机桥地址，外部链接交给系统浏览器
                if ("127.0.0.1".equals(u.getHost())) return false;
                try { startActivity(new Intent(Intent.ACTION_VIEW, u)); } catch (Exception ignore) { }
                return true;
            }
            @Override public void onPageFinished(WebView v, String url) { errorRetries = 0; }
            @Override public void onReceivedError(WebView v, WebResourceRequest r, WebResourceError e) {
                // 桥没起来时（冷启动竞态/服务被杀后重启）自动等待并重载，最多 20 次
                if (!"127.0.0.1".equals(r.getUrl().getHost()) || errorRetries >= 20) return;
                errorRetries++;
                new Thread(() -> {
                    while (!bridgeReady()) {
                        try { Thread.sleep(500); } catch (InterruptedException ignore) { return; }
                    }
                    runOnUiThread(() -> { if (web != null) web.loadUrl(URL_BASE); });
                }, "arktalk-wait").start();
            }
        });
        web.setWebChromeClient(new WebChromeClient() {
            // 语音消息需要麦克风：WebView 授权（应用层运行时权限见下方）
            @Override public void onPermissionRequest(final PermissionRequest request) {
                runOnUiThread(() -> request.grant(request.getResources()));
            }
            // 📎 发文件：系统文件选择器
            @Override public boolean onShowFileChooser(WebView v, ValueCallback<Uri[]> callback, FileChooserParams params) {
                if (fileCallback != null) fileCallback.onReceiveValue(null);
                fileCallback = callback;
                try {
                    Intent i = new Intent(Intent.ACTION_GET_CONTENT);
                    i.addCategory(Intent.CATEGORY_OPENABLE);
                    i.setType("*/*");
                    startActivityForResult(Intent.createChooser(i, "选择文件"), 42);
                } catch (Exception e) {
                    fileCallback = null;
                    return false;
                }
                return true;
            }
        });
        setContentView(web);
        // 冷启动竞态：服务里桥还在另一线程启动，先等 /api/config 可达再加载，避免 ERR_CONNECTION_REFUSED 卡死
        new Thread(() -> {
            for (int i = 0; i < 100 && !bridgeReady(); i++) {
                try { Thread.sleep(300); } catch (InterruptedException ignore) { return; }
            }
            runOnUiThread(() -> { if (web != null) web.loadUrl(URL_BASE); });
        }, "arktalk-first-load").start();
        // 麦克风运行时权限（语音消息用）
        requestPermissions(new String[]{android.Manifest.permission.RECORD_AUDIO}, 7);
        // Android 13+ 通知运行时权限：不授权就看不到"后台运行中"常驻通知
        if (android.os.Build.VERSION.SDK_INT >= 33) {
            requestPermissions(new String[]{android.Manifest.permission.POST_NOTIFICATIONS}, 8);
        }
        // 请求电池优化白名单：防止系统杀后台服务（收不到消息的常见元凶）
        try {
            android.os.PowerManager pm = (android.os.PowerManager) getSystemService(POWER_SERVICE);
            if (pm != null && !pm.isIgnoringBatteryOptimizations(getPackageName())) {
                startActivity(new Intent(android.provider.Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS,
                        Uri.parse("package:" + getPackageName())));
            }
        } catch (Exception ignore) { }
    }

    /** 探测本机桥是否就绪（必须在工作线程调用）。 */
    private static boolean bridgeReady() {
        try {
            java.net.HttpURLConnection c = (java.net.HttpURLConnection)
                    new java.net.URL("http://127.0.0.1:3020/api/config").openConnection();
            c.setConnectTimeout(500);
            c.setReadTimeout(500);
            int code = c.getResponseCode();
            c.disconnect();
            return code == 200;
        } catch (Exception e) {
            return false;
        }
    }

    @Override protected void onActivityResult(int requestCode, int resultCode, Intent data) {
        if (requestCode == 42 && fileCallback != null) {
            Uri[] out = null;
            if (resultCode == RESULT_OK && data != null && data.getData() != null) {
                out = new Uri[]{ data.getData() };
            }
            fileCallback.onReceiveValue(out);
            fileCallback = null;
        } else {
            super.onActivityResult(requestCode, resultCode, data);
        }
    }

    @Override public void onRequestPermissionsResult(int requestCode, String[] permissions, int[] grantResults) {
        // 授权结果由 WebView 的 onPermissionRequest 分发即可，这里不用处理
        super.onRequestPermissionsResult(requestCode, permissions, grantResults);
    }

    @Override public void onBackPressed() {
        // 手机端：聊天页先回会话列表，再按才退 Activity（服务仍保持桥在线）
        if (web != null && web.canGoBack()) web.goBack();
        else super.onBackPressed();
    }

    /** 沉浸式全屏（sticky）：状态栏/导航栏隐藏，边缘下滑临时呼出。 */
    /** 崩溃兜底：把未捕获异常写进私有目录 crash.log（下次在「我的账号」诊断面板里能看到）。 */
    private void installCrashLogger() {
        final Thread.UncaughtExceptionHandler prev = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
            try {
                java.io.StringWriter sw = new java.io.StringWriter();
                e.printStackTrace(new java.io.PrintWriter(sw));
                java.io.File f = new java.io.File(getFilesDir(), "crash.log");
                java.io.FileOutputStream out = new java.io.FileOutputStream(f, f.length() < 64 * 1024);
                out.write((new java.util.Date() + " [" + t.getName() + "]\n" + sw + "\n\n").getBytes("UTF-8"));
                out.close();
            } catch (Throwable ignore) { /* 记录失败也不能再抛 */ }
            if (prev != null) prev.uncaughtException(t, e);
        });
    }

    private void hideSystemBars() {
        View decor = getWindow().getDecorView();
        decor.setSystemUiVisibility(
                View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY
                        | View.SYSTEM_UI_FLAG_FULLSCREEN
                        | View.SYSTEM_UI_FLAG_HIDE_NAVIGATION
                        | View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN
                        | View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION
                        | View.SYSTEM_UI_FLAG_LAYOUT_STABLE);
    }

    @Override public void onWindowFocusChanged(boolean hasFocus) {
        super.onWindowFocusChanged(hasFocus);
        if (hasFocus) hideSystemBars(); // 弹软键盘/权限框后系统栏会回来，拿回焦点时重新隐藏
    }

    @Override protected void onDestroy() {
        if (web != null) {
            ((ViewGroup) web.getParent()).removeView(web);
            web.destroy();
            web = null;
        }
        super.onDestroy();
    }
}
