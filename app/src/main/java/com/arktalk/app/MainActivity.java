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
    private PermissionRequest pendingWebPerm; // 麦克风运行时权限授权完成前挂起的 WebView 授权请求
    /** 选文件启动器：桥通过它发起系统选择器（必须由 Activity startActivityForResult 发起才有回传）。 */
    private final com.arktalk.bridge.Bridge.PickStarter pickStarter = (i) -> {
        try { startActivityForResult(i, 43); return true; } catch (Throwable e) { return false; }
    };
    private int errorRetries = 0;
    /** 从通知点进来时要直接打开的会话（0 表示不跳转），页面加载完执行一次。 */
    private long pendingChatId = 0;

    @SuppressLint("SetJavaScriptEnabled")
    @Override protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        installCrashLogger();
        handleIntent(getIntent());
        Notifier.ensureChannel(this);

        // 前台服务：桥 + P2P 内核持续运行（关界面不断线）
        Intent svc = new Intent(this, BridgeService.class);
        startForegroundService(svc);
        // 授权过一次之后，DNS 修复隧道自动续上（广电卡等拦截境外 DNS 的运营商需要）
        DnsTunnel.ensureStarted(this);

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
                // 页面里的 native 动作（如「开启 DNS 修复」）走自定义 scheme，交给原生处理
                if ("arktalk".equals(u.getScheme())) { handleNative(u); return true; }
                // 只允许本机桥地址，外部链接交给系统浏览器
                if ("127.0.0.1".equals(u.getHost())) return false;
                try { startActivity(new Intent(Intent.ACTION_VIEW, u)); } catch (Exception ignore) { }
                return true;
            }
            @Override public void onPageFinished(WebView v, String url) {
                errorRetries = 0;
                // 告诉页面「这里有原生能力」，前端据此显示 DNS 修复入口
                try { v.evaluateJavascript("window.arkNative=true;window.arkMic=" + (checkSelfPermission(android.Manifest.permission.RECORD_AUDIO) == android.content.pm.PackageManager.PERMISSION_GRANTED) + ";", null); } catch (Throwable ignore) { }
                // 页面能加载说明桥已就绪：确保选文件启动器已注册（覆盖桥比界面晚就绪的窗口期）
                com.arktalk.bridge.Bridge b2 = BridgeService.bridge();
                if (b2 != null) b2.pickStarter = pickStarter;
                // 从通知点进来：等页面把联系人和会话渲染出来后再跳（延迟 600ms 更稳）
                if (pendingChatId > 0) {
                    final long cid = pendingChatId;
                    pendingChatId = 0;
                    v.postDelayed(() -> {
                        try { v.evaluateJavascript("window.arkOpenChat && window.arkOpenChat(" + cid + ")", null); }
                        catch (Throwable ignore) { }
                    }, 600);
                }
            }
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
            // WebView 的渲染进程挂了（内核 OOM、显卡驱动、系统回收）会整块白屏，
            // 且这个 WebView 实例已经废了。返回 true 表示我们自己处理：重建界面。
            @Override public boolean onRenderProcessGone(WebView v, android.webkit.RenderProcessGoneDetail detail) {
                try {
                    java.io.File f = new java.io.File(getFilesDir(), "crash.log");
                    java.io.FileOutputStream out = new java.io.FileOutputStream(f, f.length() < 64 * 1024);
                    out.write((new java.util.Date() + " [webview]\n渲染进程退出 didCrash="
                            + (detail != null && detail.didCrash()) + "\n\n").getBytes("UTF-8"));
                    out.close();
                } catch (Throwable ignore) { }
                // 桥（前台服务）还在跑，重建界面即可接着用，聊天记录不会丢
                try { v.destroy(); } catch (Throwable ignore) { }
                runOnUiThread(() -> { try { recreate(); } catch (Throwable ignore) { } });
                return true;
            }
        });
        web.setWebChromeClient(new WebChromeClient() {
            // 语音消息需要麦克风：WebView 授权 + 应用层运行时权限缺一不可。
            // 只 grant WebView 权限而应用层没授权时，getUserMedia 会报"Could not start audio source"。
            @Override public void onPermissionRequest(final PermissionRequest request) {
                runOnUiThread(() -> {
                    boolean needMic = false;
                    for (String r : request.getResources()) {
                        if (PermissionRequest.RESOURCE_AUDIO_CAPTURE.equals(r)) needMic = true;
                    }
                    if (needMic && checkSelfPermission(android.Manifest.permission.RECORD_AUDIO)
                            != android.content.pm.PackageManager.PERMISSION_GRANTED) {
                        pendingWebPerm = request; // 先向系统要应用层权限，授权后再回 WebView
                        requestPermissions(new String[]{android.Manifest.permission.RECORD_AUDIO}, 9);
                        return;
                    }
                    request.grant(request.getResources());
                });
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

    /** 页面里点「开启 DNS 修复」：先要 VPN 授权，再起隧道服务。 */
    private void handleNative(Uri u) {
        if (!"dns-fix".equals(u.getHost())) return;
        try {
            Intent prep = android.net.VpnService.prepare(this);
            if (prep != null) {
                startActivityForResult(prep, 21);
            } else {
                startService(new Intent(this, DnsTunnel.class));
                toast("DNS 修复已开启");
            }
        } catch (Throwable e) {
            toast("开启失败：" + e.getMessage());
        }
    }

    private void toast(String s) {
        android.widget.Toast.makeText(this, s, android.widget.Toast.LENGTH_SHORT).show();
    }

    @Override protected void onActivityResult(int requestCode, int resultCode, Intent data) {
        if (requestCode == 42 && fileCallback != null) {
            Uri[] out = null;
            if (resultCode == RESULT_OK && data != null && data.getData() != null) {
                out = new Uri[]{ data.getData() };
            }
            fileCallback.onReceiveValue(out);
            fileCallback = null;
        } else if (requestCode == 43) {
            // 原生选文件（页面 rpc pick-file 发起）：结果直接交给桥发送，页面状态无关紧要
            boolean ok = resultCode == RESULT_OK && data != null && data.getData() != null;
            com.arktalk.bridge.Bridge b = BridgeService.bridge();
            if (b != null) b.onPickResult(ok, ok ? data.getData() : null);
        } else if (requestCode == 21) {
            if (resultCode == RESULT_OK) {
                try { startService(new Intent(this, DnsTunnel.class)); } catch (Throwable ignore) { }
                toast("DNS 修复已开启");
            } else {
                toast("已取消 VPN 授权，DNS 修复未开启");
            }
        } else {
            super.onActivityResult(requestCode, resultCode, data);
        }
    }

    @Override public void onRequestPermissionsResult(int requestCode, String[] permissions, int[] grantResults) {
        // 麦克风授权完成：把挂起的 WebView 授权请求补上（语音/录音从此可用）
        if (requestCode == 9 && pendingWebPerm != null) {
            PermissionRequest req = pendingWebPerm;
            pendingWebPerm = null;
            if (grantResults.length > 0 && grantResults[0] == android.content.pm.PackageManager.PERMISSION_GRANTED) {
                try { req.grant(req.getResources()); } catch (Throwable ignore) { }
            } else {
                try { req.deny(); } catch (Throwable ignore) { }
                // 「不再询问」状态下系统会静默拒绝 requestPermissions，唯一出路是设置页手动开
                if (!shouldShowRequestPermissionRationale(android.Manifest.permission.RECORD_AUDIO)) {
                    openAppSettings();
                }
            }
            return;
        }
        super.onRequestPermissionsResult(requestCode, permissions, grantResults);
    }

    /** 打开本应用系统设置页（用户在「不再询问」状态下去手动开麦克风）。 */
    private void openAppSettings() {
        try {
            Intent i = new Intent(android.provider.Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
                    android.net.Uri.parse("package:" + getPackageName()));
            i.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
            startActivity(i);
        } catch (Throwable ignore) { }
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
        final Thread main = android.os.Looper.getMainLooper().getThread();
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
            try {
                java.io.StringWriter sw = new java.io.StringWriter();
                e.printStackTrace(new java.io.PrintWriter(sw));
                java.io.File f = new java.io.File(getFilesDir(), "crash.log");
                java.io.FileOutputStream out = new java.io.FileOutputStream(f, f.length() < 64 * 1024);
                out.write((new java.util.Date() + " [" + t.getName() + "]\n" + sw + "\n\n").getBytes("UTF-8"));
                out.close();
            } catch (Throwable ignore) { /* 记录失败也不能再抛 */ }
            // 只有主线程崩溃才交给系统结束进程（那是真正的 UI 崩溃）。
            // 后台线程（WebSocket 读线程、定时器）出错时只记录、让该线程退出，
            // 连接层会自己重连——绝不能因为一条消息解析失败就把整个 App 杀掉。
            if (t == main) {
                if (prev != null) prev.uncaughtException(t, e);
            }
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

    @Override protected void onResume() {
        super.onResume();
        // 回到界面：不再弹通知，并清掉已经弹出的消息通知
        Notifier.setForeground(true);
        Notifier.clearAll(this);
        // 桥已就绪就注册选文件启动器（页面点 📎 走这里发起系统选择器才有回传）
        com.arktalk.bridge.Bridge b = BridgeService.bridge();
        if (b != null) b.pickStarter = pickStarter;
    }

    /** 点通知进来（App 已在运行时走这里）：直接切到那个会话。 */
    @Override protected void onNewIntent(Intent intent) {
        super.onNewIntent(intent);
        setIntent(intent);
        handleIntent(intent);
        if (web != null && pendingChatId > 0) {
            final long cid = pendingChatId;
            pendingChatId = 0;
            try { web.evaluateJavascript("window.arkOpenChat && window.arkOpenChat(" + cid + ")", null); } catch (Throwable ignore) { }
        }
    }

    private void handleIntent(Intent it) {
        if (it == null) return;
        long cid = it.getLongExtra("chatId", 0L);
        if (cid > 0) pendingChatId = cid;
    }

    @Override protected void onPause() {
        // 退到后台（或锁屏）：之后收到的消息才弹通知
        Notifier.setForeground(false);
        super.onPause();
    }

    @Override protected void onDestroy() {
        com.arktalk.bridge.Bridge b = BridgeService.bridge();
        if (b != null && b.pickStarter == pickStarter) b.pickStarter = null;
        if (web != null) {
            ((ViewGroup) web.getParent()).removeView(web);
            web.destroy();
            web = null;
        }
        super.onDestroy();
    }
}
