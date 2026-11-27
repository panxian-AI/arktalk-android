// ArkTalk 前台服务：持有本地桥 + P2P 内核的生命周期，界面关了也保持在线/收消息。
package com.arktalk.app;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
import android.os.IBinder;

import com.arktalk.bridge.Bridge;

import java.io.File;

public class BridgeService extends Service {
    private static Bridge bridge;
    private static Thread bridgeThread;

    public static Bridge bridge() { return bridge; }

    @Override public void onCreate() {
        super.onCreate();
        startForeground(1, buildNotification());
        if (bridge == null) startBridge();
    }

    @Override public int onStartCommand(Intent intent, int flags, int startId) {
        if (bridge == null) startBridge();
        return START_STICKY;
    }

    private synchronized void startBridge() {
        File dataDir = new File(getFilesDir(), "arktalk-data");
        //noinspection ResultOfMethodCallIgnored
        dataDir.mkdirs();
        bridge = new Bridge(this, dataDir, 3020, 3021, (msg, level) ->
                android.util.Log.println(level.equals("warn") ? android.util.Log.WARN : android.util.Log.INFO, "ArkTalk", msg));
        bridgeThread = new Thread(() -> {
            // 启动失败（端口被占等）自动退避重试 5 次，别一次失败就永远起不来
            for (int attempt = 1; attempt <= 5; attempt++) {
                try {
                    bridge.start();
                    android.util.Log.i("ArkTalk", "桥已启动（第 " + attempt + " 次尝试）");
                    return;
                } catch (Exception e) {
                    android.util.Log.e("ArkTalk", "桥启动失败（第 " + attempt + " 次）：" + e.getMessage());
                    try { Thread.sleep(2000L * attempt); } catch (InterruptedException ignore) { return; }
                }
            }
            bridge = null;
        }, "arktalk-bridge");
        bridgeThread.start();
    }

    private Notification buildNotification() {
        String id = "arktalk";
        NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        // LOW（而非 MIN）：保证常驻通知在通知栏可见，用户能看到"后台运行中"
        NotificationChannel ch = new NotificationChannel(id, "ArkTalk 后台运行", NotificationManager.IMPORTANCE_LOW);
        ch.setDescription("保持端对端连接在线，关闭会导致收不到消息");
        nm.createNotificationChannel(ch);
        Notification.Builder b = Build.VERSION.SDK_INT >= 26 ? new Notification.Builder(this, id) : new Notification.Builder(this);
        return b.setContentTitle("ArkTalk 后台运行中")
                .setContentText("端对端连接保持在线 · 请勿强制停止或清理本应用")
                .setSmallIcon(android.R.drawable.stat_notify_sync)
                .setOngoing(true)
                .build();
    }

    @Override public IBinder onBind(Intent intent) { return null; }

    @Override public void onDestroy() {
        if (bridge != null) {
            try { bridge.stop(); } catch (Exception ignore) { }
            bridge = null;
        }
        super.onDestroy();
    }
}
