// 消息通知：App 在后台时，收到消息就在通知栏显示「谁 + 内容」，点一下直接回到聊天。
package com.arktalk.app;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.os.Build;

public final class Notifier {
    private static final String CH_ID = "arktalk-msg";
    /** 界面是否在前台：前台时用户自己看得见，不再重复弹通知。 */
    private static volatile boolean foreground = false;
    /** 同一会话的通知 id 固定，连续多条只更新同一条（不刷屏）。 */
    private static final int ID_BASE = 1000;
    /** 已经挂出去的通知 id，回到前台时按这个集合精确清理。 */
    private static final java.util.Set<Integer> SHOWN =
            java.util.Collections.synchronizedSet(new java.util.HashSet<Integer>());

    private Notifier() { }

    public static void setForeground(boolean f) { foreground = f; }

    public static boolean isForeground() { return foreground; }

    public static void ensureChannel(Context ctx) {
        if (Build.VERSION.SDK_INT < 26) return;
        try {
            NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm == null || nm.getNotificationChannel(CH_ID) != null) return;
            NotificationChannel ch = new NotificationChannel(CH_ID, "聊天消息", NotificationManager.IMPORTANCE_HIGH);
            ch.setDescription("收到新消息时在通知栏显示内容");
            ch.enableVibration(true);
            ch.setShowBadge(true);
            nm.createNotificationChannel(ch);
        } catch (Throwable ignore) { }
    }

    /**
     * 弹一条消息通知。
     * @param chatId  对方账号（决定通知归并到哪一条，并作为点击后的跳转目标）
     * @param title   通知标题（一般是联系人昵称）
     * @param text    通知正文（消息内容预览）
     */
    public static void showMessage(Context ctx, long chatId, String title, String text) {
        try {
            ensureChannel(ctx);
            NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm == null) return;

            Intent it = new Intent(ctx, MainActivity.class);
            it.setFlags(Intent.FLAG_ACTIVITY_NEW_TASK | Intent.FLAG_ACTIVITY_SINGLE_TOP | Intent.FLAG_ACTIVITY_CLEAR_TOP);
            it.putExtra("chatId", chatId);
            int flags = PendingIntent.FLAG_UPDATE_CURRENT;
            if (Build.VERSION.SDK_INT >= 23) flags |= PendingIntent.FLAG_IMMUTABLE;
            PendingIntent pi = PendingIntent.getActivity(ctx, (int) (chatId % 100000), it, flags);

            Notification.Builder b = Build.VERSION.SDK_INT >= 26
                    ? new Notification.Builder(ctx, CH_ID)
                    : new Notification.Builder(ctx);
            b.setContentTitle(title == null || title.isEmpty() ? "新消息" : title)
                    .setContentText(text)
                    .setStyle(new Notification.BigTextStyle().bigText(text))
                    .setSmallIcon(android.R.drawable.stat_notify_chat)
                    .setAutoCancel(true)
                    .setContentIntent(pi)
                    .setWhen(System.currentTimeMillis())
                    .setShowWhen(true);
            if (Build.VERSION.SDK_INT < 26) b.setDefaults(Notification.DEFAULT_ALL); // 26+ 由渠道决定声音/震动
            int nid = ID_BASE + (int) (chatId % 100000);
            nm.notify(nid, b.build());
            SHOWN.add(nid);
        } catch (Throwable ignore) { }
    }

    /** App 回到前台时清掉该会话的未读通知（以及全部通知）。 */
    public static void clear(Context ctx, long chatId) {
        try {
            NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm == null) return;
            if (chatId > 0) nm.cancel(ID_BASE + (int) (chatId % 100000));
        } catch (Throwable ignore) { }
    }

    /** 用户回到界面：所有消息通知都不必再挂着（只清自己发的，别动前台服务那条常驻通知）。 */
    public static void clearAll(Context ctx) {
        try {
            NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm == null) return;
            for (Integer id : SHOWN.toArray(new Integer[0])) nm.cancel(id);
            SHOWN.clear();
        } catch (Throwable ignore) { }
    }
}
