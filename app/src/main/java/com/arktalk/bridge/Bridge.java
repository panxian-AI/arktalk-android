// ArkTalk 本地桥（Java 版，与桌面端 src/bridge.js 同协议同语义）。
//
// 职责：
//   · HTTP：静态资源（assets/www）+ /api/config + /api/upload（文件直写本机）
//   · UI WebSocket（/ws?token=）：hello/事件广播/rpc
//   · 本机账号（认设备）/ 联系人（手动添加 + 连接地址）/ 本地群（逐成员直发）
//   · 所有消息落本机（LocalStore JSONL），离线消息由 PeerLink 发件箱补发
//   · 文件传输：发方只发卡片存文件待拉；收方点保存才拉取（512KB 分块 + 6 路并发）
//   · 收到未知账号的消息一律忽略（联系人必须手动添加）
package com.arktalk.bridge;

import android.content.Context;

import org.json.JSONArray;
import org.json.JSONObject;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import fi.iki.elonen.NanoHTTPD;
import fi.iki.elonen.NanoWSD;

public class Bridge extends NanoWSD {
    public interface Listener {
        void log(String msg, String level);
    }

    private static final int CHUNK = 512 * 1024;
    private static final int WINDOW = 6;

    private final Context ctx;
    private final File dataDir;
    private final File filesDir;     // 我发出去的文件本体
    private final File downloadsDir; // 收到的文件
    private final LocalStore store;
    private final Listener listener;
    public final String uiToken = UUID.randomUUID().toString().replace("-", "");
    public final int uiPort;
    public final int p2pPort;

    public J profile;                          // {accountId, nickname, avatar}
    public final JSONArray localFriends = new JSONArray();
    public final JSONArray localGroups = new JSONArray();
    public String openp2pToken = "";           // 跨网穿透令牌（两台设备填同一个即可互通）

    private PeerLink link;
    private Process op2pProc;                  // OpenP2P 穿透进程（填了令牌才拉起）
    private final java.util.ArrayDeque<String> op2pLog = new java.util.ArrayDeque<>(); // 最近输出（诊断用）
    private volatile String op2pStatus = "未启用";   // 给人看的一句话状态
    private final Set<NanoWSD.WebSocket> uiSockets = new HashSet<>();
    private final Map<String, Integer> unread = new ConcurrentHashMap<>();
    private final Map<String, JSONObject> outFiles = new ConcurrentHashMap<>(); // fileId -> {name,size}
    private final Map<String, DownloadJob> downloads = new ConcurrentHashMap<>();
    private final ExecutorService pool = Executors.newFixedThreadPool(4);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    private static class DownloadJob {
        String peerId, fileId, name;
        long size;
        File dest;
        OutputStream out;
        int seq, nextWrite;
        long got;
        boolean done, eofSeen;
        long lastProgress = System.currentTimeMillis();
        final Map<Integer, byte[]> buf = new HashMap<>();
        final Set<Integer> inFlight = new HashSet<>();
    }

    public Bridge(Context ctx, File dataDir, int uiPort, int p2pPort, Listener listener) {
        super("127.0.0.1", uiPort);
        this.ctx = ctx;
        this.dataDir = dataDir;
        this.uiPort = uiPort;
        this.p2pPort = p2pPort;
        this.listener = listener;
        this.filesDir = new File(dataDir, "files");
        this.downloadsDir = new File(dataDir, "downloads");
        //noinspection ResultOfMethodCallIgnored
        filesDir.mkdirs();
        //noinspection ResultOfMethodCallIgnored
        downloadsDir.mkdirs();
        this.store = new LocalStore(dataDir);
        loadLocal();
        link = new PeerLink(String.valueOf(profile.optLong("accountId")), p2pPort, new PeerLink.Listener() {
            @Override public void onPeerOnline(String accountId) {
                link.pushProfile(accountId, Bridge.this.profile);
                broadcastPeers();
            }
            @Override public void onPeerOffline(String accountId) { broadcastPeers(); }
            @Override public void onPeerMessage(PeerLink.PeerMsg m) { onPeerMessage(m); }
            @Override public void onPeerProfile(String id, String nickname, String avatar) { onPeerProfile(id, nickname, avatar); }
            @Override public void onFileFrame(String from, JSONObject frame) { onFileFrame(from, frame); }
            @Override public void onEndpointLearned(String accountId, String endpoint) {
                // 对方换网后连进来 → 自动把它的最新 IP 记进联系人（网络环境变化免手填）
                try {
                    for (int i = 0; i < localFriends.length(); i++) {
                        JSONObject f = localFriends.optJSONObject(i);
                        if (f == null || f.optLong("user_id") != Long.parseLong(accountId)) continue;
                        String[] cur = String.valueOf(f.optString("endpoint", "")).split("[\\s,;，；]+");
                        for (String a : cur) if (a.equals(endpoint)) return;
                        f.put("endpoint", endpoint + (cur.length > 0 && !cur[0].isEmpty() ? "," + f.optString("endpoint", "") : ""));
                        saveLocal();
                        broadcastHello();
                        listener.log("自动更新 " + accountId + " 的地址 → " + endpoint, "info");
                        return;
                    }
                } catch (Exception e) { listener.log("学习地址落盘失败：" + e.getMessage(), "warn"); }
            }
            @Override public void log(String msg, String level) { listener.log(msg, level); }
        });
        loadOutRegistry();
        scheduler.scheduleWithFixedDelay(this::watchdog, 15, 15, TimeUnit.SECONDS);
    }

    // ---------- 生命周期 ----------
    public void start() throws java.io.IOException {
        super.start(NanoHTTPD.SOCKET_READ_TIMEOUT, false);
        try {
            link.start();
        } catch (Exception e) {
            throw new java.io.IOException(e.getMessage() == null ? e.toString() : e.getMessage());
        }
        // 启动即恢复联系人里的连接地址并拨号（自检：不用等发消息才发现连不上）
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f != null && !f.optString("endpoint", "").isEmpty()) {
                link.setEndpoint(String.valueOf(f.optLong("user_id")), f.optString("endpoint"));
            }
        }
        refreshRelay(); // 填了穿透令牌：为每个联系人拉隧道
        watchRelay();   // 穿透进程守护：崩溃/被系统清掉后自动重启
        // 心跳自检：每 20 秒广播「哪些账号当前能直连」（列表绿/灰点实时刷新）
        scheduler.scheduleWithFixedDelay(() -> broadcastPeers(), 3, 20, TimeUnit.SECONDS);
        listener.log("界面服务：http://127.0.0.1:" + uiPort + "；P2P 内核：0.0.0.0:" + p2pPort, "info");
    }

    public void stop() {
        scheduler.shutdownNow();
        pool.shutdownNow();
        stopRelay();
        store.close();
        link.stop();
        super.stop();
    }

    // ---------- 跨网穿透（OpenP2P，可选） ----------
    /** 令牌变化或联系人变化后重建隧道：每个联系人一条 127.0.0.1:131xx → 对方 3021。 */
    private void refreshRelay() {
        if (openp2pToken.isEmpty()) { op2pStatus = "未设置令牌"; stopRelay(); return; }
        pool.execute(() -> {
            try {
                File workDir = new File(dataDir, "openp2p");
                //noinspection ResultOfMethodCallIgnored
                workDir.mkdirs();
                long selfId = profile.optLong("accountId");
                org.json.JSONArray apps = new org.json.JSONArray();
                List<String> friendIds = new ArrayList<>();
                for (int i = 0; i < localFriends.length(); i++) {
                    JSONObject f = localFriends.optJSONObject(i);
                    if (f == null) continue;
                    long uid = f.optLong("user_id");
                    friendIds.add(String.valueOf(uid));
                    J app = new J();
                    app.put("AppName", "arktalk-f" + uid).put("Protocol", "tcp")
                       .put("SrcPort", 13100 + i).put("PeerNode", "arktalk-" + uid)
                       .put("DstPort", p2pPort).put("DstHost", "localhost")
                       .put("Enabled", 1); // 不写默认是 0（禁用）！Go 零值
                    apps.put(app);
                }
                J network = new J();
                // OpenP2P v3 的 Token 是 uint64 数值类型（json 严格解析，字符串会导致整个 config.json 加载失败）
                long numToken = 0;
                try { numToken = Long.parseLong(openp2pToken.trim()); } catch (Exception ignore) { }
                if (numToken <= 0) {
                    op2pStatus = "令牌格式无效（必须是纯数字）";
                    listener.log("OpenP2P：令牌无效——必须是 console.openp2p.cn 个人资料里那串数字", "warn");
                    return;
                }
                network.put("Node", "arktalk-" + selfId).put("Token", numToken)
                       .put("ShareBandwidth", 10).put("ServerHost", "api.openp2p.cn").put("ServerPort", 27183);
                J cfg = new J().put("network", network).put("apps", apps);
                writeFile(new File(workDir, "config.json"), cfg.toString().getBytes(StandardCharsets.UTF_8));
                stopRelay();
                // 穿透程序放在 assets 里，首次运行复制到私有目录再执行：
                // Android 10+ 禁止执行"安装时解压的 lib"以外的可执行文件时，
                // targetSdk 28 允许执行应用私有目录下的二进制（Termux 同款做法），
                // 这样也绕开了某些 ROM 对 lib 目录里伪 .so 的拦截（iQOO 实测会闪退）。
                File realExe = new File(workDir, "openp2p-bin");
                try {
                    extractAssetIfNeeded("openp2p/openp2p-arm64", realExe);
                } catch (Exception e) {
                    op2pStatus = "释放穿透程序失败：" + e.getMessage();
                    listener.log("OpenP2P：释放穿透程序失败 " + e.getMessage(), "warn");
                    return;
                }
                if (realExe == null || !realExe.exists()) {
                    op2pStatus = "找不到内置穿透程序（APK 未包含）";
                    listener.log("OpenP2P：找不到内置穿透程序，穿透未启用", "warn");
                    return;
                }
                //noinspection ResultOfMethodCallIgnored
                realExe.setExecutable(true, false);
                // CLI 参数兜底（配置文件万一损坏也不失联）
                List<String> cmd = new ArrayList<>();
                cmd.add(realExe.getAbsolutePath());
                cmd.add("-node"); cmd.add("arktalk-" + selfId);
                cmd.add("-token"); cmd.add(String.valueOf(numToken));
                ProcessBuilder pb = new ProcessBuilder(cmd);
                pb.directory(workDir);
                pb.redirectErrorStream(true);
                op2pProc = pb.start();
                op2pStatus = "已启动，等待登录…";
                op2pLog.clear();
                listener.log("OpenP2P：启动穿透（节点 arktalk-" + selfId + "，" + friendIds.size() + " 条隧道）", "info");
                // 隧道地址加进拨号列表（与局域网地址并存，谁通用谁）
                for (int i = 0; i < friendIds.size(); i++) {
                    link.setEndpoint(friendIds.get(i), "127.0.0.1:" + (13100 + i));
                }
                // 读掉进程输出防止缓冲区塞满，同时保留最近 30 行供界面诊断
                java.io.BufferedReader r = new java.io.BufferedReader(new java.io.InputStreamReader(op2pProc.getInputStream()));
                String line;
                while ((line = r.readLine()) != null) {
                    String t = line.trim();
                    if (t.isEmpty()) continue;
                    op2pNote(t);
                    listener.log("OpenP2P｜" + t.substring(0, Math.min(200, t.length())), "info");
                }
                op2pStatus = "穿透进程已退出（网络切换或被系统清理，30 秒内自动重启）";
            } catch (Exception e) {
                op2pStatus = "启动失败：" + e.getMessage();
                listener.log("OpenP2P 启动失败：" + e.getMessage(), "warn");
            }
        });
    }

    /** 把 openp2p 的一行输出收进诊断环形缓冲，并从关键行提炼状态。 */
    private void op2pNote(String t) {
        synchronized (op2pLog) {
            op2pLog.addLast(t.length() > 200 ? t.substring(0, 200) : t);
            while (op2pLog.size() > 30) op2pLog.removeFirst();
        }
        if (t.matches("(?i).*login ok.*")) {
            op2pStatus = "已登录，节点 arktalk-" + profile.optLong("accountId");
        } else if (t.matches("(?i).*peer online.*")) {
            op2pStatus = "对端节点已上线，隧道已接通";
        } else if (t.matches("(?i).*peer offline.*")) {
            if (op2pStatus.startsWith("已登录")) op2pStatus = "已登录，但对端节点离线（对方穿透未运行）";
        } else if (t.matches("(?i).*(login fail|userNotFound|token.*invalid).*")) {
            op2pStatus = "登录失败：" + t;
        }
    }

    /** 穿透进程守护：进程消失（崩溃/被杀）后自动重启。 */
    private void watchRelay() {
        scheduler.scheduleWithFixedDelay(() -> {
            if (openp2pToken.isEmpty()) return;
            Process p = op2pProc;
            boolean alive;
            if (p == null) alive = false;
            else {
                try { p.exitValue(); alive = false; } catch (IllegalThreadStateException e) { alive = true; }
            }
            if (!alive) refreshRelay();
        }, 30, 30, TimeUnit.SECONDS);
    }

    /** 上一次崩溃的堆栈尾巴（MainActivity 写的 crash.log），没有则返回空串。 */
    private String readCrashTail() {
        try {
            java.io.File f = new java.io.File(ctx.getFilesDir(), "crash.log");
            if (!f.exists()) return "";
            byte[] all = java.nio.file.Files.readAllBytes(f.toPath());
            int from = Math.max(0, all.length - 1500);
            return new String(all, from, all.length - from, StandardCharsets.UTF_8).trim();
        } catch (Throwable t) { return ""; }
    }

    private void stopRelay() {
        if (op2pProc != null) { op2pProc.destroy(); op2pProc = null; }
        op2pStatus = "未运行";
    }

    // ---------- HTTP ----------
    @Override public Response serve(IHTTPSession session) {
        String uri = session.getUri();
        if ("/api/config".equals(uri)) {
            J cfg = new J();
            cfg.put("uiToken", uiToken).put("selfId", profile.optLong("accountId")).put("p2pPort", p2pPort);
            // 本机所有局域网 IPv4（供“复制连接信息”用）
            org.json.JSONArray lan = new org.json.JSONArray();
            try {
                for (java.util.Enumeration<java.net.NetworkInterface> en = java.net.NetworkInterface.getNetworkInterfaces(); en.hasMoreElements(); ) {
                    java.net.NetworkInterface ni = en.nextElement();
                    if (!ni.isUp() || ni.isLoopback() || ni.isVirtual()) continue;
                    for (java.net.InetAddress a : java.util.Collections.list(ni.getInetAddresses())) {
                        if (!a.isLoopbackAddress() && a instanceof java.net.Inet4Address) lan.put(a.getHostAddress());
                    }
                }
            } catch (Exception ignore) { }
            cfg.put("lanAddrs", lan);
            cfg.put("op2pTokenSet", !openp2pToken.isEmpty());
            return newFixedLengthResponse(Response.Status.OK, "application/json", cfg.toString());
        }
        if ("/api/upload".equals(uri) && Method.POST.equals(session.getMethod())) {
            if (!uiToken.equals(param(session, "token"))) return notFound();
            return upload(session);
        }
        if ("/ws".equals(uri)) return super.serve(session);
        String path = "/".equals(uri) ? "index.html" : uri.substring(1);
        if (path.contains("..")) return notFound();
        byte[] body = readAsset("www/" + path);
        if (body == null) return notFound();
        return newFixedLengthResponse(Response.Status.OK, mimeOf(path), new ByteArrayInputStream(body), (long) body.length);
    }

    private Response notFound() {
        return newFixedLengthResponse(Response.Status.NOT_FOUND, "text/plain", "not found");
    }

    private static String param(IHTTPSession session, String key) {
        String q = session.getQueryParameterString();
        if (q == null) return null;
        for (String p : q.split("&")) {
            int i = p.indexOf('=');
            if (i > 0 && key.equals(p.substring(0, i))) {
                try { return java.net.URLDecoder.decode(p.substring(i + 1), "UTF-8"); } catch (Exception e) { return p.substring(i + 1); }
            }
        }
        return null;
    }

    private static String mimeOf(String path) {
        String p = path.toLowerCase();
        if (p.endsWith(".html")) return "text/html; charset=utf-8";
        if (p.endsWith(".js")) return "text/javascript; charset=utf-8";
        if (p.endsWith(".css")) return "text/css; charset=utf-8";
        if (p.endsWith(".png")) return "image/png";
        if (p.endsWith(".jpg") || p.endsWith(".jpeg")) return "image/jpeg";
        if (p.endsWith(".ico")) return "image/x-icon";
        if (p.endsWith(".svg")) return "image/svg+xml";
        return "application/octet-stream";
    }

    private byte[] readAsset(String path) {
        try (InputStream in = ctx.getAssets().open(path);
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buf = new byte[64 * 1024];
            int n;
            while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
            return out.toByteArray();
        } catch (Exception e) {
            return null;
        }
    }

    /** 把 assets 里的可执行程序释放到私有目录（大小一致则跳过，避免每次重写 10MB）。 */
    private void extractAssetIfNeeded(String assetPath, File dest) throws Exception {
        // 旧版本（v0.5.7 及之前）会在此路径留一个指向 lib 目录 libopenp2p.so 的符号链接；
        // 新版 APK 不再内置该 lib 后链接悬空：File.exists() 对它返回 false，
        // 但 FileOutputStream 打开悬空链接会 ENOENT——必须先识别并清掉
        java.nio.file.Path destPath = dest.toPath();
        if (java.nio.file.Files.isSymbolicLink(destPath)) {
            java.nio.file.Files.delete(destPath);
        } else if (dest.exists() && !dest.isFile()) {
            throw new Exception("路径被非普通文件占用：" + dest);
        }
        long expected = -1;
        try (java.io.InputStream probe = ctx.getAssets().openFd(assetPath).createInputStream()) {
            expected = ctx.getAssets().openFd(assetPath).getLength();
        } catch (Exception ignore) { /* 压缩存储时无 openFd，直接按内容复制 */ }
        if (dest.exists() && dest.isFile() && expected > 0 && dest.length() == expected) return;
        //noinspection ResultOfMethodCallIgnored
        dest.getParentFile().mkdirs();
        // 覆盖写之前先删旧文件，规避残留只读属性/异常文件导致的 open failed
        if (dest.exists()) { /*noinspection ResultOfMethodCallIgnored*/ dest.delete(); }
        try (java.io.InputStream in = ctx.getAssets().open(assetPath);
             java.io.FileOutputStream out = new java.io.FileOutputStream(dest)) {
            byte[] buf = new byte[128 * 1024];
            int n;
            while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
        }
        //noinspection ResultOfMethodCallIgnored
        dest.setReadable(true, false);
        //noinspection ResultOfMethodCallIgnored
        dest.setExecutable(true, false);
    }

    private Response upload(IHTTPSession session) {
        try {
            String name = param(session, "name");
            if (name == null || name.isEmpty()) name = "file";
            name = name.replaceAll("[\\\\/:*?\"<>|]", "_");
            if (name.length() > 120) name = name.substring(0, 120);
            if (name.isEmpty()) name = "file";
            String fid = UUID.randomUUID().toString();
            File dest = new File(filesDir, fid);
            long size = 0;
            try (InputStream in = session.getInputStream();
                 OutputStream out = new FileOutputStream(dest)) {
                byte[] buf = new byte[64 * 1024];
                int n;
                while ((n = in.read(buf)) > 0) { out.write(buf, 0, n); size += n; }
            }
            outFiles.put(fid, new J().put("name", name).put("size", size));
            saveOutRegistry();
            listener.log("上传完成：" + name + "（" + size + " B）", "info");
            J resp = new J().put("fileId", fid).put("name", name).put("size", size);
            return newFixedLengthResponse(Response.Status.OK, "application/json", resp.toString());
        } catch (Exception e) {
            listener.log("上传失败：" + e.getMessage(), "warn");
            return newFixedLengthResponse(Response.Status.INTERNAL_ERROR, "text/plain", "upload failed");
        }
    }

    // ---------- UI WebSocket ----------
    @Override protected WebSocket openWebSocket(IHTTPSession handshake) {
        if (!uiToken.equals(param(handshake, "token"))) {
            // 拒绝：返回的 socket 立即关闭
            return new UiSocket(handshake, true);
        }
        return new UiSocket(handshake, false);
    }

    private class UiSocket extends NanoWSD.WebSocket {
        boolean bad;
        UiSocket(IHTTPSession hs, boolean bad) { super(hs); this.bad = bad; }
        @Override protected void onOpen() {
            if (bad) {
                try { close(NanoWSD.WebSocketFrame.CloseCode.NormalClosure, "bad token", false); } catch (Exception ignore) { }
                return;
            }
            synchronized (uiSockets) { uiSockets.add(this); }
            sendToUi(this, helloPayload());
        }
        @Override protected void onClose(NanoWSD.WebSocketFrame.CloseCode code, String reason, boolean initiatedByRemote) {
            synchronized (uiSockets) { uiSockets.remove(this); }
        }
        @Override protected void onMessage(NanoWSD.WebSocketFrame frame) {
            if (frame.getOpCode() != NanoWSD.WebSocketFrame.OpCode.Text) return;
            String message;
            try { message = frame.getTextPayload(); } catch (Exception e) { return; }
            JSONObject msg;
            try { msg = new JSONObject(message); } catch (Exception e) { return; }
            pool.execute(() -> handleUiFrame(this, msg));
        }
        @Override protected void onPong(NanoWSD.WebSocketFrame f) { }
        @Override protected void onException(java.io.IOException e) {
            synchronized (uiSockets) { uiSockets.remove(this); }
        }
    }

    private void handleUiFrame(NanoWSD.WebSocket ws, JSONObject msg) {
        String type = msg.optString("type", "");
        switch (type) {
            case "history": { // 本机记录（唯一来源，离线信息留在本机）
                J resp = new J();
                resp.put("type", "history")
                        .put("chatKey", msg.optString("chatKey", ""))
                        .put("messages", store.read(msg.optString("chatKey", ""), msg.optInt("limit", 50)))
                        .put("source", "local");
                sendToUi(ws, resp);
                break;
            }
            case "read": {
                unread.put(msg.optString("chatKey", ""), 0);
                J b = new J();
                b.put("type", "unread").put("unread", unreadJson());
                broadcast(b);
                break;
            }
            case "rpc": {
                J resp = new J();
                resp.put("type", "action-result").put("reqId", msg.optString("reqId", ""));
                try {
                    Object data = rpc(msg.optString("name", ""), msg.optJSONObject("params") == null ? new J() : msg.optJSONObject("params"));
                    resp.put("ok", true);
                    if (data != null) resp.put("data", data);
                } catch (Exception e) {
                    resp.put("ok", false).put("error", e.getMessage() == null ? e.toString() : e.getMessage());
                }
                sendToUi(ws, resp);
                break;
            }
            default: break;
        }
    }

    private void sendToUi(NanoWSD.WebSocket ws, JSONObject obj) {
        try { ws.send(obj.toString()); } catch (Exception ignore) { }
    }

    private void broadcast(JSONObject obj) {
        String s = obj.toString();
        synchronized (uiSockets) {
            for (NanoWSD.WebSocket ws : uiSockets) {
                try { ws.send(s); } catch (Exception ignore) { }
            }
        }
    }

    private JSONObject unreadJson() {
        J m = new J();
        for (Map.Entry<String, Integer> e : unread.entrySet()) m.put(e.getKey(), e.getValue());
        return m;
    }

    // ---------- RPC（软件功能，全部手动操作） ----------
    private Object rpc(String name, JSONObject p) throws Exception {
        switch (name) {
            case "set-profile": return setProfile(p);
            case "add-friend": return addFriend(p);
            case "remove-friend": return removeFriend(p);
            case "remove-group": return removeGroup(p);
            case "create-group": return createGroup(p);
            case "send-private": return sendPrivate(p);
            case "send-to-group": return sendToGroup(p);
            case "send-file": return sendFile(p);
            case "download-file": return downloadFile(p);
            case "peers": return new J().put("peers", link.onlineMap());
            case "relay-status": {
                J j = new J();
                Process pr = op2pProc;
                boolean alive;
                if (pr == null) alive = false;
                else { try { pr.exitValue(); alive = false; } catch (IllegalThreadStateException e) { alive = true; } }
                j.put("tokenSet", !openp2pToken.isEmpty());
                j.put("running", alive);
                j.put("node", "arktalk-" + profile.optLong("accountId"));
                j.put("status", op2pStatus);
                JSONArray arr = new JSONArray();
                synchronized (op2pLog) { for (String s : op2pLog) arr.put(s); }
                j.put("log", arr);
                j.put("crash", readCrashTail());
                return j;
            }
            case "set-openp2p-token": return setOpenP2pToken(p);
            default: throw new Exception("未知操作：" + name);
        }
    }

    private JSONObject setOpenP2pToken(JSONObject p) {
        openp2pToken = p == null ? "" : p.optString("token", "").trim();
        saveLocal();
        refreshRelay();
        listener.log(openp2pToken.isEmpty() ? "跨网穿透已停用" : "跨网穿透已启用", "info");
        return new J().put("enabled", !openp2pToken.isEmpty());
    }

    private JSONObject setProfile(JSONObject p) {
        if (p.has("nickname")) profile.put("nickname", p.optString("nickname", "").trim());
        if (p.has("avatar")) profile.put("avatar", p.optString("avatar", ""));
        saveLocal();
        broadcastHello();
        for (String id : peersKeySet()) link.pushProfile(id, profile);
        return new J().put("profile", profile);
    }

    private Set<String> peersKeySet() {
        Set<String> out = new HashSet<>();
        JSONObject m = link.onlineMap();
        java.util.Iterator<String> it = m.keys();
        while (it.hasNext()) out.add(it.next());
        return out;
    }

    private JSONObject addFriend(JSONObject p) throws Exception {
        String userId = p.optString("userId", "").trim();
        long uid;
        try { uid = Long.parseLong(userId); } catch (Exception e) { throw new Exception("请输入有效的账号（数字）"); }
        if (uid <= 0) throw new Exception("请输入有效的账号（数字）");
        JSONObject f = findFriend(uid);
        boolean added = false;
        if (f == null) {
            f = new J().put("user_id", uid)
                    .put("nickname", "").put("remark", p.optString("remark", "").trim())
                    .put("endpoint", "").put("avatar", "");
            localFriends.put(f);
            added = true;
        } else if (p.has("remark")) {
            f.put("remark", p.optString("remark", "").trim());
        }
        String endpoint = p.optString("endpoint", "").trim();
        if (!endpoint.isEmpty()) {
            f.put("endpoint", endpoint);
            link.setEndpoint(String.valueOf(uid), endpoint);
        }
        saveLocal();
        broadcastHello();
        refreshRelay(); // 联系人变化 → 重建穿透隧道
        return new J().put("added", added).put("user_id", uid);
    }

    private JSONObject removeFriend(JSONObject p) throws Exception {
        long uid = p.optLong("userId", -1);
        int before = localFriends.length();
        JSONArray keptFriends = new JSONArray();
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f == null || f.optLong("user_id") == uid) continue;
            keptFriends.put(f);
        }
        // JSONArray 没有原位过滤：清空后回填保留项
        for (int i = localFriends.length() - 1; i >= 0; i--) localFriends.remove(i);
        for (int i = 0; i < keptFriends.length(); i++) localFriends.put(keptFriends.opt(i));
        // 从本地群里也移除该成员
        for (int i = 0; i < localGroups.length(); i++) {
            JSONObject g = localGroups.optJSONObject(i);
            if (g == null) continue;
            JSONArray members = g.optJSONArray("members") == null ? new JSONArray() : g.optJSONArray("members");
            JSONArray keptMembers = new JSONArray();
            for (int j = 0; j < members.length(); j++) {
                JSONObject m = members.optJSONObject(j);
                if (m == null || m.optLong("user_id") == uid) continue;
                keptMembers.put(m);
            }
            g.put("members", keptMembers);
        }
        saveLocal();
        broadcastHello();
        refreshRelay();
        return new J().put("removed", before != localFriends.length());
    }

    /** 删除本地群（仅本机移除；聊天记录保留）。 */
    private JSONObject removeGroup(JSONObject p) throws Exception {
        long gid = p.optLong("groupId", -1);
        int before = localGroups.length();
        JSONArray kept = new JSONArray();
        for (int i = 0; i < localGroups.length(); i++) {
            JSONObject g = localGroups.optJSONObject(i);
            if (g == null || g.optLong("group_id") == gid) continue;
            kept.put(g);
        }
        for (int i = localGroups.length() - 1; i >= 0; i--) localGroups.remove(i);
        for (int i = 0; i < kept.length(); i++) localGroups.put(kept.opt(i));
        saveLocal();
        broadcastHello();
        return new J().put("removed", before != localGroups.length());
    }

    private JSONObject createGroup(JSONObject p) throws Exception {
        String gname = p.optString("name", "").trim();
        if (gname.isEmpty()) throw new Exception("群名称不能为空");
        JSONArray memberIds = p.optJSONArray("memberIds") == null ? new JSONArray() : p.optJSONArray("memberIds");
        Set<Long> members = new HashSet<>();
        for (int i = 0; i < memberIds.length(); i++) {
            long v = memberIds.optLong(i, -1);
            if (v > 0) members.add(v);
        }
        if (members.isEmpty()) throw new Exception("至少选择一名成员");
        JSONArray ms = new JSONArray();
        for (Long uid : members) ms.put(new J().put("user_id", uid));
        J group = new J().put("group_id", System.currentTimeMillis())
                .put("group_name", gname).put("members", ms).put("local", true);
        localGroups.put(group);
        saveLocal();
        broadcastHello();
        return new J().put("group_id", group.optLong("group_id")).put("group_name", gname).put("memberCount", members.size());
    }

    /** 经 P2P 发 segs 给某联系人，落本机账并广播界面。 */
    private JSONObject sendToPeerPersist(long uid, JSONArray segs) throws Exception {
        JSONObject contact = findFriend(uid);
        if (contact == null) throw new Exception("对方不在联系人列表，请先手动添加");
        String endpoint = contact.optString("endpoint", "");
        if (!endpoint.isEmpty()) link.setEndpoint(String.valueOf(uid), endpoint);
        JSONObject envelope = link.send(String.valueOf(uid), segs);
        J record = new J()
                .put("message_id", envelope.optString("id", ""))
                .put("time", envelope.optLong("time"))
                .put("sender", new J().put("user_id", profile.optLong("accountId")).put("nickname", profile.optString("nickname", "").isEmpty() ? "我" : profile.optString("nickname", "我")))
                .put("user_id", profile.optLong("accountId"))
                .put("message", segs)
                .put("raw_message", "")
                .put("self_sent", true)
                .put("queued", envelope.optBoolean("queued", false));
        try { store.append("p" + uid, record); } catch (Exception e) { listener.log("落盘失败：" + e.getMessage(), "warn"); }
        J b = new J().put("type", "self-msg").put("chatKey", "p" + uid).put("record", record);
        broadcast(b);
        return new J().put("queued", record.optBoolean("queued", false)).put("messageId", envelope.optString("id", ""));
    }

    private JSONObject sendPrivate(JSONObject p) throws Exception {
        long uid = p.optLong("userId", -1);
        JSONArray segs = p.optJSONArray("segs") == null ? new JSONArray() : p.optJSONArray("segs");
        if (segs.length() == 0) throw new Exception("空消息");
        return sendToPeerPersist(uid, segs);
    }

    private JSONObject sendFile(JSONObject p) throws Exception {
        long uid = p.optLong("userId", -1);
        String fid = p.optString("fileId", "").trim();
        JSONObject info = outFiles.get(fid);
        if (info == null) throw new Exception("文件不存在或已过期，请重新选择");
        JSONArray segs = new JSONArray().put(new J().put("type", "file")
                .put("data", new J().put("file_id", fid).put("name", info.optString("name", "")).put("size", info.optLong("size"))));
        return sendToPeerPersist(uid, segs);
    }

    private JSONObject sendToGroup(JSONObject p) throws Exception {
        long gid = p.optLong("groupId", -1);
        JSONObject group = null;
        for (int i = 0; i < localGroups.length(); i++) {
            JSONObject g = localGroups.optJSONObject(i);
            if (g != null && g.optLong("group_id") == gid) { group = g; break; }
        }
        if (group == null) throw new Exception("本地群不存在");
        JSONArray segs = p.optJSONArray("message") == null ? new JSONArray() : p.optJSONArray("message");
        if (segs.length() == 0) throw new Exception("空消息");
        int failed = 0;
        JSONArray members = group.optJSONArray("members") == null ? new JSONArray() : group.optJSONArray("members");
        for (int i = 0; i < members.length(); i++) {
            long uid = members.optJSONObject(i) == null ? -1 : members.optJSONObject(i).optLong("user_id");
            try {
                link.send(String.valueOf(uid), segs);
            } catch (Exception e) {
                failed++;
            }
        }
        J record = new J()
                .put("message_id", "local_" + gid + "_" + System.currentTimeMillis())
                .put("time", System.currentTimeMillis() / 1000)
                .put("sender", new J().put("user_id", profile.optLong("accountId")).put("nickname", profile.optString("nickname", "").isEmpty() ? "我" : profile.optString("nickname", "我")))
                .put("user_id", profile.optLong("accountId"))
                .put("group_id", gid)
                .put("message", segs)
                .put("raw_message", "")
                .put("self_sent", true);
        try { store.append("g" + gid, record); } catch (Exception e) { listener.log("群消息落盘失败：" + e.getMessage(), "warn"); }
        broadcast(new J().put("type", "self-msg").put("chatKey", "g" + gid).put("record", record));
        return new J().put("failed", failed);
    }

    // ---------- 文件传输（收方驱动） ----------
    private JSONObject downloadFile(JSONObject p) throws Exception {
        String peerId = String.valueOf(p.opt("userId"));
        String fid = p.optString("fileId", "").trim();
        if (peerId.isEmpty() || fid.isEmpty()) throw new Exception("参数缺失");
        boolean isFriend = false;
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f != null && String.valueOf(f.optLong("user_id")).equals(peerId)) { isFriend = true; break; }
        }
        if (!isFriend) throw new Exception("只能向联系人下载文件");
        if (downloads.containsKey(fid)) return new J().put("started", true).put("exists", true);
        long total = Math.max(0, p.optLong("size", 0));
        String safe = p.optString("name", "file").replaceAll("[\\\\/:*?\"<>|]", "_");
        if (safe.length() > 120) safe = safe.substring(0, 120);
        if (safe.isEmpty()) safe = "file";
        File dest = uniqueDownloadPath(safe);
        DownloadJob job = new DownloadJob();
        job.peerId = peerId; job.fileId = fid; job.name = safe; job.size = total; job.dest = dest;
        job.out = new FileOutputStream(dest);
        downloads.put(fid, job);
        pool.execute(() -> reqMoreChunks(job));
        listener.log("开始下载 " + safe + "（来自 " + peerId + "）", "info");
        return new J().put("started", true);
    }

    private File uniqueDownloadPath(String name) {
        File dest = new File(downloadsDir, name);
        String ext = "";
        int dot = name.lastIndexOf('.');
        String base = name;
        if (dot > 0) { ext = name.substring(dot); base = name.substring(0, dot); }
        int i = 1;
        while (dest.exists()) dest = new File(downloadsDir, base + "(" + (i++) + ")" + ext);
        return dest;
    }

    /** 并发窗口：同时挂 6 个块请求在管道里（多路并行）。 */
    private void reqMoreChunks(DownloadJob job) {
        if (job.done || job.eofSeen) return;
        while (job.inFlight.size() < WINDOW) {
            long offset = (long) job.seq * CHUNK;
            if (job.size > 0 && offset >= job.size) return;
            int seq = job.seq++;
            job.inFlight.add(seq);
            J req = new J().put("type", "file-req").put("fileId", job.fileId).put("seq", seq).put("chunkSize", CHUNK);
            if (!link.sendFrame(job.peerId, req)) {
                job.inFlight.remove(seq);
                abortDownload(job.fileId, "对方设备离线，无法传输");
                return;
            }
        }
    }

    private void onFileChunk(String from, JSONObject f) {
        DownloadJob job = downloads.get(f.optString("fileId", ""));
        if (job == null || !job.peerId.equals(from) || job.done) return;
        int seq = f.optInt("seq", -1);
        if (!job.inFlight.contains(seq)) return;
        job.inFlight.remove(seq);
        if (f.optBoolean("eof", false)) job.eofSeen = true;
        byte[] data;
        try { data = android.util.Base64.decode(f.optString("data", ""), android.util.Base64.DEFAULT); } catch (Exception e) { data = new byte[0]; }
        job.buf.put(seq, data);
        job.lastProgress = System.currentTimeMillis();
        writeSeq(job);
        pool.execute(() -> reqMoreChunks(job));
        broadcast(new J().put("type", "file-progress").put("fileId", job.fileId).put("received", job.got).put("size", job.size));
        if (job.size > 0 ? job.got >= job.size : (job.eofSeen && job.inFlight.isEmpty() && job.buf.isEmpty())) {
            finishDownload(job);
        }
    }

    /** 乱序块按序落盘。 */
    private void writeSeq(DownloadJob job) {
        while (job.buf.containsKey(job.nextWrite)) {
            byte[] b = job.buf.remove(job.nextWrite);
            try { job.out.write(b); } catch (Exception e) { listener.log("写盘失败：" + e.getMessage(), "warn"); }
            job.got += b.length;
            job.nextWrite++;
        }
    }

    private void finishDownload(DownloadJob job) {
        if (job.done) return;
        job.done = true;
        try { job.out.close(); } catch (Exception ignore) { }
        downloads.remove(job.fileId);
        try { link.sendFrame(job.peerId, new J().put("type", "file-done").put("fileId", job.fileId)); } catch (Exception ignore) { }
        broadcast(new J().put("type", "file-done").put("fileId", job.fileId)
                .put("name", job.name).put("path", job.dest.getAbsolutePath()).put("size", job.size));
        listener.log("文件已保存：" + job.dest.getAbsolutePath(), "info");
    }

    private void abortDownload(String fid, String reason) {
        DownloadJob job = downloads.remove(fid);
        if (job == null) return;
        job.done = true;
        try { job.out.close(); } catch (Exception ignore) { }
        //noinspection ResultOfMethodCallIgnored
        job.dest.delete();
        broadcast(new J().put("type", "file-error").put("fileId", fid).put("error", reason));
        listener.log("下载中止：" + reason, "warn");
    }

    private void watchdog() {
        long now = System.currentTimeMillis();
        for (DownloadJob job : new HashSet<>(downloads.values())) {
            if (now - job.lastProgress > 90000) abortDownload(job.fileId, "传输超时");
        }
    }

    /** 我发出去的文件：对方来要哪块就读哪块。 */
    private void onFileFrame(String from, JSONObject f) {
        String type = f.optString("type", "");
        switch (type) {
            case "file-req": {
                pool.execute(() -> serveChunk(from, f));
                break;
            }
            case "file-chunk": {
                onFileChunk(from, f);
                break;
            }
            case "file-done": {
                broadcast(new J().put("type", "file-ack").put("fileId", f.optString("fileId", "")));
                break;
            }
            case "file-abort": {
                String fid = f.optString("fileId", "");
                if (downloads.containsKey(fid)) abortDownload(fid, "对方中止：" + f.optString("reason", ""));
                broadcast(new J().put("type", "file-error").put("fileId", fid).put("error", f.optString("reason", "对方中止")));
                break;
            }
            default: break;
        }
    }

    private void serveChunk(String from, JSONObject f) {
        try {
            String fid = f.optString("fileId", "");
            JSONObject info = outFiles.get(fid);
            if (info == null) { link.sendFrame(from, new J().put("type", "file-abort").put("fileId", fid).put("reason", "文件不存在")); return; }
            int seq = f.optInt("seq", -1);
            if (seq < 0) return;
            int chunkSize = f.optInt("chunkSize", CHUNK);
            if (chunkSize < 64 * 1024) chunkSize = 64 * 1024;
            if (chunkSize > 2 * 1024 * 1024) chunkSize = 2 * 1024 * 1024;
            File file = new File(filesDir, fid);
            // 路径归属校验：fileId 必须真的落在 filesDir 里，防止对端用 .. 穿越读任意文件
            if (!file.getCanonicalPath().startsWith(filesDir.getCanonicalPath() + File.separator)) {
                link.sendFrame(from, new J().put("type", "file-abort").put("fileId", fid).put("reason", "文件不存在"));
                return;
            }
            byte[] buf = new byte[chunkSize];
            int n;
            try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
                raf.seek((long) seq * chunkSize);
                n = raf.read(buf);
            }
            if (n < 0) n = 0;
            J chunk = new J().put("type", "file-chunk").put("fileId", fid).put("seq", seq)
                    .put("data", android.util.Base64.encodeToString(buf, 0, n, android.util.Base64.NO_WRAP))
                    .put("eof", n < chunkSize);
            link.sendFrame(from, chunk);
        } catch (Exception e) {
            link.sendFrame(from, new J().put("type", "file-abort").put("fileId", f.optString("fileId", "")).put("reason", "文件读取失败"));
        }
    }

    // ---------- P2P 事件 ----------
    /** 收到对方设备的消息：只有手动添加过的联系人才收（完全独立，不认陌生人）。 */
    private void onPeerMessage(PeerLink.PeerMsg m) {
        String key = "p" + m.from;
        JSONObject contact = findFriendByStringId(m.from);
        if (contact == null) { listener.log("忽略来自未知账号 " + m.from + " 的消息", "warn"); return; }
        String name = contact.optString("remark", "");
        if (name.isEmpty()) name = contact.optString("nickname", "");
        if (name.isEmpty()) name = "账号 " + m.from;
        J record = new J()
                .put("message_id", m.id)
                .put("time", m.time)
                .put("sender", new J().put("user_id", Long.parseLong(m.from)).put("nickname", name))
                .put("user_id", Long.parseLong(m.from))
                .put("message", m.segs)
                .put("raw_message", "");
        try { store.append(key, record); } catch (Exception e) { listener.log("落盘失败：" + e.getMessage(), "warn"); }
        unread.put(key, unread.getOrDefault(key, 0) + 1);
        J b = new J().put("type", "event").put("chatKey", key).put("record", record)
                .put("unread", unreadJson()).put("chats", chatSummaries());
        broadcast(b);
    }

    /** 对方资料自报：更新联系人昵称/头像（备注优先，不被覆盖）。 */
    private void onPeerProfile(String accountId, String nickname, String avatar) {
        JSONObject f = findFriendByStringId(accountId);
        if (f == null) return;
        boolean changed = false;
        try {
            if (!nickname.isEmpty() && f.optString("nickname", "").isEmpty()) { f.put("nickname", nickname); changed = true; }
            if (!avatar.isEmpty() && !avatar.equals(f.optString("avatar", ""))) { f.put("avatar", avatar); changed = true; }
        } catch (Exception ignore) { }
        if (changed) { saveLocal(); broadcastHello(); }
    }

    // ---------- 本机数据（账号/联系人/群，全部留在本机） ----------
    private File localPath() { return new File(dataDir, "contacts.json"); }

    private void loadLocal() {
        profile = null;
        try {
            JSONObject j = new JSONObject(new String(readFile(localPath()), StandardCharsets.UTF_8));
            JSONObject parsed = j.optJSONObject("profile");
            if (parsed != null) {
                J np = new J();
                java.util.Iterator<String> it = parsed.keys();
                while (it.hasNext()) { String k = it.next(); np.put(k, parsed.opt(k)); }
                profile = np;
            }
            JSONArray friends = j.optJSONArray("localFriends");
            JSONArray groups = j.optJSONArray("localGroups");
            if (friends != null) for (int i = 0; i < friends.length(); i++) localFriends.put(friends.get(i));
            if (groups != null) for (int i = 0; i < groups.length(); i++) localGroups.put(groups.get(i));
            openp2pToken = j.optString("openp2pToken", "");
        } catch (Exception ignore) { }
        if (profile == null) {
            // 账号认设备：首次运行自动生成本机账号 ID，无需注册
            long accountId = 100000000L + (long) (Math.random() * 900000000L);
            profile = new J().put("accountId", accountId).put("nickname", "").put("avatar", "");
            saveLocal();
        }
    }

    private void saveLocal() {
        try {
            J j = new J().put("profile", profile).put("localFriends", localFriends).put("localGroups", localGroups)
                    .put("openp2pToken", openp2pToken);
            writeFile(localPath(), j.toString().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) { listener.log("本机数据保存失败：" + e.getMessage(), "warn"); }
    }

    private JSONObject findFriend(long uid) {
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f != null && f.optLong("user_id") == uid) return f;
        }
        return null;
    }

    private JSONObject findFriendByStringId(String uid) {
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f != null && String.valueOf(f.optLong("user_id")).equals(uid)) return f;
        }
        return null;
    }

    // ---------- 文件登记 ----------
    private File outRegistryPath() { return new File(filesDir, "registry.json"); }

    private void loadOutRegistry() {
        try {
            JSONObject j = new JSONObject(new String(readFile(outRegistryPath()), StandardCharsets.UTF_8));
            java.util.Iterator<String> it = j.keys();
            while (it.hasNext()) {
                String k = it.next();
                outFiles.put(k, j.optJSONObject(k) == null ? new J() : j.optJSONObject(k));
            }
        } catch (Exception ignore) { }
    }

    private void saveOutRegistry() {
        try {
            J j = new J();
            for (Map.Entry<String, JSONObject> e : outFiles.entrySet()) j.put(e.getKey(), e.getValue());
            writeFile(outRegistryPath(), j.toString().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) { listener.log("文件登记保存失败：" + e.getMessage(), "warn"); }
    }

    private static byte[] readFile(File f) throws Exception {
        try (FileInputStream in = new FileInputStream(f);
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buf = new byte[64 * 1024];
            int n;
            while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
            return out.toByteArray();
        }
    }

    private static void writeFile(File f, byte[] data) throws Exception {
        try (FileOutputStream out = new FileOutputStream(f)) { out.write(data); }
    }

    // ---------- 界面载荷 ----------
    private JSONObject helloPayload() {
        J p = new J();
        p.put("type", "hello")
                .put("self", profile)
                .put("friends", localFriends)
                .put("groups", localGroups)
                .put("chats", chatSummaries())
                .put("peers", link.onlineMap());
        return p;
    }

    private void broadcastHello() { broadcast(helloPayload()); }

    private void broadcastPeers() { broadcast(new J().put("type", "peers").put("peers", link.onlineMap())); }

    /** 本机会话摘要（供界面左侧列表）——只认本机联系人/本地群。 */
    private JSONArray chatSummaries() {
        Set<String> valid = new HashSet<>();
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f != null) valid.add("p" + f.optLong("user_id"));
        }
        for (int i = 0; i < localGroups.length(); i++) {
            JSONObject g = localGroups.optJSONObject(i);
            if (g != null) valid.add("g" + g.optLong("group_id"));
        }
        JSONArray out = new JSONArray();
        for (LocalStore.ChatSummary c : store.listChats()) {
            if (!valid.contains(c.chatKey)) continue;
            J o = new J().put("chatKey", c.chatKey).put("lastTime", c.lastTime)
                    .put("lastPreview", previewOf(c.lastRecord))
                    .put("unread", unread.getOrDefault(c.chatKey, 0));
            out.put(o);
        }
        return out;
    }

    /** 会话列表预览文本（与桌面端 message-util.js 同语义）。 */
    private static String previewOf(JSONObject record) {
        if (record == null) return "";
        JSONArray segs = record.optJSONArray("message");
        if (segs == null) return "";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < segs.length(); i++) {
            JSONObject s = segs.optJSONObject(i);
            if (s == null) continue;
            String t = s.optString("type", "");
            switch (t) {
                case "text": sb.append(s.optJSONObject("data") == null ? "" : s.optJSONObject("data").optString("text", "")); break;
                case "image": sb.append("[图片]"); break;
                case "face": sb.append("[表情]"); break;
                case "record": sb.append("[语音]"); break;
                case "video": sb.append("[视频]"); break;
                case "file": sb.append("[文件]"); break;
                case "at": sb.append("@").append(s.optJSONObject("data") == null ? "" : s.optJSONObject("data").optString("qq", "")); break;
                case "reply": sb.append("[回复]"); break;
                case "json": case "ark": sb.append("[卡片]"); break;
                default: sb.append("[").append(t).append("]");
            }
        }
        String r = sb.toString();
        return r.length() > 60 ? r.substring(0, 60) : r;
    }
}
