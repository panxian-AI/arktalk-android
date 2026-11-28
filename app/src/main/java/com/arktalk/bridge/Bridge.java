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
import android.content.Intent;
import android.net.Uri;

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
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import fi.iki.elonen.NanoHTTPD;
import fi.iki.elonen.NanoWSD;

public class Bridge extends NanoWSD {
    public interface Listener {
        void log(String msg, String level);
    }

    private static final int CHUNK = 1024 * 1024;   // 1MB 分块（base64 后 1.33MB/帧，实测可承受）
    private static final int WINDOW = 10;           // 并发窗口 10 路（隧道 RTT 高，靠并行喂满带宽）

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
    public final JSONArray friendRequests = new JSONArray(); // 好友申请 [{id,from,name,message,time,direction,status}]
    private final java.util.Set<String> tempRelayIds = new java.util.HashSet<>(); // 申请期间临时隧道账号
    public String openp2pToken = "";           // 当前生效的跨网穿透令牌
    public JSONArray openp2pTokens = new JSONArray(); // 保存的多个令牌 [{id,name,token}]

    private PeerLink link;
    private Process op2pProc;                  // OpenP2P 穿透进程（填了令牌才拉起）
    private final Object relayLock = new Object(); // 重建隧道串行化，避免并发拉起两个实例
    private final java.util.ArrayDeque<String> op2pLog = new java.util.ArrayDeque<>(); // 最近输出（诊断用）
    private volatile String op2pStatus = "未启用";   // 给人看的一句话状态
    private final Set<NanoWSD.WebSocket> uiSockets = new HashSet<>();
    private final Map<String, Integer> unread = new ConcurrentHashMap<>();
    // 已读回执：readMarks = 对方读到哪一刻（落盘）；readPending = 对方离线时挂起的回执
    private final Map<String, Long> readMarks = new ConcurrentHashMap<>();
    private final Map<String, Long> readSent = new ConcurrentHashMap<>();
    private final Map<String, Long> readPending = new ConcurrentHashMap<>();
    // 撤回标记（chatKey -> 已撤回的消息 id 集合），不动消息文件
    private final Map<String, Set<String>> recalled = new ConcurrentHashMap<>();
    // 已下载登记：fileId -> {where, path, size, time}，回答"下没下过"（落盘持久）
    private final Map<String, JSONObject> downloadsDone = new ConcurrentHashMap<>();
    private final Map<String, JSONObject> outFiles = new ConcurrentHashMap<>(); // fileId -> {name,size}
    private final Map<String, DownloadJob> downloads = new ConcurrentHashMap<>();
    // 原生文件选择：页面发 rpc"pick-file" → 系统选择器 → MainActivity 回传 → 这里直接发送。
    // 全程不经手页面（页面可以重载/重建都不影响），解决"选完文件跳回初始界面、发送失败"。
    /** 系统选择器必须由 Activity startActivityForResult 发起：从 Service 上下文 startActivity 拿不到
     *  onActivityResult 回传，选择结果会丢、pendingPick 永远挂着（"已有一个文件选择正在进行"卡死）。 */
    public interface PickStarter { boolean startPick(Intent intent); }
    public volatile PickStarter pickStarter;
    private volatile JSONObject pendingPick; // {uid, kind, original, chatKey}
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
        final Map<Integer, Long> reqAt = new HashMap<>();   // seq -> 请求时刻（块超时重传用）
        final Map<Integer, Integer> tries = new HashMap<>(); // seq -> 重试次数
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
        loadReadMarks();
        loadRecalled();
        loadDownloadsDone();
        link = new PeerLink(String.valueOf(profile.optLong("accountId")), p2pPort, new PeerLink.Listener() {
            @Override public void onPeerOnline(String accountId) {
                link.pushProfile(accountId, Bridge.this.profile);
                flushReadPending("p" + accountId); // 对方刚上线：补发之前没送出的已读回执
                broadcastPeers();
            }
            @Override public void onPeerOffline(String accountId) { broadcastPeers(); }
            // 注意：必须写 Bridge.this.xxx —— 匿名内部类里直接写 onPeerMessage(m) 会解析成
            // 它自己这个 @Override 方法，造成无限自递归 → StackOverflowError → 连接线程死掉。
            // 这是"手机端收不到消息 / 绿灰交替"的真正元凶。
            @Override public void onPeerMessage(PeerLink.PeerMsg m) { Bridge.this.onPeerMessage(m); }
            @Override public void onPeerRead(String accountId, long ts) { Bridge.this.onPeerRead(accountId, ts); }
            @Override public void onPeerProfile(String id, String nickname, String avatar) { Bridge.this.onPeerProfile(id, nickname, avatar); }
            @Override public void onFileFrame(String from, JSONObject frame) { Bridge.this.onFileFrame(from, frame); }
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
        // 地址学习：持久化地址池（恢复历史成功地址，换网/重启后重连更快）
        try { link.setHistoryFile(new File(dataDir, "endpoint-history.json").getAbsolutePath()); }
        catch (Throwable e) { listener.log("地址学习初始化失败：" + e.getMessage(), "warn"); }
        loadOutRegistry();
        scheduler.scheduleWithFixedDelay(this::watchdog, 5, 5, TimeUnit.SECONDS);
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
            synchronized (relayLock) {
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
                // 好友申请期间的临时隧道账号（不写入联系人）：追加分配端口
                int port = 13100 + localFriends.length();
                synchronized (tempRelayIds) {
                    for (String tid : tempRelayIds) {
                        if (friendIds.contains(tid)) continue;
                        friendIds.add(tid);
                        J app = new J();
                        app.put("AppName", "arktalk-f" + tid).put("Protocol", "tcp")
                           .put("SrcPort", port++).put("PeerNode", "arktalk-" + tid)
                           .put("DstPort", p2pPort).put("DstHost", "localhost").put("Enabled", 1);
                        apps.put(app);
                    }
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
                // 广电物联网卡等运营商会丢弃境外 UDP/53，穿透程序会卡在「等待登录…」。
                // 已授权过 VPN 时顺手拉起 DNS 修复隧道（只接管公共 DNS 的 53 端口，不动其它流量）。
                try { com.arktalk.app.DnsTunnel.ensureStarted(ctx); } catch (Throwable ignore) { }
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
        Process p = op2pProc;
        op2pProc = null;
        if (p != null) {
            try { p.destroy(); } catch (Throwable ignore) { }
            try { if (!p.waitFor(400, TimeUnit.MILLISECONDS)) p.destroyForcibly(); } catch (Throwable ignore) { }
        }
        killStrayRelay();
        op2pStatus = "未运行";
    }

    /**
     * 清掉同 UID 下残留的穿透进程。
     * 同一个节点名 arktalk-<账号> 在服务器上只允许一条连接，两个实例会互相踢下线，
     * 症状就是界面上的在线圆点每隔几秒灰一次、对端一直显示「离线」。
     * destroy() 只发 SIGTERM，Go 进程不一定马上退，所以每次启动前按 /proc 扫一遍。
     */
    private void killStrayRelay() {
        File[] all = new File("/proc").listFiles();
        if (all == null) return;
        int self = android.os.Process.myPid();
        for (File d : all) {
            String name = d.getName();
            if (name.isEmpty() || !Character.isDigit(name.charAt(0))) continue;
            int pid;
            try { pid = Integer.parseInt(name); } catch (Exception e) { continue; }
            if (pid == self) continue;
            try {
                byte[] buf = new byte[256];
                java.io.FileInputStream in = new java.io.FileInputStream(new File(d, "cmdline"));
                int n = in.read(buf);
                in.close();
                if (n <= 0) continue;
                String cmd = new String(buf, 0, n, StandardCharsets.UTF_8).replace('\0', ' ');
                if (!cmd.contains("openp2p-bin")) continue;
                android.util.Log.i("ArkTalk", "清理残留穿透进程 pid=" + pid);
                android.os.Process.killProcess(pid);
                listener.log("OpenP2P：清理残留实例 pid=" + pid, "info");
            } catch (Throwable ignore) { }
        }
    }

    // ---------- HTTP ----------
    /**
     * 本机可对外宣告的 IPv4。
     * 必须排除虚拟网卡：DNS 修复隧道的 TUN 是 10.66.66.1，广播出去会让对方照着拨一个
     * 根本不存在的地址（本机自己也会去拨），表现为在线状态周期性闪断。
     */
    private org.json.JSONArray lanAddrs() {
        org.json.JSONArray lan = new org.json.JSONArray();
        try {
            for (java.util.Enumeration<java.net.NetworkInterface> en = java.net.NetworkInterface.getNetworkInterfaces(); en.hasMoreElements(); ) {
                java.net.NetworkInterface ni = en.nextElement();
                if (!ni.isUp() || ni.isLoopback() || ni.isVirtual()) continue;
                String nm = ni.getName() == null ? "" : ni.getName();
                if (nm.startsWith("tun") || nm.startsWith("ppp")) continue;
                for (java.net.InetAddress a : java.util.Collections.list(ni.getInetAddresses())) {
                    if (a.isLoopbackAddress() || !(a instanceof java.net.Inet4Address)) continue;
                    String ip = a.getHostAddress();
                    if (ip.startsWith("10.66.66.") || ip.startsWith("169.254.")) continue;
                    lan.put(ip);
                }
            }
        } catch (Exception ignore) { }
        return lan;
    }

    @Override public Response serve(IHTTPSession session) {
        String uri = session.getUri();
        if ("/api/config".equals(uri)) {
            J cfg = new J();
            cfg.put("uiToken", uiToken).put("selfId", profile.optLong("accountId")).put("p2pPort", p2pPort);
            // 本机所有局域网 IPv4（供“复制连接信息”用）
            cfg.put("lanAddrs", lanAddrs());
            cfg.put("op2pTokenSet", !openp2pToken.isEmpty());
            return newFixedLengthResponse(Response.Status.OK, "application/json", cfg.toString());
        }
        if ("/api/upload".equals(uri) && Method.POST.equals(session.getMethod())) {
            if (!uiToken.equals(param(session, "token"))) return notFound();
            return upload(session);
        }
        // 引用媒体服务：转发出去的图片/语音/视频（file_id 引用）与本机已下载文件都从这里出
        if (uri.startsWith("/api/file/")) {
            if (!uiToken.equals(param(session, "token"))) return notFound();
            String fid = uri.substring("/api/file/".length());
            java.io.File f = localFileFor(fid);
            if (f == null) return notFound();
            try {
                Response r = newFixedLengthResponse(Response.Status.OK, mimeOf(f.getName()), new java.io.FileInputStream(f), f.length());
                r.addHeader("Cache-Control", "private, max-age=3600");
                return r;
            } catch (Throwable e) {
                return notFound();
            }
        }
        if ("/ws".equals(uri)) return super.serve(session);
        String path = "/".equals(uri) ? "index.html" : uri.substring(1);
        if (path.contains("..")) return notFound();
        byte[] body = readAsset("www/" + path);
        if (body == null) return notFound();
        // no-store：WebView 升级 APK 后不许再用缓存里的旧 app.js（否则"新功能不生效"）
        Response res = newFixedLengthResponse(Response.Status.OK, mimeOf(path), new ByteArrayInputStream(body), (long) body.length);
        res.addHeader("Cache-Control", "no-store");
        return res;
    }

    private Response notFound() {
        return newFixedLengthResponse(Response.Status.NOT_FOUND, "text/plain", "not found");
    }

    /** fid → 本机文件（filesDir 直存 或 已下载副本），无则 null。 */
    private java.io.File localFileFor(String fid) {
        if (fid == null || fid.isEmpty() || fid.length() < 8 || fid.length() > 40) return null;
        if (fid.contains("..") || fid.contains("/") || fid.contains("\\")) return null;
        java.io.File a = new java.io.File(filesDir, fid);
        if (a.exists()) return a;
        JSONObject done = downloadsDone.get(fid);
        String p = done == null ? "" : done.optString("path", "");
        if (p.isEmpty()) return null;
        java.io.File f = p.startsWith("content://") ? null : new java.io.File(p);
        return (f != null && f.exists()) ? f : null;
    }

    /** dataURL MIME → 扩展名（内嵌媒体落盘用） */
    private static String extOfMime(String mime) {
        if (mime == null) return "";
        switch (mime) {
            case "image/png": return ".png";
            case "image/jpeg": case "image/jpg": return ".jpg";
            case "image/gif": return ".gif";
            case "image/webp": return ".webp";
            case "image/bmp": return ".bmp";
            case "audio/webm": return ".webm";
            case "audio/mp4": return ".m4a";
            case "audio/ogg": return ".ogg";
            case "audio/mpeg": return ".mp3";
            case "audio/wav": return ".wav";
            case "audio/aac": return ".aac";
            case "video/mp4": return ".mp4";
            case "video/webm": return ".webm";
            default: return "";
        }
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
        if (p.endsWith(".gif")) return "image/gif";
        if (p.endsWith(".webp")) return "image/webp";
        if (p.endsWith(".ico")) return "image/x-icon";
        if (p.endsWith(".svg")) return "image/svg+xml";
        // 收到/发出的文件类型：决定它在"下载"里会不会被系统正确归类
        if (p.endsWith(".pdf")) return "application/pdf";
        if (p.endsWith(".zip")) return "application/zip";
        if (p.endsWith(".txt") || p.endsWith(".md")) return "text/plain";
        if (p.endsWith(".json")) return "application/json";
        if (p.endsWith(".apk")) return "application/vnd.android.package-archive";
        if (p.endsWith(".mp4")) return "video/mp4";
        if (p.endsWith(".mp3")) return "audio/mpeg";
        if (p.endsWith(".doc")) return "application/msword";
        if (p.endsWith(".docx")) return "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
        if (p.endsWith(".xls")) return "application/vnd.ms-excel";
        if (p.endsWith(".xlsx")) return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
        if (p.endsWith(".ppt")) return "application/vnd.ms-powerpoint";
        if (p.endsWith(".pptx")) return "application/vnd.openxmlformats-officedocument.presentationml.presentation";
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
            // 关键：必须按 Content-Length 读，不能一直读到 EOF。
            // XHR 在上传完成前不会关连接，读到 EOF 会永久挂住（界面永远停在"上传中…"）。
            // 注意 IHTTPSession 接口没有 getBodySize()，只能从请求头取；部分 WebView 用
            // chunked 编码时不带 content-length，再用反射找实现类的 getBodySize() 兜底。
            long declared = 0;
            try {
                String cl = session.getHeaders().get("content-length");
                if (cl != null) declared = Long.parseLong(cl.trim());
            } catch (Exception ignore) { /* 继续走反射兜底 */ }
            if (declared <= 0) {
                try {
                    java.lang.reflect.Method m = session.getClass().getMethod("getBodySize");
                    declared = ((Number) m.invoke(session)).longValue();
                } catch (Throwable ignore) { /* 拿不到长度就只能靠 socket 超时保护 */ }
            }
            long remain = declared;
            try (InputStream in = session.getInputStream();
                 OutputStream out = new FileOutputStream(dest)) {
                byte[] buf = new byte[64 * 1024];
                while (remain > 0) {
                    int want = (int) Math.min(buf.length, remain);
                    int n = in.read(buf, 0, want);
                    if (n <= 0) break;
                    out.write(buf, 0, n);
                    size += n;
                    remain -= n;
                }
            }
            if (size == 0) {
                //noinspection ResultOfMethodCallIgnored
                dest.delete();
                listener.log("上传失败：请求体为空（Content-Length=" + declared + "）", "warn");
                return newFixedLengthResponse(Response.Status.INTERNAL_ERROR, "text/plain", "empty body");
            }
            outFiles.put(fid, new J().put("name", name).put("size", size));
            saveOutRegistry();
            listener.log("上传完成：" + name + "（" + size + " B）", "info");
            J resp = new J().put("fileId", fid).put("name", name).put("size", size);
            return newFixedLengthResponse(Response.Status.OK, "application/json", resp.toString());
        } catch (Throwable e) {
            listener.log("上传失败：" + e, "warn");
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
            // 兜底：界面帧处理里任何 Error（含 StackOverflowError）都不能杀掉工作线程/进程
            pool.execute(() -> {
                try { handleUiFrame(this, msg); }
                catch (Throwable t) { listener.log("界面帧处理失败（已隔离）：" + t, "warn"); }
            });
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
                JSONArray msgs = store.read(msg.optString("chatKey", ""), msg.optInt("limit", 50));
                JSONArray annotated = new JSONArray();
                for (int i = 0; i < msgs.length(); i++) {
                    annotated.put(annotate(msg.optString("chatKey", ""), msgs.optJSONObject(i)));
                }
                J resp = new J();
                resp.put("type", "history")
                        .put("chatKey", msg.optString("chatKey", ""))
                        .put("messages", annotated)
                        .put("source", "local");
                sendToUi(ws, resp);
                break;
            }
            case "read": {
                String rk = msg.optString("chatKey", "");
                unread.put(rk, 0);
                sendReadReceipt(rk); // 已读回执：让对方那条消息变"已读"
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
            case "set-remark": return setRemark(p);
            case "send-friend-request": return sendFriendRequest(p);
            case "list-friend-requests": return listFriendRequests();
            case "respond-friend-request": return respondFriendRequest(p);
            case "remove-friend": return removeFriend(p);
            case "delete-message": return deleteMessage(p);
            case "remove-group": return removeGroup(p);
            case "create-group": return createGroup(p);
            case "send-private": return sendPrivate(p);
            case "send-to-group": return sendToGroup(p);
            case "forward-messages": return forwardMessages(p);
            case "file-state": { String fid = p.optString("fileId", "").trim(); J s = new J(); s.put("local", localFileFor(fid) != null); return s; }
            case "send-file": return sendFile(p);
            case "pick-file": return startPick(p);
            case "open-location": return openLocation(p);
            case "recall-message": return recallMessage(p);
            case "save-image": return saveImage(p);
            case "download-file": return downloadFile(p);
            case "update-check": return updateCheck(p);
            case "update-prepare": return updatePrepare(p);
            case "update-apply": return updateApply(p);
            case "update-skip": return updateSkip(p);
            case "update-beta-unlock": return updateBetaUnlock(p);
            case "update-has-backup": return new J().put("ok", hasUpdateBackup());
            case "update-rollback": return updateRollback(p);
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
            case "list-tokens": return listTokens();
            case "add-token": return addToken(p);
            case "switch-token": return switchToken(p);
            case "remove-token": return removeToken(p);
            case "dns-tunnel": {
                J j = new J();
                boolean authorized;
                try { authorized = android.net.VpnService.prepare(ctx) == null; } catch (Throwable e) { authorized = false; }
                j.put("running", com.arktalk.app.DnsTunnel.running);
                j.put("authorized", authorized);
                j.put("intercepted", com.arktalk.app.DnsTunnel.intercepted);
                j.put("answered", com.arktalk.app.DnsTunnel.answered);
                j.put("upstream", com.arktalk.app.DnsTunnel.upstream);
                j.put("err", com.arktalk.app.DnsTunnel.lastErr);
                j.put("otherVpn", com.arktalk.app.DnsTunnel.otherVpnActive(ctx));
                return j;
            }
            case "diag-pack": return diagPack();
            case "backup-info": return backupInfo();
            case "backup-export": return backupExport();
            case "backup-import": return backupImport(p);
            default: throw new Exception("未知操作：" + name);
        }
    }

    // ---------- 数据备份：导出 / 导入（聊天记录 + 配置，跨版本兼容，格式与 PC 端互通） ----------
    private JSONObject backupInfo() {
        long msgs = 0;
        List<LocalStore.ChatSummary> chats = store.listChats();
        for (LocalStore.ChatSummary c : chats) {
            try {
                org.json.JSONArray arr = store.read(c.chatKey, Integer.MAX_VALUE);
                msgs += arr.length();
            } catch (Throwable ignore) { }
        }
        return new J().put("format", Backup.FORMAT).put("schema", Backup.SCHEMA)
                .put("chats", chats.size()).put("messages", msgs)
                .put("friends", localFriends.length()).put("groups", localGroups.length())
                .put("outFiles", outFiles.size())
                .put("dataDir", dataDir.getAbsolutePath());
    }

    /** 导出全部数据为标准 zip（与 PC 端 src/backup.js 同格式）。返回 base64 + 落盘路径。 */
    private JSONObject backupExport() throws Exception {
        List<Backup.Entry> entries = new ArrayList<>();
        // 1) 归一化配置：安卓把顶层 token 字段收进 settings{}（与 PC 端结构一致）
        JSONObject settings = new J().put("openp2pToken", openp2pToken).put("openp2pTokens", openp2pTokens);
        JSONObject contacts = new J().put("profile", profile)
                .put("friends", localFriends).put("groups", localGroups).put("settings", settings);
        // 2) 已读 / 撤回 / 下载登记
        JSONObject readMarksJ = new JSONObject();
        for (Map.Entry<String, Long> e : readMarks.entrySet()) readMarksJ.put(e.getKey(), e.getValue());
        JSONObject recalledJ = new JSONObject();
        for (Map.Entry<String, Set<String>> e : recalled.entrySet()) {
            if (e.getValue() != null && !e.getValue().isEmpty()) recalledJ.put(e.getKey(), new org.json.JSONArray(e.getValue()));
        }
        JSONObject dlJ = new JSONObject();
        for (Map.Entry<String, JSONObject> e : downloadsDone.entrySet()) dlJ.put(e.getKey(), e.getValue());
        // 3) 消息：每会话 jsonl 原样拷贝
        int msgCount = 0, chatCount = 0;
        File[] msgFiles = store.msgDir.listFiles();
        if (msgFiles != null) {
            for (File f : msgFiles) {
                String nm = f.getName();
                if (!nm.matches("[pg][0-9]+\\.jsonl")) continue;
                entries.add(new Backup.Entry("messages/" + nm, readAll(f)));
                chatCount++;
                try { msgCount += new String(readAll(f), StandardCharsets.UTF_8).split("\n").length; } catch (Throwable ignore) { }
            }
        }
        // 4) 发出文件：登记 + 本体
        JSONObject regJ = new JSONObject();
        long fileBytes = 0;
        for (Map.Entry<String, JSONObject> e : outFiles.entrySet()) {
            String fid = e.getKey();
            regJ.put(fid, e.getValue());
            File fp = new File(filesDir, fid);
            if (fp.exists()) { byte[] b = readAll(fp); entries.add(new Backup.Entry("files/" + fid, b)); fileBytes += b.length; }
        }
        JSONObject counts = new J().put("messages", msgCount).put("chats", chatCount)
                .put("friends", localFriends.length()).put("groups", localGroups.length())
                .put("files", outFiles.size()).put("bytes", fileBytes);
        String appVer = "";
        try { appVer = getApkVersionName(); } catch (Throwable ignore) { }
        Backup.Entry manifest = new Backup.Entry("manifest.json", Backup.makeManifest("android", appVer, counts).toString());
        List<Backup.Entry> all = new ArrayList<>();
        all.add(manifest);
        all.add(new Backup.Entry("data/contacts.json", contacts.toString()));
        all.add(new Backup.Entry("data/read-marks.json", readMarksJ.toString()));
        all.add(new Backup.Entry("data/recalled.json", recalledJ.toString()));
        all.add(new Backup.Entry("data/downloads-done.json", dlJ.toString()));
        all.add(new Backup.Entry("files/registry.json", regJ.toString()));
        all.addAll(entries);
        byte[] zip = Backup.buildZip(all);
        // 落盘到公共「下载/ArkTalk」+ 返回 base64
        String where = "";
        String name = "arktalk-backup-" + new java.text.SimpleDateFormat("yyyyMMdd-HHmmss", java.util.Locale.US).format(new java.util.Date()) + ".zip";
        File tmp = File.createTempFile("bk-", ".zip", ctx.getCacheDir());
        writeFile(tmp, zip);
        String[] pub = publishDownload(tmp, name);
        if (pub != null) where = pub[0];
        try { tmp.delete(); } catch (Throwable ignore) { }
        return new J().put("ok", true).put("base64", android.util.Base64.encodeToString(zip, android.util.Base64.NO_WRAP))
                .put("where", where).put("size", zip.length).put("counts", counts)
                .put("schema", Backup.SCHEMA).put("format", Backup.FORMAT);
    }

    private String getApkVersionName() throws Exception {
        android.content.pm.PackageInfo pi = ctx.getPackageManager().getPackageInfo(ctx.getPackageName(), 0);
        return pi.versionName == null ? "" : pi.versionName;
    }

    /** 导入备份包（base64 标准 zip）。策略=合并（幂等）；policy='replace-profile' 时用备份身份替换本机。 */
    private JSONObject backupImport(JSONObject p) throws Exception {
        String b64 = p == null ? "" : p.optString("base64", "");
        String policy = p == null ? "merge" : p.optString("policy", "merge");
        if (b64 == null || b64.isEmpty()) throw new Exception("备份内容为空");
        byte[] bytes;
        try { bytes = android.util.Base64.decode(b64, android.util.Base64.NO_WRAP); }
        catch (Throwable t) { throw new Exception("备份内容解码失败"); }
        Map<String, byte[]> map;
        try { map = Backup.parseZip(bytes); }
        catch (Throwable t) { throw new Exception("备份包解析失败：" + t.getMessage()); }
        String warn = Backup.checkManifest(Backup.json(map, "manifest.json", null));
        JSONObject imported = new J().put("messages", 0).put("chats", 0).put("friends", 0).put("groups", 0).put("files", 0);
        int[] skipped = {0};

        // --- 消息：逐会话 append（LocalStore 内部按 message_id 去重 → 幂等）---
        for (Map.Entry<String, byte[]> e : map.entrySet()) {
            String nm = e.getKey();
            java.util.regex.Matcher mm = java.util.regex.Pattern.compile("messages/([pg][0-9]+)\\.jsonl").matcher(nm);
            if (!mm.matches()) continue;
            String chatKey = mm.group(1);
            int added = 0;
            String text = new String(e.getValue(), StandardCharsets.UTF_8);
            for (String line : text.split("\n")) {
                String t = line.trim();
                if (t.isEmpty()) continue;
                try {
                    JSONObject rec = new JSONObject(t);
                    String mid = rec.optString("message_id", "");
                    if (mid.isEmpty()) { skipped[0]++; continue; }
                    if (store.append(chatKey, rec)) added++; else skipped[0]++;
                } catch (Throwable pe) { skipped[0]++; }
            }
            if (added > 0) { imported.put("chats", imported.optInt("chats") + 1); imported.put("messages", imported.optInt("messages") + added); }
        }

        // --- 配置 ---
        JSONObject contacts = Backup.json(map, "data/contacts.json", new JSONObject());
        if (contacts != null) {
            JSONObject prof = contacts.optJSONObject("profile");
            if (prof != null && prof.optLong("accountId", 0) > 0 &&
                    ("replace-profile".equals(policy) || profile == null || profile.optLong("accountId", 0) == 0)) {
                J np = new J();
                java.util.Iterator<String> kit = prof.keys();
                while (kit.hasNext()) { String kk = kit.next(); np.put(kk, prof.opt(kk)); }
                profile = np;
                saveLocal();
            }
            mergeById(localFriends, contacts.optJSONArray("friends"), "user_id", imported, "friends", skipped);
            mergeById(localGroups, contacts.optJSONArray("groups"), "group_id", imported, "groups", skipped);
            JSONObject settings = contacts.optJSONObject("settings");
            if (settings != null) {
                org.json.JSONArray toks = settings.optJSONArray("openp2pTokens");
                Set<String> seen = new HashSet<>();
                for (int i = 0; i < openp2pTokens.length(); i++) {
                    JSONObject t = openp2pTokens.optJSONObject(i);
                    if (t != null) seen.add(t.optString("token", ""));
                }
                if (toks != null) for (int i = 0; i < toks.length(); i++) {
                    JSONObject t = toks.optJSONObject(i);
                    if (t == null) continue;
                    String tk = t.optString("token", "");
                    if (!tk.isEmpty() && !seen.contains(tk)) { seen.add(tk); openp2pTokens.put(t); }
                }
                if ((openp2pToken == null || openp2pToken.isEmpty()) && !settings.optString("openp2pToken", "").isEmpty())
                    openp2pToken = settings.optString("openp2pToken", "");
                saveLocal();
            }
        }

        // --- 已读：取较新 ---
        JSONObject marks = Backup.json(map, "data/read-marks.json", new JSONObject());
        if (marks != null) {
            java.util.Iterator<String> it = marks.keys();
            while (it.hasNext()) {
                String k = it.next();
                long ts = marks.optLong(k, 0);
                if (ts > readMarks.getOrDefault(k, 0L)) readMarks.put(k, ts);
            }
            saveReadMarks();
        }

        // --- 撤回：并集 ---
        JSONObject rec = Backup.json(map, "data/recalled.json", new JSONObject());
        if (rec != null) {
            java.util.Iterator<String> it = rec.keys();
            while (it.hasNext()) {
                String k = it.next();
                org.json.JSONArray arr = rec.optJSONArray(k);
                if (arr == null) continue;
                Set<String> set = recalled.get(k);
                if (set == null) { set = new HashSet<>(); recalled.put(k, set); }
                for (int i = 0; i < arr.length(); i++) set.add(String.valueOf(arr.opt(i)));
            }
            saveRecalled();
        }

        // --- 下载登记：并集（本地优先）---
        JSONObject dl = Backup.json(map, "data/downloads-done.json", new JSONObject());
        if (dl != null) {
            java.util.Iterator<String> it = dl.keys();
            while (it.hasNext()) {
                String k = it.next();
                JSONObject v = dl.optJSONObject(k);
                if (v != null && !downloadsDone.containsKey(k)) downloadsDone.put(k, v);
            }
            saveDownloadsDone();
        }

        // --- 文件本体：补缺失 ---
        JSONObject reg = Backup.json(map, "files/registry.json", new JSONObject());
        if (reg != null) {
            java.util.Iterator<String> it = reg.keys();
            while (it.hasNext()) {
                String fid = it.next();
                byte[] data = map.get("files/" + fid);
                File fp = new File(filesDir, fid);
                if (data != null && !fp.exists()) { writeFile(fp, data); imported.put("files", imported.optInt("files") + 1); }
                JSONObject meta = reg.optJSONObject(fid);
                if (meta != null && !outFiles.containsKey(fid)) outFiles.put(fid, meta);
            }
            saveOutRegistry();
        }

        JSONObject schemaJ = Backup.json(map, "manifest.json", new JSONObject());
        listener.log("备份导入完成：" + imported.optInt("messages") + " 条消息 / " + imported.optInt("friends") + " 联系人 / " + imported.optInt("files") + " 文件", "info");
        return new J().put("ok", true).put("warn", warn == null ? JSONObject.NULL : warn)
                .put("imported", imported).put("skipped", skipped[0])
                .put("schema", schemaJ == null ? JSONObject.NULL : schemaJ.opt("schema"));
    }

    /** 按 id 合并 JSONArray（去重）。 */
    private void mergeById(JSONArray dst, org.json.JSONArray src, String key, JSONObject imported,
                           String countKey, int[] skipped) throws Exception {
        if (src == null) return;
        Set<String> have = new HashSet<>();
        for (int i = 0; i < dst.length(); i++) {
            JSONObject o = dst.optJSONObject(i);
            if (o != null) have.add(String.valueOf(o.opt(key)));
        }
        for (int i = 0; i < src.length(); i++) {
            JSONObject item = src.optJSONObject(i);
            if (item == null) { skipped[0]++; continue; }
            String id = String.valueOf(item.opt(key));
            if (id.isEmpty() || "null".equals(id) || have.contains(id)) { skipped[0]++; continue; }
            have.add(id); dst.put(item);
            imported.put(countKey, imported.optInt(countKey) + 1);
        }
    }

    /**
     * 诊断包：把排查需要的信息一次性打出来（不含令牌明文、不含聊天内容）。
     * 用于定位「已登录但对端离线」「在线状态绿灰交替」这类问题。
     */
    private JSONObject diagPack() {
        J d = new J();
        d.put("time", new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss", java.util.Locale.US).format(new java.util.Date()));
        d.put("app", "ArkTalk Android");
        String ver = "?";
        try { ver = ctx.getPackageManager().getPackageInfo(ctx.getPackageName(), 0).versionName; } catch (Throwable ignore) { }
        d.put("version", ver);
        d.put("device", android.os.Build.MANUFACTURER + " " + android.os.Build.MODEL);
        d.put("android", android.os.Build.VERSION.RELEASE + " (SDK " + android.os.Build.VERSION.SDK_INT + ")");
        d.put("accountId", profile.optLong("accountId"));
        d.put("nickname", profile.optString("nickname", ""));
        d.put("p2pPort", p2pPort);
        d.put("lanAddrs", lanAddrs());
        d.put("peers", link.onlineMap());
        d.put("links", link.linkStats());
        d.put("addrHistory", link.addrHistory());
        // 文件传输现场：下载卡住时看这里（哪块没回来、哪些块在途）
        try {
            org.json.JSONArray act = new org.json.JSONArray();
            for (DownloadJob j : new ArrayList<>(downloads.values())) {
                act.put(new J().put("fileId", j.fileId).put("name", j.name).put("size", j.size)
                        .put("got", j.got).put("seqIssued", j.seq).put("nextWrite", j.nextWrite)
                        .put("inFlight", new org.json.JSONArray(j.inFlight))
                        .put("eof", j.eofSeen).put("idleMs", System.currentTimeMillis() - j.lastProgress));
            }
            d.put("files", new J().put("downloadsDir", downloadsDir.getAbsolutePath())
                    .put("knownOut", outFiles.size()).put("active", act));
        } catch (Throwable ignore) { }
        // 通知是否被系统/用户关掉（排查"收不到通知"第一现场）
        try {
            android.app.NotificationManager nm = (android.app.NotificationManager) ctx.getSystemService(android.content.Context.NOTIFICATION_SERVICE);
            d.put("notif", new J()
                    .put("enabled", nm != null && nm.areNotificationsEnabled())
                    .put("foreground", com.arktalk.app.Notifier.isForeground())
                    .put("channel", nm == null || nm.getNotificationChannel("arktalk-msg") == null ? "未创建" : nm.getNotificationChannel("arktalk-msg").getImportance()));
        } catch (Throwable ignore) { }

        org.json.JSONArray fr = new org.json.JSONArray();
        try {
            for (int i = 0; i < localFriends.length(); i++) {
                JSONObject f = localFriends.optJSONObject(i);
                if (f == null) continue;
                fr.put(new J().put("id", f.optLong("user_id"))
                        .put("nickname", f.optString("nickname", ""))
                        .put("endpoint", f.optString("endpoint", "")));
            }
        } catch (Throwable ignore) { }
        d.put("friends", fr);

        J relay = new J();
        Process pr = op2pProc;
        boolean alive;
        if (pr == null) alive = false;
        else { try { pr.exitValue(); alive = false; } catch (IllegalThreadStateException e) { alive = true; } }
        relay.put("tokenSet", !openp2pToken.isEmpty());
        relay.put("running", alive);
        relay.put("node", "arktalk-" + profile.optLong("accountId"));
        relay.put("status", op2pStatus);
        org.json.JSONArray lg = new org.json.JSONArray();
        synchronized (op2pLog) { for (String s : op2pLog) lg.put(s); }
        relay.put("log", lg);
        d.put("relay", relay);

        J dns = new J();
        dns.put("running", com.arktalk.app.DnsTunnel.running);
        dns.put("intercepted", com.arktalk.app.DnsTunnel.intercepted);
        dns.put("answered", com.arktalk.app.DnsTunnel.answered);
        dns.put("upstream", com.arktalk.app.DnsTunnel.upstream);
        dns.put("err", com.arktalk.app.DnsTunnel.lastErr);
        dns.put("otherVpn", com.arktalk.app.DnsTunnel.otherVpnActive(ctx));
        d.put("dns", dns);

        String crash = readCrashTail();
        d.put("crash", crash.length() > 1200 ? crash.substring(crash.length() - 1200) : crash);
        // 顺手落成文件，直接发出去就行
        try { d.put("file", writeDiagFile(d)); } catch (Throwable t) { d.put("file", ""); }
        return d;
    }

    /** 把诊断包写成 json 文件：优先公共"下载/ArkTalk"（Android 10+ 免权限），失败退回应用目录。 */
    private String writeDiagFile(JSONObject d) {
        String name = "arktalk-diag-" + new java.text.SimpleDateFormat("yyyyMMdd-HHmmss", java.util.Locale.US).format(new java.util.Date()) + ".json";
        byte[] bytes;
        try { bytes = d.toString(2).getBytes(StandardCharsets.UTF_8); }
        catch (Throwable t) { bytes = d.toString().getBytes(StandardCharsets.UTF_8); }
        if (android.os.Build.VERSION.SDK_INT >= 29) {
            try {
                android.content.ContentValues cv = new android.content.ContentValues();
                cv.put(android.provider.MediaStore.MediaColumns.DISPLAY_NAME, name);
                cv.put(android.provider.MediaStore.MediaColumns.MIME_TYPE, "application/json");
                cv.put(android.provider.MediaStore.MediaColumns.RELATIVE_PATH, "Download/ArkTalk");
                android.net.Uri uri = ctx.getContentResolver().insert(android.provider.MediaStore.Downloads.EXTERNAL_CONTENT_URI, cv);
                if (uri != null) {
                    java.io.OutputStream os = ctx.getContentResolver().openOutputStream(uri);
                    if (os != null) { os.write(bytes); os.flush(); os.close(); return "下载/ArkTalk/" + name; }
                }
            } catch (Throwable ignore) { /* 落公网目录失败就走下面 */ }
        }
        try {
            File dir = new File(ctx.getExternalFilesDir(null), "diag");
            //noinspection ResultOfMethodCallIgnored
            dir.mkdirs();
            File f = new File(dir, name);
            java.io.FileOutputStream fo = new java.io.FileOutputStream(f);
            fo.write(bytes); fo.flush(); fo.close();
            return f.getAbsolutePath();
        } catch (Throwable t) {
            return "";
        }
    }

    private JSONObject setOpenP2pToken(JSONObject p) {        openp2pToken = p == null ? "" : p.optString("token", "").trim();
        saveLocal();
        refreshRelay();
        listener.log(openp2pToken.isEmpty() ? "跨网穿透已停用" : "跨网穿透已启用", "info");
        return new J().put("enabled", !openp2pToken.isEmpty());
    }

    // ---------- 多令牌管理（保存多个 OpenP2P 令牌，随时切换）----------
    private String maskToken(String t) {
        String s = String.valueOf(t == null ? "" : t);
        return s.length() <= 8 ? "••••" : s.substring(0, Math.min(3, s.length())) + "••••" + s.substring(Math.max(0, s.length() - 3));
    }
    private JSONObject listTokens() {
        JSONArray out = new JSONArray();
        for (int i = 0; i < openp2pTokens.length(); i++) {
            JSONObject x = openp2pTokens.optJSONObject(i);
            if (x == null) continue;
            String tk = x.optString("token", "");
            out.put(new J().put("id", x.optString("id", "")).put("name", x.optString("name", "未命名"))
                    .put("masked", maskToken(tk)).put("active", tk.equals(openp2pToken)));
        }
        return new J().put("tokens", out).put("activeId", "");
    }
    private JSONObject addToken(JSONObject p) {
        String tk = p == null ? "" : p.optString("token", "").trim();
        if (tk.isEmpty()) throw new RuntimeException("令牌不能为空");
        for (int i = 0; i < openp2pTokens.length(); i++) {
            JSONObject x = openp2pTokens.optJSONObject(i);
            if (x != null && tk.equals(x.optString("token", ""))) throw new RuntimeException("这个令牌已经保存过了");
        }
        String name = p.optString("name", "").trim();
        if (name.isEmpty()) name = "令牌 " + (openp2pTokens.length() + 1);
        String id = "tk_" + System.currentTimeMillis() + "_" + Integer.toHexString((int) (Math.random() * 0xffff));
        openp2pTokens.put(new J().put("id", id).put("name", name).put("token", tk));
        if (openp2pToken.isEmpty()) openp2pToken = tk;
        saveLocal();
        if (tk.equals(openp2pToken)) refreshRelay();
        return listTokens();
    }
    private JSONObject switchToken(JSONObject p) {
        String id = p == null ? "" : p.optString("id", "");
        for (int i = 0; i < openp2pTokens.length(); i++) {
            JSONObject x = openp2pTokens.optJSONObject(i);
            if (x != null && id.equals(x.optString("id", ""))) {
                openp2pToken = x.optString("token", "");
                saveLocal(); refreshRelay();
                listener.log("已切换到令牌：" + x.optString("name", ""), "info");
                return listTokens();
            }
        }
        throw new RuntimeException("找不到这个令牌");
    }
    private JSONObject removeToken(JSONObject p) {
        String id = p == null ? "" : p.optString("id", "");
        for (int i = 0; i < openp2pTokens.length(); i++) {
            JSONObject x = openp2pTokens.optJSONObject(i);
            if (x != null && id.equals(x.optString("id", ""))) {
                boolean wasActive = x.optString("token", "").equals(openp2pToken);
                openp2pTokens.remove(i);
                if (wasActive) openp2pToken = openp2pTokens.length() > 0 ? openp2pTokens.optJSONObject(0).optString("token", "") : "";
                saveLocal(); refreshRelay();
                return listTokens();
            }
        }
        throw new RuntimeException("找不到这个令牌");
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

    // ---------- 好友申请（单向发申请 + 对方同意；跨网靠 OpenP2P 临时隧道） ----------
    /** 随时改备注（仅本机）。 */
    private JSONObject setRemark(JSONObject p) throws Exception {
        long uid = p.optLong("userId", -1);
        JSONObject f = findFriend(uid);
        if (f == null) throw new Exception("对方不在联系人列表");
        f.put("remark", p.optString("remark", "").trim());
        saveLocal(); broadcastHello();
        return new J().put("ok", true).put("user_id", uid).put("remark", f.optString("remark", ""));
    }

    /** 发出好友申请：临时纳入对方账号隧道，发一条 friend-request 控制消息。 */
    private JSONObject sendFriendRequest(JSONObject p) throws Exception {
        long uid;
        try { uid = Long.parseLong(p.optString("userId", "").trim()); }
        catch (Exception e) { throw new Exception("请输入有效的对方账号（数字）"); }
        if (uid <= 0) throw new Exception("请输入有效的对方账号（数字）");
        if (uid == profile.optLong("accountId")) throw new Exception("不能添加自己");
        if (findFriend(uid) != null) throw new Exception("对方已在联系人列表");
        for (int i = 0; i < friendRequests.length(); i++) {
            JSONObject r = friendRequests.optJSONObject(i);
            if (r != null && r.optLong("from") == uid && "out".equals(r.optString("direction")) && "pending".equals(r.optString("status"))) {
                return new J().put("ok", true).put("duplicate", true);
            }
        }
        synchronized (tempRelayIds) { tempRelayIds.add(String.valueOf(uid)); }
        refreshRelay();
        String id = "fr_" + System.currentTimeMillis() + "_" + java.util.UUID.randomUUID().toString().substring(0, 6);
        String name = p.optString("name", "").trim();
        if (name.isEmpty()) name = profile.optString("nickname", "").trim();
        JSONArray segs = new org.json.JSONArray();
        segs.put(new J().put("type", "friend-request").put("id", id)
                .put("from", String.valueOf(profile.optLong("accountId")))
                .put("name", name).put("message", p.optString("message", "").trim()));
        JSONObject envelope = link.send(String.valueOf(uid), segs);
        friendRequests.put(new J().put("id", id).put("from", uid).put("name", name)
                .put("message", p.optString("message", "").trim())
                .put("time", System.currentTimeMillis() / 1000)
                .put("direction", "out").put("status", "pending"));
        saveLocal();
        broadcast(new J().put("type", "friend-requests").put("requests", listFriendRequests().optJSONArray("requests")));
        return new J().put("ok", true).put("queued", envelope.optBoolean("queued", false)).put("id", id);
    }

    private JSONObject listFriendRequests() {
        JSONArray arr = new JSONArray();
        for (int i = 0; i < friendRequests.length(); i++) {
            JSONObject r = friendRequests.optJSONObject(i);
            if (r == null) continue;
            String dir = r.optString("direction", "");
            if (dir.isEmpty()) dir = (r.optLong("from") == profile.optLong("accountId")) ? "out" : "in";
            arr.put(new J().put("id", r.optString("id", "")).put("from", r.optLong("from"))
                    .put("name", r.optString("name", "")).put("message", r.optString("message", ""))
                    .put("time", r.optLong("time")).put("direction", dir).put("status", r.optString("status", "")));
        }
        return new J().put("requests", arr);
    }

    private JSONObject respondFriendRequest(JSONObject p) throws Exception {
        String id = p.optString("id", "");
        boolean accept = p.optBoolean("accept", false);
        JSONObject req = null;
        for (int i = 0; i < friendRequests.length(); i++) {
            JSONObject r = friendRequests.optJSONObject(i);
            if (r != null && id.equals(r.optString("id")) && "in".equals(r.optString("direction"))) { req = r; break; }
        }
        if (req == null) throw new Exception("申请不存在或已处理");
        req.put("status", accept ? "accepted" : "rejected");
        long uid = req.optLong("from");
        if (accept) {
            if (findFriend(uid) == null) {
                localFriends.put(new J().put("user_id", uid)
                        .put("nickname", req.optString("name", "")).put("remark", req.optString("name", ""))
                        .put("endpoint", "").put("avatar", ""));
            }
            synchronized (tempRelayIds) { tempRelayIds.add(String.valueOf(uid)); }
            refreshRelay();
            JSONArray segs = new org.json.JSONArray();
            segs.put(new J().put("type", "friend-accept").put("id", id)
                    .put("from", String.valueOf(profile.optLong("accountId")))
                    .put("name", profile.optString("nickname", "")));
            link.send(String.valueOf(uid), segs);
            try { link.pushProfile(String.valueOf(uid), profile); } catch (Throwable ignore) { }
        } else {
            synchronized (tempRelayIds) { tempRelayIds.remove(String.valueOf(uid)); }
            refreshRelay();
        }
        saveLocal(); broadcastHello();
        broadcast(new J().put("type", "friend-requests").put("requests", listFriendRequests().optJSONArray("requests")));
        return new J().put("ok", true).put("accepted", accept);
    }

    private void onFriendAccept(String from, JSONObject seg) {
        JSONObject req = null;
        for (int i = 0; i < friendRequests.length(); i++) {
            JSONObject r = friendRequests.optJSONObject(i);
            if (r != null && seg.optString("id", "").equals(r.optString("id")) && "out".equals(r.optString("direction"))) { req = r; break; }
        }
        if (req != null) { try { req.put("status", "accepted"); } catch (Throwable ignore) { } }
        long uid;
        try { uid = Long.parseLong(from); } catch (Exception e) { return; }
        if (findFriend(uid) == null) {
            localFriends.put(new J().put("user_id", uid)
                    .put("nickname", seg.optString("name", "")).put("remark", seg.optString("name", ""))
                    .put("endpoint", "").put("avatar", ""));
        }
        synchronized (tempRelayIds) { tempRelayIds.remove(String.valueOf(uid)); }
        saveLocal(); broadcastHello(); refreshRelay();
        broadcast(new J().put("type", "friend-requests").put("requests", listFriendRequests().optJSONArray("requests")));
        listener.log("账号 " + from + " 同意了你的好友申请", "info");
    }

    private void onFriendRequest(String from, JSONObject seg) {
        long uid;
        try { uid = Long.parseLong(from); } catch (Exception e) { return; }
        if (uid == profile.optLong("accountId")) return;
        if (findFriend(uid) != null) return;
        String id = seg.optString("id", "fr_" + System.currentTimeMillis());
        for (int i = 0; i < friendRequests.length(); i++) {
            JSONObject r = friendRequests.optJSONObject(i);
            if (r != null && id.equals(r.optString("id"))) return;
        }
        friendRequests.put(new J().put("id", id).put("from", uid)
                .put("name", seg.optString("name", "账号 " + uid)).put("message", seg.optString("message", ""))
                .put("time", System.currentTimeMillis() / 1000).put("direction", "in").put("status", "pending"));
        synchronized (tempRelayIds) { tempRelayIds.add(String.valueOf(uid)); }
        refreshRelay();
        saveLocal();
        JSONArray reqArr = listFriendRequests().optJSONArray("requests");
        JSONObject latest = reqArr != null && reqArr.length() > 0 ? reqArr.optJSONObject(reqArr.length() - 1) : null;
        broadcast(new J().put("type", "friend-request-new").put("request", latest).put("requests", reqArr));
        listener.log("收到账号 " + uid + " 的好友申请", "info");
    }

    private JSONObject removeFriend(JSONObject p) throws Exception {
        long uid = p.optLong("userId", -1);
        String chatDelete = p.optString("chatDelete", "keep");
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
        // 连带删除本机聊天记录（私聊 p<uid>）——只删本机，不影响对方
        int deletedMessages = 0;
        boolean sent = "all".equals(chatDelete) || "sent".equals(chatDelete);
        boolean received = "all".equals(chatDelete) || "received".equals(chatDelete);
        if (sent || received) {
            try { deletedMessages = store.deleteMessages("p" + uid, "", sent, received); }
            catch (Exception e) { android.util.Log.w("ArkTalk", "删聊天记录失败: " + e.getMessage()); }
        }
        saveLocal();
        broadcastHello();
        refreshRelay();
        return new J().put("removed", before != localFriends.length()).put("deletedMessages", deletedMessages);
    }

    /** 本机删除单条消息（物理删除、不分是否已发出、仅删本机）。 */
    private JSONObject deleteMessage(JSONObject p) throws Exception {
        String chatKey = p.optString("chatKey", "");
        String mid = p.optString("messageId", "");
        if (!chatKey.matches("^[pg][0-9]+$")) throw new Exception("非法会话");
        if (mid.isEmpty()) throw new Exception("缺少消息ID");
        int deleted = store.deleteMessages(chatKey, mid, false, false);
        if (deleted > 0) broadcast(new J().put("type", "message-deleted").put("chatKey", chatKey).put("messageId", mid));
        return new J().put("deleted", deleted);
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
                .put("queued", envelope.optBoolean("queued", false))
                .put("read", false); // 发出去先算未读，收到对方回执后变已读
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

    /**
     * 转发消息：mode='one' 逐条按原样重发；mode='merged' 打成一条合并转发卡片（type:'forward'）。
     * 文件归属：file seg 的内容由 filesDir/<fid> 服务——自己发过的直接可用；接收的文件若已保存，
     * 转发前把下载副本复制进 filesDir 并注册 outFiles（第三人下载时向转发者拉取）。未保存的文件跳过并回报。
     */
    private JSONObject forwardMessages(JSONObject p) throws Exception {
        String mode = p.optString("mode", "one");
        JSONArray items = p.optJSONArray("items");
        if (items == null || items.length() == 0) throw new Exception("没有可转发的消息");
        boolean isGroup = p.has("groupId") && !p.isNull("groupId");
        int maxItems = 200;
        JSONArray prepared = new JSONArray();
        java.util.List<String> skipped = new ArrayList<>();
        for (int i = 0; i < items.length() && i < maxItems; i++) {
            JSONObject it = items.optJSONObject(i);
            if (it == null) continue;
            JSONArray segs = it.optJSONArray("segs");
            if (segs == null || segs.length() == 0) continue;
            boolean ok = true;
            String badName = "";
            JSONArray newSegs = new JSONArray();
            for (int j = 0; j < segs.length(); j++) {
                JSONObject seg = segs.optJSONObject(j);
                if (seg == null) { newSegs.put(seg); continue; }
                String stype = seg.optString("type", "");
                if (!"file".equals(stype) && !"image".equals(stype) && !"record".equals(stype) && !"video".equals(stype)) {
                    newSegs.put(seg); continue;
                }
                JSONObject d = seg.optJSONObject("data");
                if (d == null) { newSegs.put(seg); continue; }
                // 已是引用（file_id）：确保本机可服务；内嵌 base64：落成文件引用（接收方打开时自动拉取）
                String url = d.optString("url", "");
                String file = d.optString("file", "");
                boolean inline = url.startsWith("data:") || file.startsWith("base64://");
                String fid = d.optString("file_id", "").trim();
                if (fid.isEmpty() && !inline) { newSegs.put(seg); continue; }
                JSONObject dd = new JSONObject(d.toString());
                if (fid.isEmpty()) {
                    // 解码内嵌内容 → filesDir/<fid> + outFiles，改写 seg 为引用
                    try {
                        String b64;
                        if (url.startsWith("data:")) {
                            int k = url.indexOf("base64,");
                            if (k < 0) throw new Exception("无法识别的内嵌格式");
                            b64 = url.substring(k + "base64,".length());
                        } else {
                            b64 = file.substring("base64://".length());
                        }
                        byte[] bytes = android.util.Base64.decode(b64, android.util.Base64.DEFAULT);
                        if (bytes.length == 0) throw new Exception("空内容");
                        fid = java.util.UUID.randomUUID().toString();
                        java.io.FileOutputStream fo = new java.io.FileOutputStream(new File(filesDir, fid));
                        fo.write(bytes);
                        fo.close();
                        String nm = d.optString("name", "");
                        if (nm.isEmpty()) nm = stype + extOfMime(url.startsWith("data:") ? url.substring(5, Math.max(5, url.indexOf(';'))) : "");
                        dd.put("file_id", fid).put("name", nm).put("size", bytes.length).put("ref", 1);
                        dd.remove("url");
                        dd.remove("file");
                        outFiles.put(fid, new J().put("name", nm).put("size", (long) bytes.length));
                        saveOutRegistry();
                    } catch (Throwable e) {
                        ok = false;
                        badName = d.optString("name", "媒体");
                        break;
                    }
                } else {
                    File local = new File(filesDir, fid);
                    if (!local.exists()) {
                        JSONObject done = downloadsDone.get(fid);
                        String srcPath = done == null ? "" : done.optString("path", "");
                        if (srcPath.isEmpty()) { ok = false; badName = d.optString("name", "文件"); break; }
                        try {
                            java.io.InputStream in;
                            if (srcPath.startsWith("content://")) {
                                in = ctx.getContentResolver().openInputStream(android.net.Uri.parse(srcPath));
                                if (in == null) throw new Exception("无法读取已保存文件");
                            } else {
                                in = new java.io.FileInputStream(srcPath);
                            }
                            java.io.FileOutputStream out = new java.io.FileOutputStream(local);
                            byte[] buf = new byte[8192];
                            int n;
                            while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
                            out.close();
                            in.close();
                        } catch (Throwable e) {
                            ok = false;
                            badName = d.optString("name", "文件");
                            break;
                        }
                        outFiles.put(fid, new J().put("name", d.optString("name", "文件")).put("size", local.length()));
                        saveOutRegistry();
                    } else if (!outFiles.containsKey(fid)) {
                        outFiles.put(fid, new J().put("name", d.optString("name", "文件")).put("size", local.length()));
                        saveOutRegistry();
                    }
                }
                newSegs.put(new J().put("type", stype).put("data", dd));
            }
            if (!ok) { skipped.add(badName); continue; }
            prepared.put(new J().put("sender_name", it.optString("sender_name", ""))
                    .put("time", it.optLong("time")).put("segs", newSegs));
        }
        if (prepared.length() == 0) {
            throw new Exception("文件尚未保存到本机，无法转发：" + String.join("、", new java.util.HashSet<>(skipped)));
        }
        int sent;
        boolean queued = false;
        if ("merged".equals(mode)) {
            JSONArray segs = new JSONArray().put(new J().put("type", "forward").put("data", new J().put("items", prepared)));
            if (isGroup) sendToGroup(new J().put("groupId", p.optLong("groupId")).put("message", segs));
            else {
                JSONObject r = sendToPeerPersist(p.optLong("userId"), segs);
                queued = r != null && r.optBoolean("queued", false);
            }
            sent = 1;
        } else {
            sent = 0;
            for (int i = 0; i < prepared.length(); i++) {
                JSONObject it = prepared.optJSONObject(i);
                JSONArray itSegs = it.optJSONArray("segs");
                if (isGroup) sendToGroup(new J().put("groupId", p.optLong("groupId")).put("message", itSegs));
                else {
                    JSONObject r = sendToPeerPersist(p.optLong("userId"), itSegs);
                    queued = queued || (r != null && r.optBoolean("queued", false));
                }
                sent++;
            }
        }
        return new J().put("sent", sent).put("skipped", new JSONArray(skipped)).put("queued", queued);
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

    // ---------- 原生文件选择（选完直接发，页面不参与，页面重载也不丢） ----------

    /** 页面点 📎/🖼️：拉起系统文件选择器。选择结果由 MainActivity.onActivityResult 回传 onPickResult。 */
    private JSONObject startPick(JSONObject p) throws Exception {
        long uid = p.optLong("userId", -1);
        if (findFriend(uid) == null) throw new Exception("对方不在联系人列表，请先手动添加");
        String kind = p.optString("kind", "any");
        Intent i = new Intent(Intent.ACTION_GET_CONTENT);
        i.addCategory(Intent.CATEGORY_OPENABLE);
        i.setType("image".equals(kind) ? "image/*" : "*/*");
        PickStarter ps = pickStarter;
        boolean launched = false;
        if (ps != null) { try { launched = ps.startPick(i); } catch (Throwable e) { launched = false; } }
        if (!launched) throw new Exception("界面未就绪，无法打开文件选择器，请稍后再试");
        JSONObject mine = new J().put("uid", uid).put("kind", kind)
                .put("original", p.optBoolean("original", false))
                .put("chatKey", "p" + uid);
        pendingPick = mine;
        // 兜底：3 分钟没选（用户切走/回传丢失）自动释放，避免永久卡死
        scheduler.schedule(() -> {
            if (pendingPick == mine) {
                pendingPick = null;
                broadcast(new J().put("type", "send-hint").put("text", "文件选择已取消（超时），可重新点 📎 选择"));
            }
        }, 3, TimeUnit.MINUTES);
        return new J().put("started", true);
    }

    /** MainActivity 文件选择器回传（requestCode 43）。 */
    public void onPickResult(boolean ok, android.net.Uri uri) {
        JSONObject pick = pendingPick;
        pendingPick = null;
        if (pick == null) return;
        if (!ok || uri == null) { listener.log("已取消文件选择", "info"); return; }
        pool.execute(() -> {
            try { finishPick(pick, uri); }
            catch (Throwable e) {
                listener.log("文件发送失败：" + e.getMessage(), "warn");
                broadcast(new J().put("type", "send-hint").put("text", "文件发送失败：" + e.getMessage()));
            }
        });
    }

    /** 把选中的内容复制到本机、按类型发送（图片可压缩/原图，其余发文件卡片）。 */
    private void finishPick(JSONObject pick, android.net.Uri uri) throws Exception {
        long uid = pick.optLong("uid", -1);
        boolean wantImage = "image".equals(pick.optString("kind"));
        boolean original = pick.optBoolean("original", false);
        String name = queryDisplayName(uri);
        name = name.replaceAll("[\\\\/:*?\"<>|]", "_");
        if (name.length() > 120) name = name.substring(name.length() - 120);
        if (name.isEmpty()) name = wantImage ? "图片.jpg" : "file";

        File f = File.createTempFile("pick-", "", filesDir);
        long size;
        try (InputStream in = ctx.getContentResolver().openInputStream(uri);
             OutputStream out = new FileOutputStream(f)) {
            if (in == null) throw new Exception("无法读取所选内容");
            byte[] buf = new byte[64 * 1024];
            size = 0;
            int n;
            while ((n = in.read(buf)) > 0) { out.write(buf, 0, n); size += n; }
        }
        if (size == 0) { f.delete(); throw new Exception("所选内容为空"); }

        // 图片：压缩（或原图但超过 12MB）→ 降采样转 JPEG data URL；否则按原图字节发
        if (wantImage) {
            boolean tryCompress = !original || size > 12 * 1024 * 1024;
            if (tryCompress) {
                String dataUrl = compressToDataUrl(f, 1280);
                if (dataUrl != null) {
                    f.delete();
                    if (original) broadcast(new J().put("type", "send-hint").put("text", "原图超过 12MB，已自动转为压缩发送"));
                    JSONArray segs = new JSONArray().put(new J().put("type", "image")
                            .put("data", new J().put("url", dataUrl)));
                    sendToPeerPersist(uid, segs);
                    return;
                }
                // 解码失败（可能不是图片）→ 落到文件卡片发送
            } else if (size <= 12 * 1024 * 1024) {
                String dataUrl = "data:image/jpeg;base64,";
                String lower = name.toLowerCase();
                String mime = lower.endsWith(".png") ? "image/png" : (lower.endsWith(".webp") ? "image/webp" : (lower.endsWith(".gif") ? "image/gif" : "image/jpeg"));
                dataUrl = "data:" + mime + ";base64," + android.util.Base64.encodeToString(readAll(f), android.util.Base64.NO_WRAP);
                f.delete();
                JSONArray segs = new JSONArray().put(new J().put("type", "image")
                        .put("data", new J().put("url", dataUrl).put("original", true)));
                sendToPeerPersist(uid, segs);
                return;
            } else {
                f.delete();
                throw new Exception("原图超过 12MB 且无法压缩，请改用压缩发送");
            }
        }

        // 文件卡片：登记 outFiles 后发卡片消息
        String fid = UUID.randomUUID().toString();
        File dest = new File(filesDir, fid);
        if (!f.renameTo(dest)) {
            try (InputStream in = new FileInputStream(f); OutputStream out = new FileOutputStream(dest)) {
                byte[] buf = new byte[64 * 1024];
                int n;
                while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
            }
            f.delete();
        }
        outFiles.put(fid, new J().put("name", name).put("size", size));
        saveOutRegistry();
        JSONArray segs = new JSONArray().put(new J().put("type", "file")
                .put("data", new J().put("file_id", fid).put("name", name).put("size", size)));
        sendToPeerPersist(uid, segs);
    }

    /** ContentResolver 查显示名（OpenableColumns），查不到退 lastPathSegment。 */
    private String queryDisplayName(android.net.Uri uri) {
        try {
            android.database.Cursor c = ctx.getContentResolver().query(uri, null, null, null, null);
            if (c != null) {
                try {
                    int idx = c.getColumnIndex(android.provider.OpenableColumns.DISPLAY_NAME);
                    if (idx >= 0 && c.moveToFirst()) {
                        String s = c.getString(idx);
                        if (s != null && !s.isEmpty()) return s;
                    }
                } finally { c.close(); }
            }
        } catch (Throwable ignore) { }
        String s = uri.getLastPathSegment();
        return s == null ? "" : s;
    }

    /** 降采样 + JPEG 压缩成 data URL；解码失败返回 null（调用方回退为文件发送）。 */
    private String compressToDataUrl(File f, int maxDim) {
        try {
            android.graphics.BitmapFactory.Options bounds = new android.graphics.BitmapFactory.Options();
            bounds.inJustDecodeBounds = true;
            android.graphics.BitmapFactory.decodeFile(f.getPath(), bounds);
            if (bounds.outWidth <= 0 || bounds.outHeight <= 0) return null;
            int sample = 1;
            while (Math.max(bounds.outWidth, bounds.outHeight) / (sample * 2) >= maxDim) sample *= 2;
            android.graphics.BitmapFactory.Options opts = new android.graphics.BitmapFactory.Options();
            opts.inSampleSize = sample;
            android.graphics.Bitmap bmp = android.graphics.BitmapFactory.decodeFile(f.getPath(), opts);
            if (bmp == null) return null;
            ByteArrayOutputStream bo = new ByteArrayOutputStream();
            bmp.compress(android.graphics.Bitmap.CompressFormat.JPEG, 82, bo);
            bmp.recycle();
            return "data:image/jpeg;base64," + android.util.Base64.encodeToString(bo.toByteArray(), android.util.Base64.NO_WRAP);
        } catch (Throwable e) {
            return null;
        }
    }

    private byte[] readAll(File f) throws Exception {
        try (FileInputStream in = new FileInputStream(f); ByteArrayOutputStream bo = new ByteArrayOutputStream((int) Math.min(f.length(), 32 * 1024 * 1024))) {
            byte[] buf = new byte[64 * 1024];
            int n;
            while ((n = in.read(buf)) > 0) bo.write(buf, 0, n);
            return bo.toByteArray();
        }
    }

    /** "打开位置"：安卓没有资源管理器定位，打开系统"下载"应用（保存位置就在 下载/ArkTalk）。 */
    private JSONObject openLocation(JSONObject p) throws Exception {
        try {
            Intent i = new Intent(android.app.DownloadManager.ACTION_VIEW_DOWNLOADS);
            i.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
            ctx.startActivity(i);
            return new J().put("ok", true);
        } catch (Throwable e) {
            throw new Exception("无法打开下载目录：" + e.getMessage());
        }
    }

    // ---------- 自动更新（只认 stable.json 里 stable=true 的版本） ----------
    private static final String UPDATE_URL = "https://raw.githubusercontent.com/panxian-AI/arktalk/main/stable.json";
    // 公告牌多线路：并发测速，谁快用谁；国内 raw 卡住时自动走 jsdelivr/ghproxy。
    // 经验：raw 在国内 DNS 阶段常卡死（HttpURLConnection 的超时对 DNS 无效），
    // 所以健康镜像（jsdelivr/ghproxy）排前面，raw 垫底，配合应用层硬超时兜底。
    private static final String[] UPDATE_URLS = {
        "https://cdn.jsdelivr.net/gh/panxian-AI/arktalk@main/stable.json",
        "https://ghproxy.net/https://raw.githubusercontent.com/panxian-AI/arktalk/main/stable.json",
        "https://cdn.jsdelivr.net/gh/panxian-AI/arktalk@main/stable.json?x=1",
        "https://raw.githubusercontent.com/panxian-AI/arktalk/main/stable.json"
    };
    private static final String APK_NAME = "arktalk-update.apk";
    private static final String APK_BACKUP = "arktalk-backup.apk";

    private File updateDir() { return new File(ctx.getFilesDir(), "update"); }
    private int currentVersionCode() {
        try { return ctx.getPackageManager().getPackageInfo(ctx.getPackageName(), 0).versionCode; }
        catch (Throwable e) { return 0; }
    }

    /** 版本号比较：'0.6.10' > '0.6.2'。返回 1/0/-1。 */
    private static int cmpVer(String a, String b) {
        String[] pa = String.valueOf(a == null ? "" : a).replaceAll("(?i)^v", "").split("[.-]");
        String[] pb = String.valueOf(b == null ? "" : b).replaceAll("(?i)^v", "").split("[.-]");
        int n = Math.max(pa.length, pb.length);
        for (int i = 0; i < n; i++) {
            int x = 0, y = 0;
            try { x = Integer.parseInt(pa[i]); } catch (Throwable ignore) { }
            try { y = Integer.parseInt(pb[i]); } catch (Throwable ignore) { }
            if (x != y) return x > y ? 1 : -1;
        }
        return 0;
    }

    /** 带重定向的 HTTP GET，返回字符串（UTF-8）。 */
    private String httpGetString(String url) throws Exception {
        java.net.HttpURLConnection c = null;
        for (int i = 0; i < 5; i++) {
            c = (java.net.HttpURLConnection) new java.net.URL(url).openConnection();
            // 缩短到 8s：DNS 卡死的线路快速失败，把时间留给健康镜像；
            // 真正兜底靠 httpGetFastest 的应用层硬超时（DNS 阶段 socket 超时不生效）。
            c.setConnectTimeout(8000);
            c.setReadTimeout(8000);
            c.setRequestProperty("User-Agent", "ArkTalk-Updater");
            int code = c.getResponseCode();
            if (code >= 300 && code < 400 && c.getHeaderField("Location") != null) {
                url = c.getHeaderField("Location");
                c.disconnect();
                continue;
            }
            if (code != 200) throw new Exception("HTTP " + code);
            InputStream in = c.getInputStream();
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            byte[] buf = new byte[8192]; int len;
            while ((len = in.read(buf)) > 0) bos.write(buf, 0, len);
            in.close();
            return new String(bos.toByteArray(), StandardCharsets.UTF_8).replaceFirst("^\\uFEFF", "");
        }
        throw new Exception("重定向次数过多");
    }

    /**
     * 多线路并发测速：所有线路同时请求，谁先成功返回用谁（=最快线路）。
     *
     * 关键修复（0.6.7）：旧版用 invokeAny(22s)，但 Android 的 HttpURLConnection 在
     * DNS 解析阶段不受 setConnectTimeout 约束——raw 域名在国内 DNS 卡死时，
     * 该线程永久 pending，invokeAny 干等到 22s 才抛「所有线路均超时」，用户看到
     * 「检查中…」转圈很久后失败。改为：
     *   1) 守护线程跑每条线路（卡死的线程不阻止应用退出/卡住主流程）；
     *   2) 应用层硬超时 12s 到点即返回，用 CompletionService 取第一个成功结果；
     *   3) 健康镜像排前面 + 单线路 8s socket 超时，命中率与速度都提升。
     */
    private volatile String lastUpdateSource = "";
    private String httpGetFastest(String[] urls) throws Exception {
        if (urls == null || urls.length == 0) throw new Exception("没有可用线路");
        final long hardDeadline = System.currentTimeMillis() + 12000; // 应用层硬超时 12s
        // 守护线程工厂：DNS 卡死的线程不会阻止应用退出/卡住主流程
        ThreadFactory daemon = r -> { Thread t = new Thread(r, "ark-upd"); t.setDaemon(true); return t; };
        ExecutorService pool = Executors.newFixedThreadPool(urls.length, daemon);
        CompletionService<String> cs = new ExecutorCompletionService<>(pool);
        final java.util.List<String> errs = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        try {
            for (final String u : urls) {
                cs.submit(() -> {
                    String s = httpGetString(u + (u.contains("?") ? "&" : "?") + "t=" + System.currentTimeMillis());
                    try { lastUpdateSource = new java.net.URL(u).getHost(); } catch (Throwable ignore) { lastUpdateSource = u; }
                    return s;
                });
            }
            int remaining = urls.length;
            java.util.List<JSONObject> boards = new java.util.ArrayList<>();
            while (remaining > 0) {
                long left = hardDeadline - System.currentTimeMillis();
                if (left <= 0) break;
                Future<String> f = cs.poll(left, TimeUnit.MILLISECONDS); // 等到硬超时为止
                if (f == null) break;
                remaining--;
                try {
                    String s = f.get();
                    if (s != null && s.trim().startsWith("{")) boards.add(new JSONObject(s));
                } catch (Throwable e) {
                    Throwable cause = e.getCause() != null ? e.getCause() : e;
                    errs.add(String.valueOf(cause.getMessage()));
                }
            }
            if (boards.isEmpty()) {
                String detail = errs.isEmpty() ? "无响应" : errs.get(0);
                throw new Exception("所有线路均超时或失败（12s）：" + detail);
            }
            // 镜像缓存滞后会吐旧公告牌（实测 jsDelivr 滞后 10-60 分钟、ghproxy 5 分钟窗口）：
            // 收齐所有成功线路后选内容最新的那份——任何一条新线都能穿透旧缓存，不再"谁快用谁"。
            JSONObject best = boards.get(0);
            for (JSONObject b : boards) if (boardScore(b) > boardScore(best)) best = b;
            return best.toString();
        } finally {
            pool.shutdownNow();
        }
    }

    /** 公告牌新旧评分：主键 max(stable,beta) 的 versionCode，次键 stable 的 versionCode，beta 清空视为更新状态。 */
    private long boardScore(JSONObject b) {
        int stableVc = b.optInt("versionCode", 0);
        JSONObject beta = b.optJSONObject("beta");
        int betaVc = beta == null ? 0 : beta.optInt("versionCode", 0);
        int top = Math.max(stableVc, betaVc);
        return top * 1000000L + (long) stableVc * 100L + (beta == null ? 1 : 0);
    }

    private String skipVersion() {
        try { return new String(java.nio.file.Files.readAllBytes(new File(dataDir, "update-skip.txt").toPath()), StandardCharsets.UTF_8).trim(); }
        catch (Throwable e) { return ""; }
    }

    /** 检查公告牌：正式版 stable=true 且版本更高才 available；
     *  测试版（beta 条目）仅在内测码解锁（本地哈希与 betaCodeHash 一致）后开放，与正式版取版本更高者。 */
    private JSONObject updateCheck(JSONObject p) {
        J j = new J();
        try {
            String txt = httpGetFastest(UPDATE_URLS);
            JSONObject info = new JSONObject(txt);
            String ver = info.optString("version", "");
            boolean stable = info.optBoolean("stable", false);
            int vc = info.optInt("versionCode", 0);
            String cur = android.os.Build.VERSION.RELEASE; // 占位，下面用 versionName 覆盖
            try { cur = ctx.getPackageManager().getPackageInfo(ctx.getPackageName(), 0).versionName; } catch (Throwable ignore) { }
            int curVc = currentVersionCode();

            // 内测通道：本地存过哈希且（公告牌没配哈希时保持解锁；配了则必须一致）
            JSONObject beta = info.optJSONObject("beta");
            String betaCodeHash = info.optString("betaCodeHash", "").toLowerCase();
            String localHash = betaHash();
            boolean unlocked = !localHash.isEmpty() && (betaCodeHash.isEmpty() || localHash.equals(betaCodeHash));

            // 候选：正式版（版本号或 versionCode 更高）
            JSONObject pick = new J();
            boolean pickBeta = false;
            if (stable && (cmpVer(ver, cur) > 0 || (vc > 0 && vc > curVc))) {
                pick.put("version", ver).put("versionCode", vc).put("notes", info.optString("notes", ""))
                 .put("published", info.optString("published", ""))
                 .put("assetUrl", info.optString("assets", "{}") instanceof String
                     ? new JSONObject(info.optString("assets", "{}")).optString("android", "")
                     : info.optJSONObject("assets") == null ? "" : info.optJSONObject("assets").optString("android", ""));
            }
            // 候选：测试版（已解锁、条目存在、版本更高；与正式版取更高者）
            if (unlocked && beta != null) {
                String bver = beta.optString("version", "");
                int bvc = beta.optInt("versionCode", 0);
                boolean bNewer = (cmpVer(bver, cur) > 0 || (bvc > 0 && bvc > curVc));
                boolean bHigher = pick.length() == 0 || (cmpVer(bver, pick.optString("version", "")) > 0 || (bvc > 0 && bvc > pick.optInt("versionCode", 0)));
                if (bNewer && bHigher && !beta.optString("assets", "").equals("{}")) {
                    String bass = beta.optString("assets", "{}") instanceof String
                        ? new JSONObject(beta.optString("assets", "{}")).optString("android", "")
                        : beta.optJSONObject("assets") == null ? "" : beta.optJSONObject("assets").optString("android", "");
                    pick = new J().put("version", bver).put("versionCode", bvc)
                     .put("notes", beta.optString("notes", "")).put("published", beta.optString("published", ""))
                     .put("assetUrl", bass);
                    pickBeta = true;
                }
            }
            boolean available = pick.length() > 0 && !pick.optString("assetUrl", "").isEmpty();
            j.put("current", cur).put("latest", pick.optString("version", ver)).put("available", available)
             .put("channel", pickBeta ? "beta" : "stable")
             .put("isBeta", pickBeta)
             .put("stable", stable).put("notes", pick.optString("notes", ""))
             .put("published", pick.optString("published", "")).put("assetUrl", pick.optString("assetUrl", ""))
             .put("skipped", pick.optString("version", ver).equals(skipVersion()))
             .put("betaUnlocked", unlocked)
             .put("betaLatest", beta == null ? "" : beta.optString("version", ""))
             .put("canRollback", hasUpdateBackup())
             .put("source", lastUpdateSource);
            return j;
        } catch (Throwable e) {
            j.put("error", "检查失败：" + e.getMessage());
            return j;
        }
    }

    /** 本地保存的内测通道解锁哈希（只存哈希，不存内测码原文）。 */
    private String betaHash() {
        try { return new String(java.nio.file.Files.readAllBytes(new File(dataDir, "beta-hash.txt").toPath()), StandardCharsets.UTF_8).trim().toLowerCase(); }
        catch (Throwable e) { return ""; }
    }

    /** 内测资格代码校验：sha256(输入) 与公告牌 betaCodeHash 比对，通过则只存哈希。 */
    private JSONObject updateBetaUnlock(JSONObject p) {
        J j = new J();
        try {
            String code = p.optString("code", "").trim();
            if (code.isEmpty()) return new J().put("ok", false).put("error", "请输入内测资格代码");
            String txt = httpGetFastest(UPDATE_URLS);
            JSONObject info = new JSONObject(txt);
            String target = info.optString("betaCodeHash", "").toLowerCase();
            if (target.isEmpty()) return new J().put("ok", false).put("error", "公告牌尚未配置内测通道");
            java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
            byte[] d = md.digest(code.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : d) sb.append(String.format("%02x", b));
            if (!sb.toString().equalsIgnoreCase(target)) return new J().put("ok", false).put("error", "内测码不正确");
            java.nio.file.Files.write(new File(dataDir, "beta-hash.txt").toPath(), sb.toString().getBytes(StandardCharsets.UTF_8));
            return new J().put("ok", true);
        } catch (Throwable e) {
            return new J().put("ok", false).put("error", "解锁失败：" + e.getMessage());
        }
    }

    private JSONObject updateSkip(JSONObject p) {
        try {
            String v = p.optString("version", "");
            java.nio.file.Files.write(new File(dataDir, "update-skip.txt").toPath(), v.getBytes(StandardCharsets.UTF_8));
            return new J().put("ok", true);
        } catch (Throwable e) { return new J().put("ok", false).put("error", e.getMessage()); }
    }

    /** 单线路下载到 dest（跟随重定向），返回字节数。带总时长硬超时，防 DNS 卡死永久 pending。 */
    private long downloadOne(String url, File dest) throws Exception {
        final long deadline = System.currentTimeMillis() + 240000; // 单线路总硬超时 240s（4.9MB APK 在 ~35KB/s 慢速镜像下也能下完）
        java.net.HttpURLConnection c = null;
        for (int i = 0; i < 5; i++) {
            c = (java.net.HttpURLConnection) new java.net.URL(url).openConnection();
            c.setConnectTimeout(10000); c.setReadTimeout(20000); // 读到数据块间 20s，整体由 deadline 兜底
            c.setRequestProperty("User-Agent", "ArkTalk-Updater");
            int code = c.getResponseCode();
            if (code >= 300 && code < 400 && c.getHeaderField("Location") != null) {
                url = c.getHeaderField("Location"); c.disconnect(); c = null; continue;
            }
            if (code != 200 && code != 206) throw new Exception("下载失败 HTTP " + code);
            break;
        }
        if (c == null) throw new Exception("重定向次数过多");
        InputStream in = c.getInputStream();
        OutputStream out = new FileOutputStream(dest);
        byte[] buf = new byte[16384]; int len; long total = 0;
        try {
            while ((len = in.read(buf)) > 0) {
                out.write(buf, 0, len); total += len;
                if (System.currentTimeMillis() > deadline) { // 应用层硬超时（DNS/卡速都兜底）
                    throw new Exception("下载超时（240s）");
                }
            }
        } finally {
            try { out.close(); } catch (Throwable ignore) { }
            try { in.close(); } catch (Throwable ignore) { }
            try { c.disconnect(); } catch (Throwable ignore) { }
        }
        return total;
    }

    /** 下载新 APK 到 update/，并把当前 APK 备份一份供回退。 */
    private JSONObject updatePrepare(JSONObject p) {
        try {
            JSONObject chk = updateCheck(new J());
            if (!chk.optBoolean("available", false)) throw new Exception("当前没有可用的更新");
            String url = chk.optString("assetUrl", "");
            if (url.isEmpty()) throw new Exception("公告牌里没有安卓安装包地址");
            File dir = updateDir();
            dir.mkdirs();
            File dest = new File(dir, APK_NAME);
            if (dest.exists()) dest.delete();
            // 备份当前已安装的 APK（回退用）
            String curPath = ctx.getPackageManager().getApplicationInfo(ctx.getPackageName(), 0).sourceDir;
            File curApk = new File(curPath);
            if (curApk.exists()) {
                java.nio.file.Files.copy(curApk.toPath(), new File(dir, APK_BACKUP).toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
            // 多线路下载：国内 GitHub 直连 DNS 常卡死，代理镜像排前面、直连垫底，逐条尝试谁通用谁
            java.util.List<String> urls = new java.util.ArrayList<>();
            if (url.startsWith("https://github.com/")) {
                urls.add("https://ghproxy.net/" + url);
                urls.add("https://gh-proxy.com/" + url);
                urls.add(url);
            } else {
                urls.add(url);
            }
            long total = 0; String lastErr = "";
            for (String candidate : urls) {
                try {
                    total = downloadOne(candidate, dest);
                    if (total >= 1024 * 100) break;
                    throw new Exception("安装包过小");
                } catch (Throwable de) {
                    lastErr = String.valueOf(de.getMessage());
                    total = 0;
                    if (dest.exists()) dest.delete();
                }
            }
            if (total < 1024 * 100) throw new Exception("所有下载线路均失败：" + lastErr);
            return new J().put("ok", true).put("version", chk.optString("latest")).put("bytes", total);
        } catch (Throwable e) {
            return new J().put("ok", false).put("error", "下载失败：" + e.getMessage());
        }
    }

    /** 拉起系统安装器安装下载好的 APK。 */
    private JSONObject updateApply(JSONObject p) {
        try {
            File apk = new File(updateDir(), APK_NAME);
            if (!apk.exists()) throw new Exception("安装包尚未下载");
            Uri uri = Uri.parse("content://" + ctx.getPackageName() + ".apkprovider/update/" + APK_NAME);
            // 显式授权给系统安装器（不同厂商包名不同，用 resolveActivity 找到实际处理者）
            Intent probe = new Intent(Intent.ACTION_VIEW);
            probe.setDataAndType(uri, "application/vnd.android.package-archive");
            android.content.pm.ResolveInfo ri = ctx.getPackageManager().resolveActivity(probe, 0);
            if (ri != null && ri.activityInfo != null) {
                try { ctx.grantUriPermission(ri.activityInfo.packageName, uri, Intent.FLAG_GRANT_READ_URI_PERMISSION); }
                catch (Throwable ignore) { }
            }
            Intent i = new Intent(Intent.ACTION_VIEW);
            i.setDataAndType(uri, "application/vnd.android.package-archive");
            i.addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION);
            i.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
            ctx.startActivity(i);
            return new J().put("ok", true);
        } catch (Throwable e) {
            return new J().put("ok", false).put("error", "无法安装：" + e.getMessage());
        }
    }

    private boolean hasUpdateBackup() { return new File(updateDir(), APK_BACKUP).exists(); }

    /** 回退：安装备份的旧 APK。 */
    private JSONObject updateRollback(JSONObject p) {
        try {
            File bak = new File(updateDir(), APK_BACKUP);
            if (!bak.exists()) throw new Exception("没有备份的旧版本");
            File apk = new File(updateDir(), APK_NAME);
            java.nio.file.Files.copy(bak.toPath(), apk.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            return updateApply(new J());
        } catch (Throwable e) {
            return new J().put("ok", false).put("error", "回退失败：" + e.getMessage());
        }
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
        // 注意：不能用 String.valueOf(p.opt(...))——org.json 若把数字解析成 Double，
        // 会得到 "7.57753448E8" 这种字符串，联系人比对必然失败（"只能向联系人下载文件"）
        long uidVal = p.optLong("userId", -1);
        String peerId = uidVal > 0 ? String.valueOf(uidVal) : String.valueOf(p.opt("userId") == null ? "" : p.opt("userId")).trim();
        String fid = p.optString("fileId", "").trim();
        if (peerId.isEmpty() || fid.isEmpty()) throw new Exception("参数缺失");
        boolean isFriend = false;
        for (int i = 0; i < localFriends.length(); i++) {
            JSONObject f = localFriends.optJSONObject(i);
            if (f != null && String.valueOf(f.optLong("user_id")).equals(peerId)) { isFriend = true; break; }
        }
        if (!isFriend) throw new Exception("只能向联系人下载文件");
        // 下过的直接回答"已经保存到哪"，不再重新拉一遍
        JSONObject done = downloadsDone.get(fid);
        if (done != null && !done.optString("path", "").isEmpty() && new File(done.optString("path")).exists()) {
            return new J().put("started", true).put("exists", true).put("already", true)
                    .put("where", done.optString("where", "")).put("path", done.optString("path", ""));
        }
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
            job.reqAt.put(seq, System.currentTimeMillis());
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
        job.reqAt.remove(seq);
        job.tries.remove(seq);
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
        // 落到用户真能找到的地方：公共「下载/ArkTalk」（API 29+ 免权限）
        String[] pub = publishDownload(job.dest, job.name);
        if (pub != null && !pub[1].equals(job.dest.getAbsolutePath())) {
            //noinspection ResultOfMethodCallIgnored
            job.dest.delete();
        }
        String where = pub == null ? job.dest.getAbsolutePath() : pub[0];
        String full = pub == null ? job.dest.getAbsolutePath() : pub[1];
        // 登记到"已下载"名册：下次进会话卡片直接显示"已保存"，不用重新拉
        try {
            downloadsDone.put(job.fileId, new J().put("where", where).put("path", full)
                    .put("size", job.size).put("time", System.currentTimeMillis() / 1000));
            saveDownloadsDone();
        } catch (Exception ignore) { }
        broadcast(new J().put("type", "file-done").put("fileId", job.fileId)
                .put("name", job.name).put("path", full).put("where", where).put("size", job.size));
        listener.log("文件已保存：" + where, "info");
    }

    /** 把临时下载文件搬到公共「下载/ArkTalk」，返回 {可见路径, 完整路径}；失败返回 null。 */
    private String[] publishDownload(File src, String name) {
        if (android.os.Build.VERSION.SDK_INT >= 29) {
            try {
                android.content.ContentValues cv = new android.content.ContentValues();
                cv.put(android.provider.MediaStore.MediaColumns.DISPLAY_NAME, name);
                cv.put(android.provider.MediaStore.MediaColumns.MIME_TYPE, mimeOf(name));
                cv.put(android.provider.MediaStore.MediaColumns.RELATIVE_PATH, "Download/ArkTalk");
                android.net.Uri uri = ctx.getContentResolver().insert(android.provider.MediaStore.Downloads.EXTERNAL_CONTENT_URI, cv);
                if (uri != null) {
                    java.io.OutputStream os = ctx.getContentResolver().openOutputStream(uri);
                    if (os != null) {
                        java.io.InputStream in = new java.io.FileInputStream(src);
                        byte[] b = new byte[256 * 1024];
                        int n;
                        while ((n = in.read(b)) > 0) os.write(b, 0, n);
                        in.close(); os.flush(); os.close();
                        return new String[]{ "下载/ArkTalk/" + name, "下载/ArkTalk/" + name };
                    }
                }
            } catch (Throwable ignore) { /* 落公共目录失败就走下面 */ }
        }
        try {
            File dir = new File(ctx.getExternalFilesDir(android.os.Environment.DIRECTORY_DOWNLOADS), "ArkTalk");
            //noinspection ResultOfMethodCallIgnored
            dir.mkdirs();
            File dst = new File(dir, name);
            java.io.InputStream in = new java.io.FileInputStream(src);
            java.io.OutputStream out = new java.io.FileOutputStream(dst);
            byte[] b = new byte[256 * 1024];
            int n;
            while ((n = in.read(b)) > 0) out.write(b, 0, n);
            in.close(); out.flush(); out.close();
            return new String[]{ dst.getAbsolutePath(), dst.getAbsolutePath() };
        } catch (Throwable t) {
            return null;
        }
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
            if (job.done) continue;
            if (now - job.lastProgress > 90000) { abortDownload(job.fileId, "传输超时（90 秒无进展）"); continue; }
            // 卡住的块单独重发：隧道抖动时不再整单超时，重试 6 次仍失败才放弃
            for (Integer seq : new ArrayList<>(job.inFlight)) {
                long at = job.reqAt.containsKey(seq) ? job.reqAt.get(seq) : 0L;
                if (now - at < 12000) continue;
                int n = (job.tries.containsKey(seq) ? job.tries.get(seq) : 0) + 1;
                if (n > 6) { abortDownload(job.fileId, "第 " + seq + " 块重试 6 次仍失败"); break; }
                job.tries.put(seq, n);
                job.reqAt.put(seq, now);
                J req = new J().put("type", "file-req").put("fileId", job.fileId).put("seq", seq).put("chunkSize", CHUNK);
                if (!link.sendFrame(job.peerId, req)) { abortDownload(job.fileId, "对方设备离线，无法继续传输"); break; }
            }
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
    /** 收到对方设备的消息：好友申请/同意控制消息优先处理（可来自非联系人），其余只认联系人。 */
    private void onPeerMessage(PeerLink.PeerMsg m) {
        if (m.segs != null && m.segs.length() > 0) {
            Object firstObj = m.segs.opt(0);
            if (firstObj instanceof JSONObject) {
                JSONObject first = (JSONObject) firstObj;
                String ct = first.optString("type", "");
                if ("friend-request".equals(ct)) { onFriendRequest(m.from, first); return; }
                if ("friend-accept".equals(ct)) { onFriendAccept(m.from, first); return; }
            }
        }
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
        // 后台收到消息 → 通知栏提示「谁 + 内容」；界面在前台时不打扰（用户自己看得见）
        try {
            if (!com.arktalk.app.Notifier.isForeground()) {
                com.arktalk.app.Notifier.showMessage(ctx, Long.parseLong(m.from), name, previewOfSegs(m.segs));
            }
        } catch (Throwable ignore) { }
        J b = new J().put("type", "event").put("chatKey", key).put("record", record)
                .put("unread", unreadJson()).put("chats", chatSummaries());
        broadcast(b);
    }

    /** 把消息段压成一行通知文案（文本原样，媒体给占位符）。 */
    private static String previewOfSegs(JSONArray segs) {
        if (segs == null) return "（新消息）";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < segs.length() && sb.length() < 100; i++) {
            JSONObject s = segs.optJSONObject(i);
            if (s == null) continue;
            String t = s.optString("type", "");
            JSONObject d = s.optJSONObject("data");
            switch (t) {
                case "text": sb.append(d == null ? "" : d.optString("text", "")); break;
                case "image": sb.append("[图片]"); break;
                case "file": sb.append("[文件] ").append(d == null ? "" : d.optString("name", "")); break;
                case "record": sb.append("[语音]"); break;
                case "video": sb.append("[视频]"); break;
                case "face": sb.append("[表情]"); break;
                case "at": sb.append("@").append(d == null ? "" : d.optString("name", "")); break;
                case "reply": sb.append("回复：").append(d == null ? "" : d.optString("text", "")); break;
                default: sb.append("[").append(t).append("]"); break;
            }
        }
        String out = sb.toString().trim();
        if (out.isEmpty()) return "（新消息）";
        return out.length() > 120 ? out.substring(0, 120) + "…" : out;
    }

    // ---------- 已读 / 未读 ----------
    private File readMarksFile() { return new File(dataDir, "read-marks.json"); }
    private File recalledFile() { return new File(dataDir, "recalled.json"); }

    private void loadReadMarks() {
        try {
            JSONObject j = new JSONObject(new String(java.nio.file.Files.readAllBytes(readMarksFile().toPath()), StandardCharsets.UTF_8));
            java.util.Iterator<String> it = j.keys();
            while (it.hasNext()) { String k = it.next(); long v = j.optLong(k, 0); if (v > 0) readMarks.put(k, v); }
        } catch (Exception ignore) { }
    }

    private void saveReadMarks() {
        J j = new J();
        for (Map.Entry<String, Long> e : readMarks.entrySet()) j.put(e.getKey(), e.getValue());
        try { java.nio.file.Files.write(readMarksFile().toPath(), j.toString().getBytes(StandardCharsets.UTF_8)); }
        catch (Exception e) { listener.log("已读标记保存失败：" + e.getMessage(), "warn"); }
    }

    private void loadRecalled() {
        try {
            JSONObject j = new JSONObject(new String(java.nio.file.Files.readAllBytes(recalledFile().toPath()), StandardCharsets.UTF_8));
            java.util.Iterator<String> it = j.keys();
            while (it.hasNext()) {
                String k = it.next();
                JSONArray arr = j.optJSONArray(k);
                Set<String> s = new HashSet<>();
                if (arr != null) for (int i = 0; i < arr.length(); i++) s.add(String.valueOf(arr.opt(i)));
                if (!s.isEmpty()) recalled.put(k, s);
            }
        } catch (Exception ignore) { }
    }

    private void saveRecalled() {
        J j = new J();
        for (Map.Entry<String, Set<String>> e : recalled.entrySet()) {
            JSONArray arr = new JSONArray();
            for (String id : e.getValue()) arr.put(id);
            j.put(e.getKey(), arr);
        }
        try { java.nio.file.Files.write(recalledFile().toPath(), j.toString().getBytes(StandardCharsets.UTF_8)); }
        catch (Exception e) { listener.log("撤回标记保存失败：" + e.getMessage(), "warn"); }
    }

    // ---------- 已下载登记（回答"下没下过"） ----------
    private File downloadsDoneFile() { return new File(dataDir, "downloads-done.json"); }

    private void loadDownloadsDone() {
        try {
            JSONObject j = new JSONObject(new String(java.nio.file.Files.readAllBytes(downloadsDoneFile().toPath()), StandardCharsets.UTF_8));
            java.util.Iterator<String> it = j.keys();
            while (it.hasNext()) {
                String k = it.next();
                JSONObject v = j.optJSONObject(k);
                if (v != null) downloadsDone.put(k, v);
            }
        } catch (Exception ignore) { }
    }

    private void saveDownloadsDone() {
        J j = new J();
        for (Map.Entry<String, JSONObject> e : downloadsDone.entrySet()) j.put(e.getKey(), e.getValue());
        try { java.nio.file.Files.write(downloadsDoneFile().toPath(), j.toString().getBytes(StandardCharsets.UTF_8)); }
        catch (Exception e) { listener.log("下载登记保存失败：" + e.getMessage(), "warn"); }
    }

    /** 历史消息统一标注：已读状态 + 撤回标记 + 是否仍未送达（撤回按钮的显示依据）。 */
    private JSONObject annotate(String chatKey, JSONObject r) {
        if (r == null) return r;
        try {
            if (r.optBoolean("self_sent", false) && chatKey.matches("^p[0-9]+$")) {
                r.put("read", r.optLong("time", 0) <= readMarks.getOrDefault(chatKey, 0L));
                if (!r.optBoolean("recalled", false)) {
                    r.put("queued", link.isPending(chatKey.substring(1), r.optString("message_id", "")));
                }
            }
            Set<String> s = recalled.get(chatKey);
            if (s != null && s.contains(String.valueOf(r.optString("message_id", "")))) r.put("recalled", true);
            // 文件卡片补上"已保存"信息（下载登记里有就带上，避免"不知道下没下过"）
            JSONArray segs = r.optJSONArray("message");
            if (segs != null) {
                boolean changed = false;
                for (int i = 0; i < segs.length(); i++) {
                    JSONObject seg = segs.optJSONObject(i);
                    if (seg == null || !"file".equals(seg.optString("type", ""))) continue;
                    JSONObject d = seg.optJSONObject("data");
                    if (d == null || d.has("downloaded")) continue;
                    JSONObject done = downloadsDone.get(d.optString("file_id", ""));
                    if (done == null) continue;
                    d.put("downloaded", true).put("where", done.optString("where", "")).put("dpath", done.optString("path", ""));
                    changed = true;
                }
                if (changed) r.put("message", segs);
            }
        } catch (Throwable ignore) { }
        return r;
    }

    /** 打开私聊会话时调用：告诉对方「我看到这里了」。离线挂起，对方上线补发。 */
    private void sendReadReceipt(String chatKey) {
        if (chatKey == null || !chatKey.matches("^p[0-9]+$")) return;
        String uid = chatKey.substring(1);
        if (findFriendByStringId(uid) == null) return;
        long ts = System.currentTimeMillis() / 1000;
        if (readSent.getOrDefault(chatKey, 0L) >= ts) return; // 同一秒内重复触发不必重发
        if (link.sendRead(uid, ts)) { readSent.put(chatKey, ts); readPending.remove(chatKey); }
        else readPending.put(chatKey, ts);
    }

    private void flushReadPending(String chatKey) {
        Long ts = readPending.get(chatKey);
        if (ts == null || chatKey == null || !chatKey.matches("^p[0-9]+$")) return;
        if (link.sendRead(chatKey.substring(1), ts)) { readPending.remove(chatKey); readSent.put(chatKey, ts); }
    }

    /** 对方读了：更新标记并通知界面（界面只改自己发的消息）。 */
    private void onPeerRead(String accountId, long ts) {
        if (ts <= 0) return;
        String key = "p" + accountId;
        Long cur = readMarks.get(key);
        if (cur != null && ts <= cur) return;
        readMarks.put(key, ts);
        saveReadMarks();
        broadcast(new J().put("type", "read").put("chatKey", key).put("upTo", ts));
    }

    /** 保存聊天图片（灯箱里的"保存图片"）：base64 解码 → 公共下载目录。 */
    private JSONObject saveImage(JSONObject p) throws Exception {
        String dataUrl = p.optString("dataUrl", "");
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("^data:image/([a-zA-Z0-9.+-]+);base64,(.+)$").matcher(dataUrl);
        if (!m.find()) throw new Exception("不是有效的图片数据");
        String ext = m.group(1).toLowerCase();
        if (ext.equals("jpeg")) ext = "jpg"; else ext = ext.split("\\+")[0];
        byte[] buf = android.util.Base64.decode(m.group(2), android.util.Base64.DEFAULT);
        if (buf.length == 0) throw new Exception("图片数据为空");
        // 图片统一按精确时间命名：IMG_20261127-201447-123.png（含毫秒，避免同秒重名）
        String stamp = new java.text.SimpleDateFormat("yyyyMMdd-HHmmss-SSS", java.util.Locale.US)
                .format(new java.util.Date());
        String base = "IMG_" + stamp;
        if (!base.toLowerCase().matches(".*\\.[a-z0-9]{2,5}")) base = base + "." + ext;
        File tmp = new File(downloadsDir, "img-" + System.currentTimeMillis() + "-" + base);
        try (FileOutputStream o = new FileOutputStream(tmp)) { o.write(buf); }
        String[] pub = publishDownload(tmp, base);
        String where = pub == null ? tmp.getAbsolutePath() : pub[0];
        if (pub != null && !pub[1].equals(tmp.getAbsolutePath())) tmp.delete();
        return new J().put("where", where).put("size", buf.length);
    }

    // ---------- 撤回（目前只支持"还没发出去"的消息） ----------
    private JSONObject recallMessage(JSONObject p) throws Exception {
        String chatKey = p.optString("chatKey", "");
        String mid = p.optString("messageId", "");
        if (!chatKey.matches("^[pg][0-9]+$")) throw new Exception("非法会话");
        JSONObject rec = store.findById(chatKey, mid);
        if (rec == null) throw new Exception("消息不存在");
        if (!rec.optBoolean("self_sent", false)) throw new Exception("只能撤回自己发的消息");
        Set<String> s = recalled.get(chatKey);
        if (s != null && s.contains(mid)) return new J().put("ok", true).put("cancelled", true);
        String uid = chatKey.substring(1);
        // 唯一准许条件：还在发件箱里（一次都没发出去）
        if (!link.isQueued(uid, mid)) throw new Exception("消息已发出，暂不支持撤回");
        link.cancelQueued(uid, mid);
        recalled.computeIfAbsent(chatKey, k -> new HashSet<>()).add(mid);
        saveRecalled();
        broadcast(new J().put("type", "recalled").put("chatKey", chatKey).put("messageId", mid));
        return new J().put("ok", true).put("cancelled", true);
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
            JSONArray reqs = j.optJSONArray("friendRequests");
            if (friends != null) for (int i = 0; i < friends.length(); i++) localFriends.put(friends.get(i));
            if (groups != null) for (int i = 0; i < groups.length(); i++) localGroups.put(groups.get(i));
            if (reqs != null) for (int i = 0; i < reqs.length(); i++) friendRequests.put(reqs.get(i));
            openp2pToken = j.optString("openp2pToken", "");
            JSONArray saved = j.optJSONArray("openp2pTokens");
            openp2pTokens = new JSONArray();
            if (saved != null) for (int i = 0; i < saved.length(); i++) openp2pTokens.put(saved.get(i));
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
                    .put("friendRequests", friendRequests)
                    .put("openp2pToken", openp2pToken).put("openp2pTokens", openp2pTokens);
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
                .put("friendRequests", listFriendRequests().optJSONArray("requests"))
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
