// ArkTalk 自研 P2P 传输内核（Java 版，与桌面端 src/p2p.js 同协议同语义）。
//
// 设备之间直接以 WebSocket 互连（局域网直连；跨网由 OpenP2P 提供端口映射）。
// 与 QQ / SnowLuma / OneBot 无任何数据沟通——完全独立的协议。
//
// 协议（JSON 帧，v=1）：
//   hello      双向首帧 { accountId }
//   msg        { id, from, to, time, segs }        收到即回 ack
//   ack        { id }                              收到 ack 才算送达，否则进发件箱补发
//   profile    { accountId, nickname, avatar }     资料变更推送
//   file-*     文件传输帧，原样交给上层 Bridge
//
// 可靠性：未 ack 的消息进离线发件箱，对端可达后自动补发。
package com.arktalk.bridge;

import org.java_websocket.WebSocket;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.handshake.ServerHandshake;
import org.java_websocket.server.WebSocketServer;
import org.json.JSONArray;
import org.json.JSONObject;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class PeerLink {
    public interface Listener {
        void onPeerOnline(String accountId);
        void onPeerOffline(String accountId);
        void onPeerMessage(PeerMsg m);
        void onPeerProfile(String accountId, String nickname, String avatar);
        void onFileFrame(String from, JSONObject frame);
        /** 对方的已读回执：读到 ts 之前的消息都看过了。 */
        default void onPeerRead(String accountId, long ts) { }
        /** 入站连接自动学习到对端最新地址（对方换网免手填），上层落盘。 */
        default void onEndpointLearned(String accountId, String endpoint) { }
        void log(String msg, String level);
    }

    public static class PeerMsg {
        public String from, to, id;
        public long time;
        public JSONArray segs;
    }

    /** 每条连接的元数据（Java-WebSocket 的 WebSocket 不能挂字段，用侧表存）。 */
    private static class Conn {
        String side;      // inbound / outbound
        volatile String peerId;
        volatile String remoteIp; // 入站来源 IP（自动学习对端最新地址用）
        volatile String dialTarget; // 出站拨号的目标账号（拨号失败时安排重试用）
        volatile String dialEp;     // 这条出站连接拨的地址（地址健康度打分用）
        volatile Race race;         // 所属竞速轮（落败候选不计失败）
        volatile long dialT0;
        volatile boolean helloSent; // hello 每条连接只发一次
        volatile long openedAt = System.currentTimeMillis();
        volatile long lastRx = System.currentTimeMillis(); // 最后一次收到帧/ pong 的时间（半开连接判定）
        final List<JSONObject> pendingAck = new ArrayList<>();
    }

    /** 一轮"多路竞速拨号"。借鉴 ICE / libp2p：同时拨多个候选，谁先握手成功谁获胜。 */
    private static class Race {
        String id;
        volatile boolean done;
        int pending;
        final List<WebSocket> socks = new ArrayList<>();
        final List<ScheduledFuture<?>> timers = new ArrayList<>();
        volatile ScheduledFuture<?> deadline;
    }

    /** 单个候选地址的健康度：成功/失败次数、RTT、冷却截止时间。 */
    private static class Cand {
        int ok, fail;
        volatile long rtt = 9999, cool, lastOk;
    }

    private static final int PROTO = 1;

    // ---- 连接策略参数（与桌面端 src/p2p.js 保持一致）----
    private static final int MAX_RACE = 3;              // 同轮并行候选数
    private static final long RACE_STAGGER_MS = 180;    // 候选错开（ms）
    private static final long OFFLINE_GRACE_MS = 2500;  // 掉线滞后（ms）
    private static final int DEDUPE_MAX = 600;          // 消息去重窗口
    private static final long STALE_MS = 20000;         // 连接仲裁用：超过 20s 无动静的旧连接不再优先保留

    private final String selfId;
    private final int port;
    private final Listener listener;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    /** 连接质量统计（诊断包用）：连接/断开次数与最后一次断开原因。 */
    public static class PeerStat {
        public volatile int connects, closes, dialFails;
        public volatile String lastClose = "";
        public volatile long lastOnlineAt, lastOfflineAt;
    }

    private final Map<String, PeerStat> stats = new ConcurrentHashMap<>();

    public PeerStat statOf(String id) { return stats.computeIfAbsent(id, k -> new PeerStat()); }

    /** 诊断：每个账号的地址列表 + 连接统计，用于判断"绿灰交替"是连不上还是连上就断。 */
    /** 诊断：地址学习池——每联系人成功过的历史地址（按最近成功时间降序）。 */
    public JSONObject addrHistory() {
        J out = new J();
        for (Map.Entry<String, Map<String, Cand>> en : scores.entrySet()) {
            List<Object[]> list = new ArrayList<>();
            for (Map.Entry<String, Cand> ce : en.getValue().entrySet()) {
                Cand s = ce.getValue();
                long lastOk; int okN; long rtt;
                synchronized (s) { lastOk = s.lastOk; okN = s.ok; rtt = s.rtt; }
                if (okN > 0) list.add(new Object[]{ ce.getKey(), okN, rtt, lastOk });
            }
            if (list.isEmpty()) continue;
            list.sort((a, b) -> Long.compare((Long) b[3], (Long) a[3]));
            JSONArray arr = new JSONArray();
            for (Object[] o : list) {
                J e = new J();
                e.put("ep", (String) o[0]).put("ok", (int) o[1]).put("rtt", (long) o[2]).put("lastOk", (long) o[3]);
                arr.put(e);
            }
            out.put(en.getKey(), arr);
        }
        return out;
    }

    public JSONObject linkStats() {
        J out = new J();
        java.util.Set<String> ids = new java.util.HashSet<>();
        ids.addAll(endpoints.keySet());
        ids.addAll(peers.keySet());
        ids.addAll(stats.keySet());
        for (String id : ids) {
            PeerStat st = statOf(id);
            J j = new J();
            j.put("online", isOnline(id));
            j.put("connects", st.connects).put("closes", st.closes).put("dialFails", st.dialFails);
            j.put("lastClose", st.lastClose);
            j.put("lastOnlineAt", st.lastOnlineAt).put("lastOfflineAt", st.lastOfflineAt);
            List<String> eps = endpoints.get(id);
            if (eps != null) {
                JSONArray arr = new JSONArray();
                synchronized (eps) { for (String e : eps) arr.put(e); }
                j.put("endpoints", arr);
            }
            // 地址健康度：ok/fail/rtt/cool=还需冷却多少毫秒（>0 说明该地址正被退避）
            Map<String, Cand> cs = scores.get(id);
            if (cs != null && !cs.isEmpty()) {
                JSONArray arr = new JSONArray();
                long now = System.currentTimeMillis();
                for (Map.Entry<String, Cand> ce : cs.entrySet()) {
                    Cand s = ce.getValue();
                    J o = new J();
                    o.put("ep", ce.getKey()).put("ok", s.ok).put("fail", s.fail)
                     .put("rtt", s.rtt).put("cool", Math.max(0, s.cool - now));
                    arr.put(o);
                }
                j.put("cands", arr);
            }
            out.put(id, j);
        }
        return out;
    }

    /** 记录一次断开（code/reason 来自 Java-WebSocket，诊断时能看出是超时、对端关闭还是拨号失败）。 */
    private void noteClose(WebSocket ws, int code, String reason) {
        Conn c = conns.get(ws);
        if (c == null) return;
        if (c.peerId != null) {
            PeerStat st = statOf(c.peerId);
            st.closes++;
            st.lastOfflineAt = System.currentTimeMillis();
            st.lastClose = code + " " + (reason == null ? "" : reason) + " / " + c.side;
        } else if (c.dialTarget != null) {
            PeerStat st = statOf(c.dialTarget);
            st.dialFails++;
            st.lastClose = code + " " + (reason == null ? "" : reason) + " / dial-fail";
        }
    }

    private final Map<String, WebSocket> peers = new ConcurrentHashMap<>();
    private final Map<WebSocket, Conn> conns = new ConcurrentHashMap<>();
    private final Map<String, List<String>> endpoints = new ConcurrentHashMap<>(); // 账号 -> 地址列表（可多个轮换）
    private final Map<String, Integer> epIdx = new ConcurrentHashMap<>();          // 账号 -> 上次拨号下标
    private final Map<String, ScheduledFuture<?>> retries = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Cand>> scores = new ConcurrentHashMap<>();  // 账号 -> 地址 -> 健康度
    private final Map<String, Race> races = new ConcurrentHashMap<>();                // 账号 -> 进行中的竞速轮
    private final Map<String, ScheduledFuture<?>> offTimers = new ConcurrentHashMap<>(); // 账号 -> 掉线滞后定时
    private final Map<String, Integer> failStreak = new ConcurrentHashMap<>();        // 账号 -> 连续失败轮数
    private final Map<String, java.util.Set<String>> seen = new ConcurrentHashMap<>(); // 账号 -> 已投递消息 id
    private volatile WsServer server;
    private volatile boolean stopped = false;

    // ---- 地址学习：持久化地址池（与桌面端 src/p2p.js 对称）----
    // 内存 scores 重启就丢：换网/重启后历史认知清零。把成功联通过的地址持久化，
    // 启动时恢复统计并把历史地址并入候选，对方换网后重连更快命中。
    private volatile String historyPath = "";                 // 持久化文件（dataDir/endpoint-history.json）
    private final java.util.concurrent.atomic.AtomicBoolean histScheduled = new java.util.concurrent.atomic.AtomicBoolean(false);
    private static final int HIST_MAX_PER_ID = 8;             // 每联系人最多记 8 条历史地址
    private static final long HIST_SAVE_DELAY_MS = 3000;      // 打分后节流落盘延迟

    /** 本机隧道地址（127.x / ::1 / localhost）不进历史池——由穿透机制每轮注入。 */
    private static boolean isLoopbackEp(String ep) {
        String s = ep == null ? "" : ep;
        return s.startsWith("127.") || s.startsWith("::1") || s.startsWith("[::1]") || s.startsWith("localhost:");
    }

    public PeerLink(String selfId, int port, Listener listener) {
        this.selfId = selfId;
        this.port = port;
        this.listener = listener;
    }

    /** 设置地址学习持久化文件并立即恢复历史（Bridge 创建 link 后调用）。 */
    public void setHistoryFile(String path) {
        this.historyPath = path == null ? "" : path;
        loadHistory();
    }

    // ---------- 生命周期 ----------
    public void start() throws Exception {
        stopped = false;
        server = new WsServer(new InetSocketAddress("0.0.0.0", port));
        server.setConnectionLostTimeout(30);
        server.start();
        // 周期自愈：每 15s 扫一遍已知地址，没连上的自动补拨——对方后上线也能自动恢复在线
        scheduler.scheduleWithFixedDelay(() -> {
            if (stopped) return;
            for (String id : endpoints.keySet()) {
                if (!peers.containsKey(id)) dial(id);
            }
        }, 10, 15, TimeUnit.SECONDS);
        listener.log("P2P 内核：监听 0.0.0.0:" + port, "info");
    }

    public void stop() {
        stopped = true;
        for (Race r : races.values()) {
            r.done = true;
            if (r.deadline != null) r.deadline.cancel(false);
            for (ScheduledFuture<?> t : r.timers) t.cancel(false);
        }
        races.clear();
        for (ScheduledFuture<?> f : offTimers.values()) f.cancel(false);
        offTimers.clear();
        scheduler.shutdownNow();
        for (ScheduledFuture<?> f : retries.values()) f.cancel(false);
        retries.clear();
        persistHistory();  // 退出前同步落盘（节流任务已被 shutdownNow 取消）
        try { if (server != null) server.stop(0); } catch (Exception ignore) { }
        for (WebSocket ws : new java.util.HashSet<>(peers.values())) {
            try { ws.close(1001, "bye"); } catch (Exception ignore) { }
        }
        peers.clear(); conns.clear();
    }

    // ---------- 登记/发送 ----------
    /**
     * 登记/更新对端地址，并（若未连）发起出站连接。
     * endpoint 支持多个地址（逗号/空格分隔），拨号失败自动轮换——适配网络环境变化。
     * @return 是否新增了地址
     */
    public boolean setEndpoint(String accountId, String endpoint) {
        String id = String.valueOf(accountId);
        List<String> list = new ArrayList<>();
        if (endpoint != null) {
            for (String s : endpoint.split("[\\s,;，；]+")) {
                s = s.trim();
                if (s.isEmpty()) continue;
                list.add(s.contains(":") ? s : s + ":" + 3021);
            }
        }
        if (list.isEmpty()) return false;
        List<String> cur = endpoints.computeIfAbsent(id, k -> new ArrayList<>());
        boolean added = false;
        synchronized (cur) {
            for (String a : list) if (!cur.contains(a)) { cur.add(a); added = true; }
        }
        if (added) {
            synchronized (peers) {
                if (!peers.containsKey(id)) dial(id);
            }
        }
        return added;
    }

    /** 是否在线。掉线宽限期内仍算在线，避免界面圆点"绿灰交替"。 */
    public boolean isOnline(String accountId) {
        String id = String.valueOf(accountId);
        WebSocket ws = peers.get(id);
        if (ws != null && ws.isOpen()) return true;
        return offTimers.containsKey(id);
    }

    /** 在线账号 -> true/false 的映射（供界面设备在线状态）。 */
    public JSONObject onlineMap() {
        J m = new J();
        for (Map.Entry<String, WebSocket> e : peers.entrySet()) m.put(e.getKey(), e.getValue().isOpen());
        for (String id : offTimers.keySet()) if (!m.has(id)) m.put(id, true);
        return m;
    }

    /**
     * 发送一条消息。在线即发并等 ack（10s 兜底转发件箱）；离线入发件箱，可达后补发。
     * 返回 envelope（含生成的消息 id / 时间），queued 表示是否进了发件箱。
     */
    public JSONObject send(String accountId, JSONArray segs) {
        String id = String.valueOf(accountId);
        J envelope = new J();
        envelope.put("v", PROTO).put("type", "msg")
                .put("id", UUID.randomUUID().toString())
                .put("from", selfId).put("to", id)
                .put("time", System.currentTimeMillis() / 1000)
                .put("segs", segs);
        WebSocket ws = peers.get(id);
        if (ws != null && ws.isOpen()) {
            ws.send(envelope.toString());
            awaitAck(ws, envelope);
            envelope.put("queued", false);
            return envelope;
        }
        queueOutbox(id, envelope);
        synchronized (peers) {
            if (endpoints.containsKey(id) && !peers.containsKey(id)) dial(id);
        }
        envelope.put("queued", true);
        return envelope;
    }

    private static synchronized void queueOutbox(String id, JSONObject envelope) {
        List<JSONObject> q = outboxOf(id);
        q.add(envelope);
    }

    private static final Map<String, List<JSONObject>> OUTBOX_SYNC = new ConcurrentHashMap<>();

    private static List<JSONObject> outboxOf(String id) {
        return OUTBOX_SYNC.computeIfAbsent(id, k -> new ArrayList<>());
    }

    /** 消息是否还在发件箱里（从未发出去过）——"未发出撤回"的唯一准许条件。 */
    public boolean isQueued(String accountId, String messageId) {
        List<JSONObject> q = outboxOf(String.valueOf(accountId));
        synchronized (q) {
            for (JSONObject e : q) if (messageId != null && messageId.equals(e.optString("id", ""))) return true;
        }
        return false;
    }

    /** 消息是否还没送达（在发件箱或已发出待 ack 队列里）。 */
    public boolean isPending(String accountId, String messageId) {
        if (isQueued(accountId, messageId)) return true;
        WebSocket ws = peers.get(String.valueOf(accountId));
        Conn c = ws == null ? null : conns.get(ws);
        if (c == null || messageId == null) return false;
        synchronized (c.pendingAck) {
            for (JSONObject e : c.pendingAck) if (messageId.equals(e.optString("id", ""))) return true;
        }
        return false;
    }

    /** 已读回执：告诉对方「我读完了截至 ts 的、来自你的消息」。离线静默丢弃。 */
    public boolean sendRead(String accountId, long ts) {
        WebSocket ws = peers.get(String.valueOf(accountId));
        if (ws == null || !ws.isOpen()) return false;
        J f = new J();
        f.put("v", PROTO).put("type", "read").put("ts", ts);
        try { ws.send(f.toString()); return true; } catch (Exception e) { return false; }
    }

    /** 撤回"还没发出去"的消息：从发件箱与待确认队列里删掉。返回是否真的删了。 */
    public boolean cancelQueued(String accountId, String messageId) {
        String id = String.valueOf(accountId);
        boolean removed = false;
        List<JSONObject> q = outboxOf(id);
        synchronized (q) {
            for (java.util.Iterator<JSONObject> it = q.iterator(); it.hasNext(); ) {
                if (messageId.equals(it.next().optString("id", ""))) { it.remove(); removed = true; }
            }
        }
        WebSocket ws = peers.get(id);
        Conn c = ws == null ? null : conns.get(ws);
        if (c != null) {
            synchronized (c.pendingAck) {
                for (java.util.Iterator<JSONObject> it = c.pendingAck.iterator(); it.hasNext(); ) {
                    if (messageId.equals(it.next().optString("id", ""))) { it.remove(); removed = true; }
                }
            }
        }
        return removed;
    }

    /** 直发一帧（不排队）。对端不在线返回 false。 */
    public boolean sendFrame(String accountId, JSONObject frame) {
        WebSocket ws = peers.get(String.valueOf(accountId));
        if (ws == null || !ws.isOpen()) return false;
        J f = new J();
        java.util.Iterator<String> it = frame.keys();
        while (it.hasNext()) { String k = it.next(); f.put(k, frame.opt(k)); }
        f.put("v", PROTO);
        ws.send(f.toString());
        return true;
    }

    public void pushProfile(String accountId, JSONObject profile) {
        WebSocket ws = peers.get(String.valueOf(accountId));
        if (ws != null && ws.isOpen()) {
            J f = new J();
            f.put("v", PROTO).put("type", "profile").put("accountId", selfId)
                    .put("nickname", profile.optString("nickname", ""))
                    .put("avatar", profile.optString("avatar", ""));
            ws.send(f.toString());
        }
    }

    // ---------- 入站服务端 ----------
    private class WsServer extends WebSocketServer {
        WsServer(InetSocketAddress addr) { super(addr); }
        @Override public void onOpen(WebSocket ws, ClientHandshake h) {
            setup(ws, "inbound");
            Conn c = conns.get(ws);
            if (c != null && ws.getRemoteSocketAddress() != null) {
                c.remoteIp = ws.getRemoteSocketAddress().getAddress().getHostAddress();
            }
        }
        @Override public void onClose(WebSocket ws, int code, String reason, boolean remote) { onConnClosed(ws, code, reason); }
        @Override public void onMessage(WebSocket ws, String message) { handle(ws, message); }
        @Override public void onError(WebSocket ws, Exception ex) { /* close 会跟着来 */ }
        @Override public void onStart() { }
    }

    private void setup(WebSocket ws, String side) {
        Conn c = new Conn();
        c.side = side;
        conns.put(ws, c);
    }

    /**
     * 兜底：任何一帧解析/回调抛出的异常（含 StackOverflowError）都不能逃出这里。
     * 逃出去会杀掉 Java-WebSocket 的读线程 → 连接断 → 重连 → 表现为"打字/收消息就闪退或闪断"。
     */
    private void handle(WebSocket ws, String raw) {
        try {
            handleInner(ws, raw);
        } catch (Throwable t) {
            try { listener.log("处理来帧失败（已隔离）：" + t, "warn"); } catch (Throwable ignore) { }
        }
    }

    private void handleInner(WebSocket ws, String raw) {
        JSONObject f;
        try { f = new JSONObject(raw); } catch (Exception e) { return; }
        if (f.optInt("v", 0) != PROTO) return;
        Conn c = conns.get(ws);
        if (c == null) return;
        c.lastRx = System.currentTimeMillis();
        String type = f.optString("type", "");
        switch (type) {
            case "hello": {
                String peerId = String.valueOf(f.optString("accountId", ""));
                if (peerId.isEmpty() || peerId.equals(selfId)) { ws.close(4002, "bad hello"); return; }
                // hello 是"握手"不是"心跳"：同一条连接上重复 hello 直接忽略。
                // 旧实现收到 hello 就回一条 hello，两端会无限回环（实测每秒数万条），把隧道带宽吃光。
                if (peerId.equals(c.peerId)) break;
                // 多路竞速：谁先完成 hello 谁获胜，其余候选立刻关闭。
                Race rc = c.race;
                if (rc != null && !rc.done) winRace(rc, ws, c);
                // 同账号多连接仲裁：保留"由较小 accountId 一方发起"的连接（确定性，避免双向拨号互顶）
                WebSocket old = peers.get(peerId);
                if (old != null && old != ws && old.isOpen()) {
                    WebSocket keep = preferKeep(ws, old, peerId, c);
                    if (keep == old) { try { ws.close(4003, "duplicate"); } catch (Exception ignore) { } return; }
                    try { old.close(4003, "replaced"); } catch (Exception ignore) { }
                }
                c.peerId = peerId;
                peers.put(peerId, ws);
                // 自动学习：对方连进来时记住它的最新 IP（换网不用重新填地址）
                if ("inbound".equals(c.side) && c.remoteIp != null) {
                    String learned = learnEndpoint(peerId, c.remoteIp);
                    if (learned != null) listener.onEndpointLearned(peerId, learned);
                }
                sendHello(ws, c);
                ScheduledFuture<?> pendingOff = offTimers.remove(peerId);
                if (pendingOff != null) pendingOff.cancel(false);
                PeerStat st = statOf(peerId);
                st.connects++;
                st.lastOnlineAt = System.currentTimeMillis();
                listener.onPeerOnline(peerId);
                flushOutbox(peerId);
                break;
            }
            case "msg": {
                J ack = new J();
                ack.put("v", PROTO).put("type", "ack").put("id", f.optString("id", ""));
                ws.send(ack.toString());
                if (c.peerId != null && String.valueOf(f.optString("from", "")).equals(c.peerId)) {
                    PeerMsg m = new PeerMsg();
                    m.from = c.peerId;
                    m.to = String.valueOf(f.optString("to", ""));
                    m.id = f.optString("id", "");
                    m.time = f.optLong("time", System.currentTimeMillis() / 1000);
                    m.segs = f.optJSONArray("segs") == null ? new JSONArray() : f.optJSONArray("segs");
                    // 断线补发 / ack 丢失会造成同 id 重复帧：窗口内只投递一次
                    if (m.id != null && !m.id.isEmpty() && dupSeen(c.peerId, m.id)) break;
                    listener.onPeerMessage(m);
                }
                break;
            }
            case "ack": {
                String msgId = f.optString("id", "");
                synchronized (c.pendingAck) {
                    c.pendingAck.removeIf(e -> e.optString("id", "").equals(msgId));
                }
                List<JSONObject> q = outboxOf(c.peerId == null ? "" : c.peerId);
                synchronized (q) {
                    q.removeIf(e -> e.optString("id", "").equals(msgId));
                }
                break;
            }
            case "read": {
                // 已读回执：只认"本连接已握手的那一方"发的
                if (c.peerId != null) listener.onPeerRead(c.peerId, f.optLong("ts", 0));
                break;
            }
            case "profile": {
                if (c.peerId != null && String.valueOf(f.optString("accountId", "")).equals(c.peerId)) {
                    listener.onPeerProfile(c.peerId, f.optString("nickname", ""), f.optString("avatar", ""));
                }
                break;
            }
            default: {
                if (type.startsWith("file-") && c.peerId != null) listener.onFileFrame(c.peerId, f);
            }
        }
    }

    /** 学习到的对端地址（入站来源 IP + 对端 P2P 端口）。已存在返回 null。回环地址（OpenP2P 隧道来源）不学。 */
    private String learnEndpoint(String peerId, String ip) {
        if (ip.startsWith("127.") || ip.equals("::1")) return null;
        // 虚拟网卡地址不能当对端地址用：10.66.66.x 是本机 DNS 修复隧道的 TUN 网段，
        // 拨它等于拨自己（包进了隧道被丢掉），会造成"每轮拨号先失败一次"的假掉线。
        if (ip.startsWith("10.66.66.") || ip.startsWith("169.254.")) return null;
        List<String> cur = endpoints.computeIfAbsent(peerId, k -> new ArrayList<>());
        String knownPort = null;
        synchronized (cur) {
            for (String a : cur) {
                String p = a.substring(a.lastIndexOf(':') + 1);
                if (p.matches("\\d+")) { knownPort = p; break; }
            }
            String cand = ip + ":" + (knownPort != null ? knownPort : String.valueOf(3021));
            if (cur.contains(cand)) return null;
            cur.add(0, cand); // 最新地址排最前，优先拨
            return cand;
        }
    }

    /** 双连接仲裁：保留由较小 accountId 一方发起的连接。clientOf = 该连接的发起方 id。 */
    private WebSocket preferKeep(WebSocket newWs, WebSocket oldWs, String peerId, Conn newConn) {
        Conn oldConn = conns.get(oldWs);
        // 例外：旧连接已长时间没动静（半开/对端早已不认这条）→ 让位给刚 hello 成功、被证明活着的新连接。
        // 否则"电脑保留自己发起的死连接、踢掉手机新拨进来的活连接"，表现成一端永远离线且无法自愈。
        if (oldConn == null
            || System.currentTimeMillis() - Math.max(oldConn.lastRx, oldConn.openedAt) > STALE_MS) {
            return newWs;
        }
        String a = newConn.side.equals("outbound") ? selfId : peerId;
        String b = oldConn.side.equals("outbound") ? selfId : peerId;
        if (!a.equals(b)) return a.compareTo(b) < 0 ? newWs : oldWs;
        return oldWs; // 同向重复：保留旧连接
    }

    /** 连接断开入口：区分"竞速候选失败"与"现役连接掉线"。 */
    private void onConnClosed(WebSocket ws, int code, String reason) {
        noteClose(ws, code, reason);
        Conn c = conns.get(ws);
        if (c == null) return;
        if (c.peerId == null) {
            Race r = c.race;
            if (r != null && !r.done) {
                scoreFail(r.id, c.dialEp);
                r.pending--;
                if (r.pending <= 0) endRace(r);
            } else if (c.dialTarget != null && !stopped && !peers.containsKey(c.dialTarget)) {
                scheduleRetry(c.dialTarget);
            }
            conns.remove(ws);
            return;
        }
        closed(ws);
    }

    private void closed(WebSocket ws) {
        Conn c = conns.remove(ws);
        if (c == null) return;
        if (c.peerId == null) {
            if (c.dialTarget != null && !stopped && !peers.containsKey(c.dialTarget)) {
                scheduleRetry(c.dialTarget);
            }
            return;
        }
        String id = c.peerId;
        WebSocket cur = peers.get(id);
        if (cur == ws) {
            peers.remove(id);
            offlineLater(id);   // 掉线滞后：宽限期内接回来就不报离线，界面不再闪灰
        }
        // 未 ack 的待确认消息回收到发件箱（补发）
        synchronized (c.pendingAck) {
            List<JSONObject> q = outboxOf(id);
            synchronized (q) {
                q.addAll(c.pendingAck);
            }
            c.pendingAck.clear();
        }
        scheduleRetry(id);
    }

    // ---------- 地址健康度（借鉴 ICE 的 candidate pair / libp2p 的地址排序） ----------

    // ---- 地址学习：持久化地址池 ----

    /** 启动时恢复历史地址：统计回填 scores，成功过的地址重新并入候选列表。 */
    private void loadHistory() {
        if (historyPath.isEmpty()) return;
        try {
            String txt = new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(historyPath)),
                java.nio.charset.StandardCharsets.UTF_8);
            JSONObject root = new JSONObject(txt);
            JSONObject links = root.optJSONObject("links");
            if (links == null) return;
            java.util.Iterator<String> ids = links.keys();
            int restored = 0;
            while (ids.hasNext()) {
                String id = ids.next();
                org.json.JSONArray arr = links.optJSONArray(id);
                if (arr == null) continue;
                for (int i = 0; i < arr.length(); i++) {
                    JSONObject e = arr.optJSONObject(i);
                    if (e == null) continue;
                    String ep = e.optString("ep", "");
                    if (ep.isEmpty() || isLoopbackEp(ep)) continue;
                    int okN = e.optInt("ok", 0);
                    if (okN > 0) {              // 只恢复成功过的（失败统计重启清零，给死地址翻身机会）
                        Cand s = candOf(id, ep);
                        synchronized (s) {
                            s.ok = Math.max(1, okN);
                            s.rtt = Math.max(1, e.optLong("rtt", 9999));
                            s.lastOk = e.optLong("lastOk", 0);
                        }
                        restored++;
                    }
                    // 历史地址并入候选（追加在已有候选之后：联系人配置的地址与隧道优先）
                    List<String> cur = endpoints.computeIfAbsent(id, k -> new ArrayList<>());
                    synchronized (cur) { if (!cur.contains(ep)) cur.add(ep); }
                }
            }
            if (restored > 0 && listener != null) listener.log("地址学习：恢复 " + restored + " 条历史地址统计", "info");
        } catch (Exception e) {
            // 文件不存在或损坏：静默忽略（首次运行/升级场景）
        }
    }

    /** 打分变化后节流落盘（3 秒合并写一次，避免高频拨号写爆磁盘）。 */
    private void persistSoon() {
        if (historyPath.isEmpty() || stopped) return;
        if (!histScheduled.compareAndSet(false, true)) return;
        scheduler.schedule(() -> {
            histScheduled.set(false);
            if (!stopped) persistHistory();
        }, HIST_SAVE_DELAY_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /** 把成功过的地址统计写入磁盘（原子写：tmp + rename）。 */
    private void persistHistory() {
        if (historyPath.isEmpty()) return;
        try {
            JSONObject links = new JSONObject();
            for (java.util.Map.Entry<String, Map<String, Cand>> en : scores.entrySet()) {
                String id = en.getKey();
                List<Object[]> list = new ArrayList<>();
                for (java.util.Map.Entry<String, Cand> ce : en.getValue().entrySet()) {
                    Cand s = ce.getValue();
                    int okN;
                    long rtt, lastOk;
                    synchronized (s) { okN = s.ok; rtt = s.rtt; lastOk = s.lastOk; }
                    if (okN <= 0 || isLoopbackEp(ce.getKey())) continue;
                    list.add(new Object[]{ ce.getKey(), okN, rtt, lastOk });
                }
                if (list.isEmpty()) continue;
                list.sort((a, b) -> Long.compare((Long) b[3], (Long) a[3])); // lastOk 降序
                org.json.JSONArray arr = new org.json.JSONArray();
                for (int i = 0; i < list.size() && i < HIST_MAX_PER_ID; i++) {
                    Object[] o = list.get(i);
                    arr.put(new JSONObject().put("ep", (String) o[0]).put("ok", (int) o[1])
                        .put("rtt", (long) o[2]).put("lastOk", (long) o[3]));
                }
                links.put(id, arr);
            }
            java.nio.file.Path p = java.nio.file.Paths.get(historyPath);
            java.nio.file.Files.createDirectories(p.getParent());
            java.nio.file.Path tmp = java.nio.file.Paths.get(historyPath + ".tmp");
            java.nio.file.Files.write(tmp, root(links).toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            java.nio.file.Files.move(tmp, p, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } catch (Throwable ignore) {
            // 落盘失败不影响连接功能
        }
    }

    private JSONObject root(JSONObject links) throws org.json.JSONException {
        return new JSONObject().put("v", 1).put("savedAt", System.currentTimeMillis()).put("links", links);
    }

    private Cand candOf(String id, String ep) {
        Map<String, Cand> m = scores.computeIfAbsent(id, k -> new ConcurrentHashMap<>());
        return m.computeIfAbsent(ep, k -> new Cand());
    }

    private void scoreFail(String id, String ep) {
        if (id == null || ep == null) return;
        Cand s = candOf(id, ep);
        synchronized (s) {
            s.fail++;
            // 指数退避：5s → 10s → 20s → 40s → 80s（封顶 2 分钟）
            long back = Math.min(120000L, 5000L << Math.min(5, Math.max(0, s.fail - 1)));
            s.cool = System.currentTimeMillis() + back;
        }
    }

    private void scoreOk(String id, String ep, long rtt) {
        if (id == null || ep == null) return;
        Cand s = candOf(id, ep);
        synchronized (s) {
            s.ok++; s.fail = 0; s.cool = 0; s.rtt = Math.max(1, rtt); s.lastOk = System.currentTimeMillis();
        }
        persistSoon();  // 地址学习：成功过的地址节流落盘
    }

    /** 候选排序：未冷却的排前面 → 成功率高的 → 延迟低的。 */
    private List<String> rank(String id, List<String> list) {
        long now = System.currentTimeMillis();
        List<String> out = new ArrayList<>(list);
        out.sort((a, b) -> {
            Cand sa = candOf(id, a), sb = candOf(id, b);
            boolean ca = sa.cool > now, cb = sb.cool > now;
            if (ca != cb) return ca ? 1 : -1;
            if (ca) return Long.compare(sa.cool, sb.cool);
            double ra = (double) sa.ok / Math.max(1, sa.ok + sa.fail);
            double rb = (double) sb.ok / Math.max(1, sb.ok + sb.fail);
            if (Math.abs(rb - ra) > 1e-9) return rb > ra ? 1 : -1;
            return Long.compare(sa.rtt, sb.rtt);
        });
        return out;
    }

    // ---------- 出站客户端 ----------
    private void sendHello(WebSocket ws, Conn c) {
        if (c == null || c.helloSent) return;
        c.helloSent = true;
        J hello = new J();
        hello.put("v", PROTO).put("type", "hello").put("accountId", selfId);
        try { ws.send(hello.toString()); } catch (Exception ignore) { }
    }

    /**
     * 一轮拨号 = 一次"多路竞速"：同轮拨最多 3 个候选，谁先完成 hello 谁赢，其余立刻关闭。
     * 这样"能通的隧道地址"不会再被"拨不通的局域网地址"挡住整轮。
     */
    private void dial(String accountId) {
        if (stopped) return;
        if (races.containsKey(accountId)) return;          // 本轮已在竞速
        WebSocket cur = peers.get(accountId);
        if (cur != null && cur.isOpen()) return;           // 已有可用连接：保持粘性
        List<String> list = endpoints.get(accountId);
        if (list == null) return;
        List<String> snapshot;
        synchronized (list) {
            if (list.isEmpty()) return;
            snapshot = new ArrayList<>(list);
        }
        List<String> ranked = rank(accountId, snapshot);
        final List<String> picks = ranked.size() > MAX_RACE ? new ArrayList<>(ranked.subList(0, MAX_RACE)) : ranked;
        final Race race = new Race();
        race.id = accountId;
        races.put(accountId, race);
        listener.log("拨号 " + accountId + "：并行尝试 " + join(picks), "info");
        for (int i = 0; i < picks.size(); i++) {
            final String ep = picks.get(i);
            race.timers.add(scheduler.schedule(() -> {
                if (!race.done) dialOne(race, ep);
            }, i * RACE_STAGGER_MS, TimeUnit.MILLISECONDS));
        }
        race.deadline = scheduler.schedule(() -> {
            if (race.done) return;
            for (String ep : picks) scoreFail(accountId, ep);
            endRace(race);
        }, 4500 + RACE_STAGGER_MS * picks.size() + 1200, TimeUnit.MILLISECONDS);
    }

    private void dialOne(Race race, String ep) {
        URI uri;
        try { uri = URI.create("ws://" + ep); } catch (Exception e) { scoreFail(race.id, ep); return; }
        race.pending++;
        WebSocketClient client = new WebSocketClient(uri) {
            @Override public void onOpen(ServerHandshake h) {
                Conn cc = conns.get(this);
                if (cc != null) sendHello(this, cc);
            }
            @Override public void onMessage(String message) { handle(this, message); }
            @Override public void onClose(int code, String reason, boolean remote) { onConnClosed(this, code, reason); }
            @Override public void onError(Exception ex) {
                if (race.done) return; // 落败候选不必刷屏
                PeerStat st = statOf(race.id);
                st.dialFails++;
                st.lastClose = "error: " + ex.getMessage();
            }
        };
        setup(client, "outbound");
        Conn dc = conns.get(client);
        if (dc != null) { dc.dialTarget = race.id; dc.dialEp = ep; dc.race = race; dc.dialT0 = System.currentTimeMillis(); }
        race.socks.add(client);
        try { client.connect(); } catch (Exception e) { scoreFail(race.id, ep); race.pending--; if (race.pending <= 0) endRace(race); }
    }

    /** 冠军产生：记录成功地址、关掉其余候选。 */
    private void winRace(Race race, WebSocket ws, Conn c) {
        race.done = true;
        if (race.deadline != null) race.deadline.cancel(false);
        for (ScheduledFuture<?> t : race.timers) t.cancel(false);
        races.remove(race.id, race);
        scoreOk(race.id, c.dialEp, System.currentTimeMillis() - c.dialT0);
        failStreak.remove(race.id);
        for (WebSocket w : race.socks) {
            if (w == ws) continue;
            try { w.close(4004, "race-loser"); } catch (Exception ignore) { }
        }
    }

    /** 一轮全灭：收摊 + 退避重试。 */
    private void endRace(Race race) {
        races.remove(race.id, race);
        if (race.deadline != null) race.deadline.cancel(false);
        for (ScheduledFuture<?> t : race.timers) t.cancel(false);
        for (WebSocket w : race.socks) { try { w.close(4004, "race-lost"); } catch (Exception ignore) { } }
        if (!peers.containsKey(race.id)) scheduleRetry(race.id);
    }

    /** 掉线滞后：宽限期内重连成功就不报离线（消除圆点闪灰）。 */
    private void offlineLater(String id) {
        if (offTimers.containsKey(id)) return;
        ScheduledFuture<?> f = scheduler.schedule(() -> {
            offTimers.remove(id);
            if (!peers.containsKey(id)) {
                try { listener.onPeerOffline(id); } catch (Throwable ignore) { }
            }
        }, OFFLINE_GRACE_MS, TimeUnit.MILLISECONDS);
        offTimers.put(id, f);
    }

    /** 消息去重：断线补发 / ack 丢失会带来同 id 重复帧。 */
    private boolean dupSeen(String id, String msgId) {
        java.util.Set<String> s = seen.computeIfAbsent(id, k -> java.util.Collections.newSetFromMap(new ConcurrentHashMap<>()));
        if (!s.add(msgId)) return true;
        if (s.size() > DEDUPE_MAX) {
            java.util.Iterator<String> it = s.iterator();
            if (it.hasNext()) { it.next(); it.remove(); }
        }
        return false;
    }

    private static String join(List<String> l) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < l.size(); i++) { if (i > 0) sb.append(" / "); sb.append(l.get(i)); }
        return sb.toString();
    }

    private void scheduleRetry(String accountId) {
        if (stopped || retries.containsKey(accountId)) return;
        int n = Math.min(4, failStreak.getOrDefault(accountId, 0));
        failStreak.put(accountId, n + 1);
        long wait = new long[]{1500, 3000, 6000, 12000, 20000}[n];
        ScheduledFuture<?> f = scheduler.schedule(() -> {
            retries.remove(accountId);
            if (!peers.containsKey(accountId)) dial(accountId);
        }, wait, TimeUnit.MILLISECONDS);
        retries.put(accountId, f);
    }

    // ---------- ack 兜底 ----------
    private void awaitAck(WebSocket ws, JSONObject envelope) {
        Conn c = conns.get(ws);
        if (c != null) {
            synchronized (c.pendingAck) { c.pendingAck.add(envelope); }
        }
        scheduler.schedule(() -> {
            // 10 秒没 ack 也排队（防半开连接）
            List<JSONObject> q = outboxOf(envelope.optString("to", ""));
            synchronized (q) {
                boolean stillQueued = q.stream().anyMatch(e -> e.optString("id", "").equals(envelope.optString("id", "")));
                if (stillQueued) return;
            }
            if (c != null) {
                synchronized (c.pendingAck) {
                    boolean had = c.pendingAck.removeIf(e -> e.optString("id", "").equals(envelope.optString("id", "")));
                    if (had && !ws.isOpen()) {
                        synchronized (q) { q.add(envelope); }
                        scheduleRetry(envelope.optString("to", ""));
                    }
                }
            }
        }, 10, TimeUnit.SECONDS);
    }

    private void flushOutbox(String accountId) {
        WebSocket ws = peers.get(accountId);
        List<JSONObject> q = outboxOf(accountId);
        if (ws == null || !ws.isOpen() || q.isEmpty()) return;
        List<JSONObject> batch;
        synchronized (q) {
            batch = new ArrayList<>(q);
            q.clear();
        }
        Conn c = conns.get(ws);
        if (c != null) {
            synchronized (c.pendingAck) { c.pendingAck.addAll(batch); }
        }
        for (JSONObject e : batch) ws.send(e.toString());
    }
}
