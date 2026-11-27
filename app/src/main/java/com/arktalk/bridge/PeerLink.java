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
        final List<JSONObject> pendingAck = new ArrayList<>();
    }

    private static final int PROTO = 1;
    private final String selfId;
    private final int port;
    private final Listener listener;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private final Map<String, WebSocket> peers = new ConcurrentHashMap<>();
    private final Map<WebSocket, Conn> conns = new ConcurrentHashMap<>();
    private final Map<String, List<String>> endpoints = new ConcurrentHashMap<>(); // 账号 -> 地址列表（可多个轮换）
    private final Map<String, Integer> epIdx = new ConcurrentHashMap<>();          // 账号 -> 上次拨号下标
    private final Map<String, ScheduledFuture<?>> retries = new ConcurrentHashMap<>();
    private volatile WsServer server;
    private volatile boolean stopped = false;

    public PeerLink(String selfId, int port, Listener listener) {
        this.selfId = selfId;
        this.port = port;
        this.listener = listener;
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
        scheduler.shutdownNow();
        for (ScheduledFuture<?> f : retries.values()) f.cancel(false);
        retries.clear();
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

    public boolean isOnline(String accountId) {
        WebSocket ws = peers.get(String.valueOf(accountId));
        return ws != null && ws.isOpen();
    }

    /** 在线账号 -> true/false 的映射（供界面设备在线状态）。 */
    public JSONObject onlineMap() {
        J m = new J();
        for (Map.Entry<String, WebSocket> e : peers.entrySet()) m.put(e.getKey(), e.getValue().isOpen());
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
        @Override public void onClose(WebSocket ws, int code, String reason, boolean remote) { closed(ws); }
        @Override public void onMessage(WebSocket ws, String message) { handle(ws, message); }
        @Override public void onError(WebSocket ws, Exception ex) { /* close 会跟着来 */ }
        @Override public void onStart() { }
    }

    private void setup(WebSocket ws, String side) {
        Conn c = new Conn();
        c.side = side;
        conns.put(ws, c);
    }

    private void handle(WebSocket ws, String raw) {
        JSONObject f;
        try { f = new JSONObject(raw); } catch (Exception e) { return; }
        if (f.optInt("v", 0) != PROTO) return;
        Conn c = conns.get(ws);
        if (c == null) return;
        String type = f.optString("type", "");
        switch (type) {
            case "hello": {
                String peerId = String.valueOf(f.optString("accountId", ""));
                if (peerId.isEmpty() || peerId.equals(selfId)) { ws.close(4002, "bad hello"); return; }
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
                J hello = new J();
                hello.put("v", PROTO).put("type", "hello").put("accountId", selfId);
                ws.send(hello.toString());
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
        String a = newConn.side.equals("outbound") ? selfId : peerId;
        Conn oldConn = conns.get(oldWs);
        String b = oldConn != null && oldConn.side.equals("outbound") ? selfId : peerId;
        if (!a.equals(b)) return a.compareTo(b) < 0 ? newWs : oldWs;
        return oldWs; // 同向重复：保留旧连接
    }

    private void closed(WebSocket ws) {
        Conn c = conns.remove(ws);
        if (c == null) return;
        if (c.peerId == null) {
            // 拨号失败（没收到 hello 就断了）：必须安排重试，否则一次失败就永远显示离线
            if (c.dialTarget != null && !stopped && !peers.containsKey(c.dialTarget)) {
                scheduleRetry(c.dialTarget);
            }
            return;
        }
        String id = c.peerId;
        WebSocket cur = peers.get(id);
        if (cur == ws) {
            peers.remove(id);
            listener.onPeerOffline(id);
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

    // ---------- 出站客户端 ----------
    private void dial(String accountId) {
        List<String> list = endpoints.get(accountId);
        if (list == null || list.isEmpty() || stopped) return;
        // 多地址轮换：每次拨号用下一个地址（网络环境变化时自动适应）
        int idx;
        String ep;
        synchronized (list) {
            idx = (epIdx.containsKey(accountId) ? epIdx.get(accountId) : 0) % list.size();
            epIdx.put(accountId, idx + 1);
            ep = list.get(idx);
        }
        listener.log("拨号 " + accountId + " → " + ep + "（地址 " + (idx + 1) + "/" + list.size() + "）", "info");
        URI uri;
        try { uri = URI.create("ws://" + ep); } catch (Exception e) { return; }
        WebSocketClient client = new WebSocketClient(uri) {
            @Override public void onOpen(ServerHandshake h) {
                J hello = new J();
                hello.put("v", PROTO).put("type", "hello").put("accountId", selfId);
                send(hello.toString());
            }
            @Override public void onMessage(String message) { handle(this, message); }
            @Override public void onClose(int code, String reason, boolean remote) { closed(this); }
            @Override public void onError(Exception ex) {
                listener.log("连接 " + ep + " 失败：" + ex.getMessage() + "（将轮换地址重试）", "warn");
            }
        };
        setup(client, "outbound");
        Conn dc = conns.get(client);
        if (dc != null) dc.dialTarget = accountId;
        client.connect();
    }

    private void scheduleRetry(String accountId) {
        if (stopped || retries.containsKey(accountId)) return;
        ScheduledFuture<?> f = scheduler.schedule(() -> {
            retries.remove(accountId);
            if (!peers.containsKey(accountId)) dial(accountId);
        }, 5, TimeUnit.SECONDS);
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
