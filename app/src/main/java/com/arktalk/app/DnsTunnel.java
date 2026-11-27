// ArkTalk DNS 修复隧道：接管穿透程序发出的 UDP/53 查询，改用本机运营商 DNS 解析。
//
// 为什么需要它：内置穿透程序（openp2p，Go 静态编译）在安卓上读不到系统 DNS 配置，
// 系统解析必然失败，随后退到内置的境外 DNS（8.8.8.8）。部分运营商（如广电物联网卡）
// 直接丢弃境外 UDP/53，进程就永远停在「等待登录…」。
//
// 做法：起一个只声明了 14 个公共 DNS 地址 /32 路由的 VpnService（不接管其余任何流量），
// 把这些查询转发给运营商下发的 DNS；同时本地缓存的 api.openp2p.cn 解析结果可直接回答，
// 即使上游全挂也会立刻回 SERVFAIL，绝不让对端无限期挂住。
package com.arktalk.app;

import android.content.Context;
import android.content.Intent;
import android.net.ConnectivityManager;
import android.net.LinkProperties;
import android.net.Network;
import android.net.NetworkCapabilities;
import android.net.VpnService;
import android.os.ParcelFileDescriptor;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class DnsTunnel extends VpnService {
    public static volatile boolean running = false;
    public static volatile String lastErr = "";
    public static volatile String upstream = "";
    public static volatile long intercepted = 0;
    public static volatile long answered = 0;

    /** 穿透服务器域名：优先用本地解析结果直接回答，绕开境外 DNS。 */
    private static final String SEED_NAME = "api.openp2p.cn";

    /** 需要接管的公共 DNS 地址（境外为主，顺带覆盖常见的国内公共 DNS）。 */
    private static final String[] TARGETS = {
            "8.8.8.8", "8.8.4.4", "1.1.1.1", "1.0.0.1",
            "9.9.9.9", "149.112.112.112", "208.67.222.222", "208.67.220.220",
            "223.5.5.5", "223.6.6.6", "119.29.29.29", "114.114.114.114",
            "180.76.76.76", "101.226.4.6"
    };

    private static final String TUN_ADDR = "10.66.66.1";

    private ParcelFileDescriptor tun;
    private volatile boolean stop;
    private ExecutorService pool;
    private FileOutputStream tunOut;
    private final Map<String, List<String>> overrides = new ConcurrentHashMap<>();
    private final Object writeLock = new Object();

    /** 是否已有别的 VPN 在运行（有的话不要抢它的隧道）。 */
    public static boolean otherVpnActive(Context ctx) {
        try {
            ConnectivityManager cm = (ConnectivityManager) ctx.getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return false;
            for (Network n : cm.getAllNetworks()) {
                NetworkCapabilities c = cm.getNetworkCapabilities(n);
                if (c != null && c.hasTransport(NetworkCapabilities.TRANSPORT_VPN)) return true;
            }
        } catch (Throwable ignore) { }
        return false;
    }

    /** 已授权且无冲突 VPN 时自动拉起（授权过一次之后就不需要再点）。 */
    public static void ensureStarted(Context ctx) {
        if (running) return;
        try {
            if (VpnService.prepare(ctx) != null) return;   // 还没授权，等用户点
            if (otherVpnActive(ctx)) return;
            ctx.startService(new Intent(ctx, DnsTunnel.class));
        } catch (Throwable ignore) { }
    }

    @Override public int onStartCommand(Intent intent, int flags, int startId) {
        start();
        return START_STICKY;
    }

    private synchronized void start() {
        if (running) return;
        try {
            Builder b = new Builder();
            b.setSession("ArkTalk DNS 修复");
            b.addAddress(TUN_ADDR, 32);
            for (String ip : TARGETS) b.addRoute(ip, 32);
            b.setMtu(1500);
            b.setBlocking(true);
            tun = b.establish();
            if (tun == null) {
                lastErr = "系统未授权 VPN（DNS 修复未启用）";
                return;
            }
            tunOut = new FileOutputStream(tun.getFileDescriptor());
            intercepted = 0;
            answered = 0;
            lastErr = "";
            stop = false;
            pool = Executors.newFixedThreadPool(4);
            running = true;
            seed();
            final ParcelFileDescriptor fd = tun;
            new Thread(() -> loop(fd), "arktalk-dns-tun").start();
        } catch (Throwable e) {
            running = false;
            lastErr = "隧道启动失败：" + e.getMessage();
        }
    }

    @Override public void onRevoke() {
        lastErr = "VPN 授权被系统或其它 VPN 收回";
        shutdown();
    }

    @Override public void onDestroy() {
        shutdown();
        super.onDestroy();
    }

    private synchronized void shutdown() {
        stop = true;
        running = false;
        try { if (tun != null) tun.close(); } catch (Throwable ignore) { }
        tun = null;
        try { if (pool != null) pool.shutdownNow(); } catch (Throwable ignore) { }
        pool = null;
    }

    /** 用安卓自己的 DNS 预解析穿透服务器域名，结果作为本地答案缓存。 */
    private void seed() {
        new Thread(() -> {
            try {
                List<String> v4 = new ArrayList<>();
                for (InetAddress a : InetAddress.getAllByName(SEED_NAME)) {
                    if (a.getAddress().length == 4) v4.add(a.getHostAddress());
                }
                if (!v4.isEmpty()) overrides.put(SEED_NAME, v4);
            } catch (Throwable ignore) { }
        }, "arktalk-dns-seed").start();
    }

    private void loop(ParcelFileDescriptor fd) {
        try {
            FileInputStream in = new FileInputStream(fd.getFileDescriptor());
            byte[] buf = new byte[32767];
            while (!stop) {
                int len;
                try {
                    len = in.read(buf);
                } catch (Throwable e) {
                    break;
                }
                if (len <= 0) {
                    if (stop) break;
                    continue;
                }
                try {
                    handle(buf, len);
                } catch (Throwable ignore) { }
            }
        } catch (Throwable e) {
            if (!stop) lastErr = "隧道读取失败：" + e.getMessage();
        }
        running = false;
    }

    /** 拆 IPv4/UDP 头，只处理目的端口 53 的查询。 */
    private void handle(byte[] p, int len) {
        if (len < 28) return;
        if (((p[0] >> 4) & 0xf) != 4) return;
        int ihl = (p[0] & 0xf) * 4;
        if (ihl < 20 || len < ihl + 8) return;
        if (p[9] != 17) return;                                  // 非 UDP
        int udpLen = ((p[ihl + 4] & 0xff) << 8) | (p[ihl + 5] & 0xff);
        if (udpLen < 12 || len < ihl + udpLen) return;
        int sport = ((p[ihl] & 0xff) << 8) | (p[ihl + 1] & 0xff);
        int dport = ((p[ihl + 2] & 0xff) << 8) | (p[ihl + 3] & 0xff);
        if (dport != 53) return;
        byte[] query = Arrays.copyOfRange(p, ihl + 8, ihl + udpLen);
        byte[] clientIp = new byte[]{p[12], p[13], p[14], p[15]};
        byte[] serverIp = new byte[]{p[16], p[17], p[18], p[19]};
        intercepted++;
        ExecutorService ex = pool;
        if (ex == null) return;
        ex.execute(() -> {
            byte[] resp = null;
            String name = qname(query);
            if (name != null) {
                List<String> cached = overrides.get(name);
                if (cached != null && !cached.isEmpty()) resp = buildA(query, cached);
            }
            if (resp == null) resp = forward(query);
            if (resp == null) resp = servfail(query);
            if (resp != null) writeBack(resp, clientIp, serverIp, sport, dport);
        });
    }

    /** 从查询报文里取域名（小写、去尾点）。 */
    private String qname(byte[] q) {
        if (q.length < 13) return null;
        StringBuilder sb = new StringBuilder();
        int i = 12;
        while (i < q.length) {
            int l = q[i] & 0xff;
            if (l == 0) return sb.toString().toLowerCase();
            if ((l & 0xc0) != 0) return sb.length() > 0 ? sb.toString().toLowerCase() : null;
            if (i + 1 + l > q.length) return null;
            if (sb.length() > 0) sb.append('.');
            sb.append(new String(q, i + 1, l, StandardCharsets.US_ASCII));
            i += 1 + l;
        }
        return null;
    }

    /** 运营商 DNS 列表（IPv4），末尾追加国内公共 DNS 兜底。 */
    private List<String> upstreamList() {
        Set<String> out = new LinkedHashSet<>();
        try {
            ConnectivityManager cm = (ConnectivityManager) getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null) {
                for (Network n : cm.getAllNetworks()) {
                    LinkProperties lp = cm.getLinkProperties(n);
                    if (lp == null) continue;
                    for (InetAddress a : lp.getDnsServers()) {
                        if (a.getAddress().length == 4 && !a.getHostAddress().startsWith(TUN_ADDR.substring(0, TUN_ADDR.lastIndexOf('.')))) {
                            out.add(a.getHostAddress());
                        }
                    }
                }
            }
        } catch (Throwable ignore) { }
        out.add("223.5.5.5");
        out.add("119.29.29.29");
        out.add("114.114.114.114");
        return new ArrayList<>(out);
    }

    /** 真正把查询发给运营商 DNS；protect 过的 socket 不会被自己的隧道再抓一遍。 */
    private byte[] forward(byte[] query) {
        for (String srv : upstreamList()) {
            DatagramSocket s = null;
            try {
                s = new DatagramSocket();
                protect(s);
                s.setSoTimeout(1800);
                s.send(new DatagramPacket(query, query.length, InetAddress.getByName(srv), 53));
                byte[] buf = new byte[4096];
                DatagramPacket r = new DatagramPacket(buf, buf.length);
                s.receive(r);
                upstream = srv;
                answered++;
                return Arrays.copyOf(buf, r.getLength());
            } catch (Throwable ignore) {
                // 换下一个
            } finally {
                if (s != null) s.close();
            }
        }
        return null;
    }

    /** 上游全部失败时立刻回 SERVFAIL，避免客户端无限等待。 */
    private byte[] servfail(byte[] q) {
        if (q.length < 12) return null;
        byte[] r = Arrays.copyOf(q, q.length);
        r[2] = (byte) ((r[2] & 0x01) | 0x80);   // QR = 1，保留 RD
        r[3] = (byte) 0x02;                     // RA=0, RCODE=2 (SERVFAIL)
        return r;
    }

    /** 用本地缓存的 A 记录直接构造应答。 */
    private byte[] buildA(byte[] q, List<String> ips) {
        if (q.length < 12) return null;
        // 找到问题段结尾
        int i = 12;
        while (i < q.length && (q[i] & 0xff) != 0) {
            int l = q[i] & 0xff;
            if ((l & 0xc0) != 0) return null;
            i += 1 + l;
        }
        if (i + 5 > q.length) return null;
        int qEnd = i + 5;
        int n = Math.min(4, ips.size());
        byte[] r = new byte[qEnd + 16 * n];
        System.arraycopy(q, 0, r, 0, qEnd);
        r[2] = (byte) ((r[2] & 0x01) | 0x80);   // QR=1, RD 保留
        r[3] = (byte) 0x80;                     // RA=1, RCODE=0
        r[6] = 0; r[7] = (byte) n;              // ANCOUNT
        r[8] = 0; r[9] = 0;                     // NSCOUNT
        r[10] = 0; r[11] = 0;                   // ARCOUNT
        int off = qEnd;
        for (int k = 0; k < n; k++) {
            String[] parts = ips.get(k).split("\\.");
            if (parts.length != 4) continue;
            r[off] = (byte) 0xc0; r[off + 1] = 0x0c;      // 指向问题里的域名
            r[off + 2] = 0; r[off + 3] = 1;               // TYPE = A
            r[off + 4] = 0; r[off + 5] = 1;               // CLASS = IN
            r[off + 6] = 0; r[off + 7] = 0; r[off + 8] = 0; r[off + 9] = 60; // TTL 60s
            r[off + 10] = 0; r[off + 11] = 4;             // RDLENGTH
            for (int j = 0; j < 4; j++) r[off + 12 + j] = (byte) Integer.parseInt(parts[j]);
            off += 16;
        }
        return r;
    }

    /** 组装回程 IPv4/UDP 报文写回隧道。 */
    private void writeBack(byte[] resp, byte[] clientIp, byte[] serverIp, int sport, int dport) {
        if (resp == null || tunOut == null) return;
        int total = 20 + 8 + resp.length;
        byte[] pkt = new byte[total];
        pkt[0] = 0x45;
        pkt[2] = (byte) (total >> 8);
        pkt[3] = (byte) total;
        pkt[6] = 0x40;                       // DF
        pkt[8] = 64;                         // TTL
        pkt[9] = 17;
        System.arraycopy(serverIp, 0, pkt, 12, 4);  // 源 = DNS 服务器
        System.arraycopy(clientIp, 0, pkt, 16, 4);  // 目的 = 客户端
        int sum = 0;
        for (int i = 0; i < 20; i += 2) sum += ((pkt[i] & 0xff) << 8) | (pkt[i + 1] & 0xff);
        while ((sum >> 16) != 0) sum = (sum & 0xffff) + (sum >> 16);
        sum = ~sum & 0xffff;
        pkt[10] = (byte) (sum >> 8);
        pkt[11] = (byte) sum;
        pkt[20] = (byte) (dport >> 8); pkt[21] = (byte) dport;  // 源端口 = 53
        pkt[22] = (byte) (sport >> 8); pkt[23] = (byte) sport;  // 目的端口 = 客户端
        int ulen = 8 + resp.length;
        pkt[24] = (byte) (ulen >> 8); pkt[25] = (byte) ulen;
        System.arraycopy(resp, 0, pkt, 28, resp.length);
        try {
            synchronized (writeLock) {
                tunOut.write(pkt);
                tunOut.flush();
            }
        } catch (Throwable ignore) { }
    }
}
