// 本机消息存储（Java 版，与桌面端 src/store.js 同格式）：
// 每个会话一个 JSONL 文件（data/messages/<chatKey>.jsonl），追加写，按 message_id 去重。
// chatKey 约定：私聊 p<uin>，群聊 g<群号> —— 与桌面端完全一致，数据可互拷。
package com.arktalk.bridge;

import org.json.JSONArray;
import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class LocalStore {
    public final File msgDir;

    private final Map<String, Set<String>> ids = new HashMap<>();
    private final Map<String, FileOutputStream> fds = new HashMap<>();

    public LocalStore(File dataDir) {
        this.msgDir = new File(dataDir, "messages");
        //noinspection ResultOfMethodCallIgnored
        msgDir.mkdirs();
    }

    private File file(String chatKey) {
        if (!chatKey.matches("^[pg][0-9]+$")) throw new IllegalArgumentException("非法 chatKey：" + chatKey);
        return new File(msgDir, chatKey + ".jsonl");
    }

    private Set<String> idsOf(String chatKey) {
        Set<String> s = ids.get(chatKey);
        if (s == null) {
            s = new HashSet<>();
            File f = file(chatKey);
            if (f.exists()) {
                try (BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = r.readLine()) != null) {
                        line = line.trim();
                        if (line.isEmpty()) continue;
                        try {
                            JSONObject j = new JSONObject(line);
                            if (j.has("message_id")) s.add(String.valueOf(j.get("message_id")));
                        } catch (Exception ignore) { }
                    }
                } catch (Exception ignore) { }
            }
            ids.put(chatKey, s);
        }
        return s;
    }

    /** 追加一条记录；同一 chatKey 内 message_id 重复则跳过，返回是否真的写入。 */
    public synchronized boolean append(String chatKey, JSONObject record) {
        Set<String> s = idsOf(chatKey);
        if (record.has("message_id")) {
            String k = String.valueOf(record.opt("message_id"));
            if (s.contains(k)) return false;
            s.add(k);
        }
        try {
            FileOutputStream out = fds.get(chatKey);
            if (out == null) {
                out = new FileOutputStream(file(chatKey), true);
                fds.put(chatKey, out);
            }
            out.write((record.toString() + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    public synchronized void close() {
        for (FileOutputStream o : fds.values()) {
            try { o.close(); } catch (Exception ignore) { }
        }
        fds.clear();
    }

    /** 读某会话最近 limit 条（时间正序）。 */
    public JSONArray read(String chatKey, int limit) {
        File f = file(chatKey);
        if (!f.exists()) return new JSONArray();
        List<String> lines = new ArrayList<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) lines.add(line);
        } catch (Exception e) {
            return new JSONArray();
        }
        JSONArray out = new JSONArray();
        for (int i = lines.size() - 1; i >= 0 && out.length() < limit; i--) {
            String s = lines.get(i).trim();
            if (s.isEmpty()) continue;
            try { out.put(new JSONObject(s)); } catch (Exception ignore) { }
        }
        // 反转成正序
        JSONArray ordered = new JSONArray();
        for (int i = out.length() - 1; i >= 0; i--) {
            try { ordered.put(out.get(i)); } catch (Exception ignore) { }
        }
        return ordered;
    }

    public static class ChatSummary {
        public String chatKey;
        public long lastTime;
        public JSONObject lastRecord;
    }

    /** 扫全部会话，按最后时间倒序。 */
    public List<ChatSummary> listChats() {
        List<ChatSummary> out = new ArrayList<>();
        File[] files = msgDir.listFiles();
        if (files == null) return out;
        for (File f : files) {
            if (!f.getName().endsWith(".jsonl")) continue;
            ChatSummary s = new ChatSummary();
            s.chatKey = f.getName().substring(0, f.getName().length() - ".jsonl".length());
            s.lastRecord = lastRecord(f);
            s.lastTime = s.lastRecord == null ? 0 : s.lastRecord.optLong("time", 0);
            out.add(s);
        }
        out.sort((a, b) -> Long.compare(b.lastTime, a.lastTime));
        return out;
    }

    private JSONObject lastRecord(File f) {
        try (BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
            String line, last = null;
            while ((line = r.readLine()) != null) if (!line.trim().isEmpty()) last = line;
            return last == null ? null : new JSONObject(last);
        } catch (Exception e) {
            return null;
        }
    }

    /** 按 message_id 找某会话里的记录（撤回等场景用）。找不到返回 null。 */
    public JSONObject findById(String chatKey, String messageId) {
        if (messageId == null || messageId.isEmpty()) return null;
        JSONArray all = read(chatKey, Integer.MAX_VALUE);
        for (int i = 0; i < all.length(); i++) {
            JSONObject r = all.optJSONObject(i);
            if (r != null && messageId.equals(r.optString("message_id", ""))) return r;
        }
        return null;
    }

    /**
     * 本机物理删除消息（仅删本机记录，不影响对方设备）。与桌面端 store.js deleteMessages 同语义。
     * @param messageId 非空时只删这一条（优先）
     * @param sent      删本机发出的（self_sent=true）
     * @param received  删收到的（self_sent=false）
     * @return 实际删除条数
     */
    public synchronized int deleteMessages(String chatKey, String messageId, boolean sent, boolean received) {
        File f = file(chatKey);
        if (!f.exists()) return 0;
        List<String> lines = new ArrayList<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) lines.add(line);
        } catch (Exception e) {
            return 0;
        }
        boolean byId = messageId != null && !messageId.isEmpty();
        List<String> kept = new ArrayList<>();
        int deleted = 0;
        for (String s : lines) {
            if (s.trim().isEmpty()) continue;
            JSONObject rec;
            try { rec = new JSONObject(s); } catch (Exception e) { kept.add(s); continue; }
            boolean hit = false;
            if (byId) {
                hit = messageId.equals(rec.optString("message_id", ""));
            } else if (sent || received) {
                boolean mine = rec.optBoolean("self_sent", false);
                hit = (mine && sent) || (!mine && received);
            }
            if (hit) { deleted++; continue; }
            kept.add(s);
        }
        if (deleted == 0) return 0;
        // 关闭追加句柄（文件即将被整文件重写，旧 fd 指向旧 inode，必须丢弃）
        FileOutputStream fd = fds.remove(chatKey);
        if (fd != null) { try { fd.close(); } catch (Exception ignore) { } }
        // 全文件重写（临时文件 + rename）
        try {
            File tmp = new File(f.getAbsolutePath() + ".tmp");
            try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(tmp, false), StandardCharsets.UTF_8))) {
                for (String s : kept) { w.write(s); w.newLine(); }
            }
            if (!tmp.renameTo(f)) {
                // rename 失败时退回直接覆盖（Windows/部分文件系统 rename 到已存在文件会失败）
                try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(f, false), StandardCharsets.UTF_8))) {
                    for (String s : kept) { w.write(s); w.newLine(); }
                }
                //noinspection ResultOfMethodCallIgnored
                tmp.delete();
            }
        } catch (Exception e) {
            return 0;
        }
        // 重建去重集合：被删的 id 要移除，否则重新收到同 id 消息会被当成重复吞掉
        Set<String> newIds = new HashSet<>();
        for (String s : kept) {
            try {
                JSONObject j = new JSONObject(s);
                if (j.has("message_id")) newIds.add(String.valueOf(j.get("message_id")));
            } catch (Exception ignore) { }
        }
        ids.put(chatKey, newIds);
        return deleted;
    }
}
