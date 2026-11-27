package com.arktalk.bridge;

import org.json.JSONObject;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.zip.*;

/**
 * ArkTalk 备份格式（与 PC 端 src/backup.js 完全互通）。
 * 标准 ZIP，包内：manifest.json / data/*.json / messages/<chatKey>.jsonl / files/<id>。
 * format='arktalk-backup'，schema 整数版本号；导入端遇到更高 schema 只警告、仍导入已知字段。
 */
public final class Backup {
    public static final String FORMAT = "arktalk-backup";
    public static final int SCHEMA = 1;

    private Backup() {}

    /** 一个待写入 zip 的条目 */
    public static final class Entry {
        public final String name;
        public final byte[] data;
        public Entry(String name, byte[] data) { this.name = name; this.data = data; }
        public Entry(String name, String text) { this(name, text.getBytes(StandardCharsets.UTF_8)); }
    }

    /** 写 zip（DEFLATED） */
    public static byte[] buildZip(List<Entry> entries) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        ZipOutputStream zos = new ZipOutputStream(bos);
        zos.setLevel(6);
        for (Entry e : entries) {
            ZipEntry ze = new ZipEntry(e.name);
            ze.setMethod(ZipEntry.DEFLATED);
            zos.putNextEntry(ze);
            zos.write(e.data);
            zos.closeEntry();
        }
        zos.finish(); zos.flush(); zos.close();
        return bos.toByteArray();
    }

    /** 读 zip → Map<name, byte[]> */
    public static Map<String, byte[]> parseZip(byte[] bytes) throws IOException {
        Map<String, byte[]> out = new LinkedHashMap<>();
        ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(bytes));
        ZipEntry ze;
        byte[] buf = new byte[16384];
        while ((ze = zis.getNextEntry()) != null) {
            if (ze.isDirectory()) { zis.closeEntry(); continue; }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            int n;
            while ((n = zis.read(buf)) > 0) bos.write(buf, 0, n);
            out.put(ze.getName(), bos.toByteArray());
            zis.closeEntry();
        }
        zis.close();
        return out;
    }

    public static JSONObject json(Map<String, byte[]> map, String name, JSONObject fallback) {
        try {
            byte[] b = map.get(name);
            if (b == null) return fallback;
            return new JSONObject(new String(b, StandardCharsets.UTF_8));
        } catch (Exception e) { return fallback; }
    }

    public static JSONObject makeManifest(String source, String appVersion, JSONObject counts) {
        return new J()
                .put("format", FORMAT)
                .put("schema", SCHEMA)
                .put("createdAt", new java.text.SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", java.util.Locale.US).format(new Date()))
                .put("source", source)
                .put("appVersion", appVersion == null ? "" : appVersion)
                .put("counts", counts == null ? new JSONObject() : counts)
                .put("_note", "ArkTalk 备份包。未知字段请忽略；schema 更高时尽力导入已知字段。");
    }

    /** 校验 manifest，返回 warn（可能为 null），不合规抛异常。 */
    public static String checkManifest(JSONObject m) throws Exception {
        if (m == null) throw new Exception("备份包缺少 manifest.json");
        if (!FORMAT.equals(m.optString("format", ""))) throw new Exception("不是 ArkTalk 备份包（格式标识不匹配）");
        int schema = m.optInt("schema", 0);
        if (schema < 1) throw new Exception("备份包 schema 版本号无效");
        return schema > SCHEMA ? "备份来自更新版本（schema " + schema + " > " + SCHEMA + "），将尽力导入已知数据" : null;
    }
}
