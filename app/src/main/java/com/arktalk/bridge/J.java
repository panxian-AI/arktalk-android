// 免受检 JSONException 的 JSONObject。
// Android 框架版 org.json 的 put() 声明 throws JSONException，写起来到处 try/catch；
// 这里用子类吞掉（put 传参合法时不会抛，属纯样板消除）。
package com.arktalk.bridge;

import org.json.JSONObject;

public class J extends JSONObject {
    @Override public J put(String name, Object value) { try { super.put(name, value); } catch (Exception e) { throw new RuntimeException(e); } return this; }
    @Override public J put(String name, boolean value) { try { super.put(name, value); } catch (Exception e) { throw new RuntimeException(e); } return this; }
    @Override public J put(String name, double value) { try { super.put(name, value); } catch (Exception e) { throw new RuntimeException(e); } return this; }
    @Override public J put(String name, int value) { try { super.put(name, value); } catch (Exception e) { throw new RuntimeException(e); } return this; }
    @Override public J put(String name, long value) { try { super.put(name, value); } catch (Exception e) { throw new RuntimeException(e); } return this; }
}
