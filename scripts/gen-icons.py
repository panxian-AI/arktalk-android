# -*- coding: utf-8 -*-
"""生成 ArkTalk 安卓图标：透明底（JPG 黑底抠除）+ 多密度 mipmap + adaptive icon。

抠图策略：只把「与画布边缘连通」的近黑区域变透明（BFS 泛洪），
角色头发/衣服内部的深色不连通于边缘，保持不透明，避免抠穿。
"""
from collections import deque
import os

import numpy as np
from PIL import Image, ImageFilter

SRC = r"E:\2026-11-26-20-49-26\snow-chat\assets\icon-original.jpg"
RES = r"E:\2026-11-26-20-49-26\arktalk-android\app\src\main\res"
CACHE = r"E:\2026-11-26-20-49-26\arktalk-android\scripts\.icon-transparent.png"

src = Image.open(SRC).convert("RGB")
if src.width != src.height:
    side = min(src.width, src.height)
    src = src.crop(((src.width - side) // 2, (src.height - side) // 2,
                    (src.width + side) // 2, (src.height + side) // 2))

arr = np.asarray(src).astype(np.int16)
h, w = arr.shape[:2]

# 背景参考色：四边像素的中位数（应为近黑）
border = np.concatenate([arr[0, :, :], arr[-1, :, :], arr[:, 0, :], arr[:, -1, :]])
bg = np.median(border, axis=0)

# 与背景色的距离 → 候选背景像素
dist = np.sqrt(((arr - bg) ** 2).sum(axis=2))
candidate = dist < 46          # 容差：既能吃掉 JPEG 噪点，又不碰深蓝头发

# 从四条边的候选像素开始 BFS，只标记与边缘连通的背景
visited = np.zeros((h, w), dtype=bool)
q = deque()
for x in range(w):
    for y in (0, h - 1):
        if candidate[y, x] and not visited[y, x]:
            visited[y, x] = True
            q.append((y, x))
for y in range(h):
    for x in (0, w - 1):
        if candidate[y, x] and not visited[y, x]:
            visited[y, x] = True
            q.append((y, x))
while q:
    y, x = q.popleft()
    for dy, dx in ((1, 0), (-1, 0), (0, 1), (0, -1)):
        ny, nx = y + dy, x + dx
        if 0 <= ny < h and 0 <= nx < w and candidate[ny, nx] and not visited[ny, nx]:
            visited[ny, nx] = True
            q.append((ny, nx))

alpha = np.where(visited, 0, 255).astype(np.uint8)
rgba = np.dstack([np.asarray(src).astype(np.uint8), alpha])
img = Image.fromarray(rgba, "RGBA")

# 边缘羽化：只轻微模糊 alpha，消除锯齿但不糊内容
a = img.getchannel("A").filter(ImageFilter.GaussianBlur(0.6))
img.putalpha(a)
img.save(CACHE)
print("抠图完成：透明像素占比 %.1f%%" % (100.0 * visited.sum() / (h * w)))

DENSITIES = {"mdpi": 1, "hdpi": 1.5, "xhdpi": 2, "xxhdpi": 3, "xxxhdpi": 4}


def fit(size):
    return img.resize((size, size), Image.LANCZOS)


# 1) legacy 启动器图标（透明底，整图缩放）
for d, k in DENSITIES.items():
    out_dir = os.path.join(RES, f"mipmap-{d}")
    os.makedirs(out_dir, exist_ok=True)
    px = round(48 * k)
    fit(px).save(os.path.join(out_dir, "ic_launcher.png"))
    fit(px).save(os.path.join(out_dir, "ic_launcher_round.png"))

# 2) adaptive foreground：108dp 画布，内容缩到 72dp 安全区居中，四周透明
for d, k in DENSITIES.items():
    canvas_px = round(108 * k)
    content_px = round(108 * k * 72 / 108)
    fg = Image.new("RGBA", (canvas_px, canvas_px), (0, 0, 0, 0))
    off = (canvas_px - content_px) // 2
    fg.paste(fit(content_px), (off, off))
    fg.save(os.path.join(RES, f"mipmap-{d}", "ic_launcher_foreground.png"))

# 3) adaptive icon XML（透明背景）
anydpi = os.path.join(RES, "mipmap-anydpi-v26")
os.makedirs(anydpi, exist_ok=True)
tpl = """<?xml version="1.0" encoding="utf-8"?>
<adaptive-icon xmlns:android="http://schemas.android.com/apk/res/android">
    <background android:drawable="@color/ic_launcher_background"/>
    <foreground android:drawable="@mipmap/ic_launcher_foreground"/>
</adaptive-icon>
"""
for name in ("ic_launcher.xml", "ic_launcher_round.xml"):
    with open(os.path.join(anydpi, name), "w", encoding="utf-8") as f:
        f.write(tpl)

# 4) 背景色：全透明
values = os.path.join(RES, "values")
os.makedirs(values, exist_ok=True)
with open(os.path.join(values, "ic_launcher_background.xml"), "w", encoding="utf-8") as f:
    f.write('<?xml version="1.0" encoding="utf-8"?>\n<resources>\n'
            '    <color name="ic_launcher_background">#00000000</color>\n</resources>\n')

old = os.path.join(RES, "drawable-nodpi", "ic_launcher.png")
if os.path.exists(old):
    os.remove(old)

print("ICONS-OK（透明底）")
