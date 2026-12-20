# /// script
# requires-python = ">=3.11"
# ///
"""检查前端 index.html 引用的静态资源是否都存在。"""

import re
import pathlib

html = (pathlib.Path(__file__).resolve().parents[1] / "frontend" / "index.html").read_text(encoding="utf-8")
base = pathlib.Path(__file__).resolve().parents[1] / "frontend"
missing = []
for m in re.findall(r'(?:src|href)="([^"]+)"', html):
    if m.startswith(("http", "//", "data:")):
        continue
    p = base / m.lstrip("/")
    print(("OK   " if p.exists() else "MISS ") + m)
    if not p.exists():
        missing.append(m)
print("ALL OK" if not missing else f"MISSING: {missing}")
