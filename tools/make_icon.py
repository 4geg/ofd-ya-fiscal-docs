import sys
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "assets" / "app.ico"
OUT.parent.mkdir(parents=True, exist_ok=True)

size = 256
img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
d = ImageDraw.Draw(img)
d.rounded_rectangle((14, 14, 242, 242), radius=70, fill=(43, 45, 66, 255))
d.rounded_rectangle((14, 14, 242, 242), radius=70, outline=(217, 4, 41, 255), width=9)
try:
    font = ImageFont.truetype(str(ROOT / "assets/static/fonts/NotoSans-Variable.ttf"), 172)
except Exception:
    font = ImageFont.load_default()
text = "Я"
bbox = d.textbbox((0, 0), text, font=font)
tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
d.text(((size - tw) / 2, (size - th) / 2 - bbox[1]), text, font=font, fill=(237, 242, 244, 255))
if len(sys.argv) > 1:
    source = Image.open(sys.argv[1]).convert("RGBA")
    source.thumbnail((1024, 1024), Image.Resampling.LANCZOS)
    img = Image.new("RGBA", (1024, 1024), (0, 0, 0, 0))
    img.alpha_composite(source, ((1024 - source.width) // 2, (1024 - source.height) // 2))
img.save(OUT, sizes=[(16,16),(24,24),(32,32),(48,48),(64,64),(128,128),(256,256)])
favicon = ROOT / "assets/static/icons/favicon.ico"
favicon.parent.mkdir(parents=True, exist_ok=True)
favicon.write_bytes(OUT.read_bytes())
(ROOT / "app.ico").write_bytes(OUT.read_bytes())
print(OUT)
print(favicon)
