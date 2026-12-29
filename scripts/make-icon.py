# Generates assets/codebuddy-bridge.ico (multi-size) and assets/codebuddy-bridge.png.
# Design: glossy blue squircle, white arch bridge between two gradient nodes (cyan / violet),
# soft water waves and an AI sparkle accent.
# Requires Pillow + numpy. Usage: python scripts/make-icon.py
from __future__ import annotations

import math
from pathlib import Path

import numpy as np
from PIL import Image, ImageChops, ImageDraw, ImageFilter

S = 1024
ICO_SIZES = [16, 20, 24, 32, 40, 48, 64, 128, 256]


def linear_gradient(c1, c2, angle_deg: float) -> Image.Image:
    y, x = np.mgrid[0:S, 0:S].astype(np.float32)
    rad = math.radians(angle_deg)
    proj = x * math.sin(rad) + y * math.cos(rad)
    proj = (proj - proj.min()) / (proj.max() - proj.min())
    rgb = np.zeros((S, S, 3), dtype=np.float32)
    for i, (a, b) in enumerate(zip(c1, c2)):
        rgb[..., i] = a + (b - a) * proj
    return Image.fromarray(rgb.astype(np.uint8), "RGB").convert("RGBA")


def radial_glow(center, radius: float, color, alpha: float) -> Image.Image:
    y, x = np.mgrid[0:S, 0:S].astype(np.float32)
    d = np.sqrt((x - center[0]) ** 2 + (y - center[1]) ** 2) / radius
    a = np.clip(1.0 - d, 0.0, 1.0) ** 2 * alpha
    layer = np.zeros((S, S, 4), dtype=np.float32)
    layer[..., 0] = color[0]
    layer[..., 1] = color[1]
    layer[..., 2] = color[2]
    layer[..., 3] = a * 255
    return Image.fromarray(layer.astype(np.uint8), "RGBA")


def cubic(p0, p1, p2, p3, n: int = 160):
    pts = []
    for i in range(n + 1):
        t = i / n
        mt = 1 - t
        pts.append(
            (
                mt**3 * p0[0] + 3 * mt * mt * t * p1[0] + 3 * mt * t * t * p2[0] + t**3 * p3[0],
                mt**3 * p0[1] + 3 * mt * mt * t * p1[1] + 3 * mt * t * t * p2[1] + t**3 * p3[1],
            )
        )
    return pts


def curve_mask(pts, width: float) -> Image.Image:
    mask = Image.new("L", (S, S), 0)
    d = ImageDraw.Draw(mask)
    half = width / 2
    n = len(pts)
    left, right = [], []
    for i, (x, y) in enumerate(pts):
        if i == 0:
            tx, ty = pts[1][0] - x, pts[1][1] - y
        elif i == n - 1:
            tx, ty = x - pts[i - 1][0], y - pts[i - 1][1]
        else:
            tx, ty = pts[i + 1][0] - pts[i - 1][0], pts[i + 1][1] - pts[i - 1][1]
        ln = math.hypot(tx, ty) or 1
        nx, ny = -ty / ln, tx / ln
        left.append((x + nx * half, y + ny * half))
        right.append((x - nx * half, y - ny * half))
    d.polygon(left + right[::-1], fill=255)
    for x, y in (pts[0], pts[-1]):
        d.ellipse([x - half, y - half, x + half, y + half], fill=255)
    return mask


def star_mask(cx: float, cy: float, r: float, power: float = 2.6) -> Image.Image:
    mask = Image.new("L", (S, S), 0)
    pts = []
    for i in range(512):
        t = 2 * math.pi * i / 512
        ct, st = math.cos(t), math.sin(t)
        pts.append((cx + r * math.copysign(abs(ct) ** power, ct), cy + r * math.copysign(abs(st) ** power, st)))
    ImageDraw.Draw(mask).polygon(pts, fill=255)
    return mask


def drop_shadow(mask: Image.Image, color, offset_y: int, blur: float) -> Image.Image:
    layer = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    layer.paste(color, (0, offset_y), mask)
    return layer.filter(ImageFilter.GaussianBlur(blur))


def build_master() -> Image.Image:
    bg = linear_gradient((0x52, 0x8F, 0xFF), (0x2E, 0x3F, 0xD8), 135)
    bg = Image.alpha_composite(bg, radial_glow((300, 250), 650, (255, 255, 255), 0.24))
    bg = Image.alpha_composite(bg, radial_glow((770, 880), 640, (20, 18, 80), 0.32))
    bg = Image.alpha_composite(bg, radial_glow((760, 330), 420, (120, 220, 255), 0.16))
    squircle = Image.new("L", (S, S), 0)
    ImageDraw.Draw(squircle).rounded_rectangle((28, 28, S - 28, S - 28), radius=216, fill=255)
    canvas = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    canvas.paste(bg, (0, 0), squircle)

    rings = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    rd = ImageDraw.Draw(rings)
    for r, a in ((390, 26), (290, 20)):
        rd.ellipse([512 - r, 480 - r, 512 + r, 480 + r], outline=(255, 255, 255, a), width=16)
    rings = rings.filter(ImageFilter.GaussianBlur(2))
    clipped = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    clipped.paste(rings, (0, 0), squircle)
    canvas = Image.alpha_composite(canvas, clipped)

    # Arch bridge ribbon
    arch_pts = cubic((292, 612), (330, 250), (694, 250), (732, 612))
    arch_mask = curve_mask(arch_pts, 96)
    canvas = Image.alpha_composite(canvas, drop_shadow(arch_mask, (12, 20, 70, 120), 20, 22))
    canvas.paste(linear_gradient((255, 255, 255), (214, 228, 255), 90), (0, 0), arch_mask)

    # Bridge deck behind the end nodes
    deck_mask = Image.new("L", (S, S), 0)
    ImageDraw.Draw(deck_mask).rounded_rectangle([236, 632, 788, 680], radius=24, fill=255)
    canvas = Image.alpha_composite(canvas, drop_shadow(deck_mask, (12, 20, 70, 90), 18, 18))
    canvas.paste(linear_gradient((255, 255, 255), (214, 228, 255), 90), (0, 0), deck_mask)

    # End nodes
    def node(cx: int, cy: int, r: int, c1, c2) -> None:
        nonlocal canvas
        disc = Image.new("L", (S, S), 0)
        ImageDraw.Draw(disc).ellipse([cx - r, cy - r, cx + r, cy + r], fill=255)
        canvas = Image.alpha_composite(canvas, drop_shadow(disc, (10, 16, 60, 130), 18, 24))
        ring = Image.new("L", (S, S), 0)
        ImageDraw.Draw(ring).ellipse([cx - r - 12, cy - r - 12, cx + r + 12, cy + r + 12], fill=255)
        canvas.paste((255, 255, 255, 255), (0, 0), ring)
        canvas.paste(linear_gradient(c1, c2, 135), (0, 0), disc)
        hl = Image.new("RGBA", (S, S), (0, 0, 0, 0))
        ImageDraw.Draw(hl).ellipse([cx - r * 0.62, cy - r * 0.72, cx + r * 0.18, cy - r * 0.18], fill=(255, 255, 255, 70))
        canvas = Image.alpha_composite(canvas, hl.filter(ImageFilter.GaussianBlur(10)))

    node(292, 612, 82, (103, 232, 249), (59, 130, 246))
    node(732, 612, 82, (196, 181, 253), (99, 102, 241))

    # Water waves
    for wy, alpha, x0, x1 in ((734, 84, 288, 736), (778, 50, 344, 680)):
        wpts = [(x0 + (x1 - x0) * i / 80, wy + math.sin(i / 80 * math.pi * 3) * 7) for i in range(81)]
        wm = curve_mask(wpts, 20)
        layer = Image.new("RGBA", (S, S), (0, 0, 0, 0))
        layer.paste((255, 255, 255, alpha), (0, 0), wm)
        canvas = Image.alpha_composite(canvas, layer)

    # AI sparkle accent
    comb = ImageChops.lighter(star_mask(772, 272, 58), star_mask(838, 210, 25))
    canvas = Image.alpha_composite(canvas, drop_shadow(comb, (255, 255, 255, 110), 0, 14))
    canvas.paste(linear_gradient((255, 255, 255), (196, 181, 253), 120), (0, 0), comb)
    return canvas


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    assets = root / "assets"
    assets.mkdir(parents=True, exist_ok=True)
    master = build_master()
    master.resize((256, 256), Image.Resampling.LANCZOS).save(assets / "codebuddy-bridge.png")
    frames = [master.resize((s, s), Image.Resampling.LANCZOS) for s in ICO_SIZES]
    frames[-1].save(
        assets / "codebuddy-bridge.ico",
        format="ICO",
        sizes=[(s, s) for s in ICO_SIZES],
        append_images=frames[:-1],
    )
    ico = assets / "codebuddy-bridge.ico"
    print(f"wrote {ico} ({ico.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
