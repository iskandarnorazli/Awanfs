"""Tests for AwanFS Manim architecture walkthrough animations (#751, #754, #758).

    python3 scripts/test_arch_scenes.py
"""
import os
import re
import struct
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASSETS_DIR = os.path.join(ROOT, "docs", "assets")
ARCH_DOC = os.path.join(ROOT, "docs", "architecture.md")
THEME_CSS = os.path.join(ROOT, "docs", "theme", "custom.css")
SCENE_SCRIPT = os.path.join(ROOT, "scripts", "manim", "arch_scenes.py")

EXPECTED_GIFS = (
    "arch-write-path.gif",
    "arch-columnar-index.gif",
    "arch-multipart-extents.gif",
    "arch-recovery-compaction.gif",
    "arch-vs-vendors.gif",
    "arch-footprint-comparison.gif",
)

MIN_BYTES = 10 * 1024 + 1  # > 10 KiB
MAX_BYTES = int(1.5 * 1024 * 1024)  # <= 1.5 MiB
MIN_FRAMES = 20


def parse_gif89a(data: bytes) -> dict:
    """Parse a GIF89a byte buffer and return dimensions, frame count, and loop status."""
    if len(data) < 13 or data[:6] != b"GIF89a":
        raise ValueError("missing GIF89a header")

    width, height, packed, _bg, _aspect = struct.unpack_from("<HHBBB", data, 6)
    if width == 0 or height == 0:
        raise ValueError(f"invalid GIF dimensions: {width}x{height}")

    pos = 13
    if packed & 0x80:
        gct_size = 3 * (1 << ((packed & 0x07) + 1))
        pos += gct_size

    frames = 0
    loops = False

    def skip_subblocks(offset: int) -> int:
        while offset < len(data):
            block_len = data[offset]
            offset += 1
            if block_len == 0:
                return offset
            offset += block_len
        raise ValueError("unterminated GIF sub-block stream")

    while pos < len(data):
        intro = data[pos]
        pos += 1
        if intro == 0x3B:  # Trailer
            break
        if intro == 0x21:  # Extension block
            if pos >= len(data):
                raise ValueError("truncated GIF extension")
            label = data[pos]
            pos += 1
            if label == 0xFF and pos < len(data):  # Application extension
                blk_len = data[pos]
                app_id = data[pos + 1 : pos + 1 + blk_len]
                if app_id.startswith(b"NETSCAPE2.0") or app_id.startswith(b"ANIMEXTS1.0"):
                    loops = True
            pos = skip_subblocks(pos)
        elif intro == 0x2C:  # Image descriptor
            if pos + 9 > len(data):
                raise ValueError("truncated GIF image descriptor")
            img_packed = data[pos + 8]
            pos += 9
            if img_packed & 0x80:
                lct_size = 3 * (1 << ((img_packed & 0x07) + 1))
                pos += lct_size
            if pos >= len(data):
                raise ValueError("missing LZW minimum code size")
            pos += 1  # LZW minimum code size
            pos = skip_subblocks(pos)
            frames += 1
        else:
            raise ValueError(f"unexpected GIF block introducer 0x{intro:02x} at {pos - 1}")

    return {"width": width, "height": height, "frames": frames, "loops": loops}


class ArchScenesTest(unittest.TestCase):
    def test_gif_parser_rejects_non_gif89a_and_counts_frames(self):
        with self.assertRaises(ValueError):
            parse_gif89a(b"GIF87a\x01\x00\x01\x00\x00\x00\x00;")
        sample = (
            b"GIF89a"
            + struct.pack("<HHBBB", 10, 10, 0x00, 0, 0)
            + b"\x2c" + struct.pack("<HHHHB", 0, 0, 1, 1, 0) + b"\x02\x01\x01\x00"
            + b"\x2c" + struct.pack("<HHHHB", 0, 0, 1, 1, 0) + b"\x02\x01\x01\x00"
            + b";"
        )
        info = parse_gif89a(sample)
        self.assertEqual(info["width"], 10)
        self.assertEqual(info["height"], 10)
        self.assertEqual(info["frames"], 2)

    def test_manim_scene_script_exists(self):
        self.assertTrue(os.path.isfile(SCENE_SCRIPT), f"missing scene generator: {SCENE_SCRIPT}")

    def test_architecture_gifs_valid_and_compact(self):
        for name in EXPECTED_GIFS:
            path = os.path.join(ASSETS_DIR, name)
            with self.subTest(gif=name):
                self.assertTrue(os.path.isfile(path), f"missing GIF asset: {path}")
                size = os.path.getsize(path)
                self.assertGreaterEqual(size, MIN_BYTES, f"{name} too small ({size} bytes)")
                self.assertLessEqual(size, MAX_BYTES, f"{name} exceeds 1.5 MiB ({size} bytes)")
                with open(path, "rb") as fh:
                    info = parse_gif89a(fh.read())
                self.assertGreaterEqual(
                    info["frames"],
                    MIN_FRAMES,
                    f"{name} has only {info['frames']} frames (need >= {MIN_FRAMES})",
                )
                self.assertTrue(info["loops"], f"{name} is missing infinite loop extension")

    def test_architecture_doc_references_all_gifs(self):
        self.assertTrue(os.path.isfile(ARCH_DOC), f"missing {ARCH_DOC}")
        with open(ARCH_DOC, encoding="utf-8") as fh:
            text = fh.read()
        for name in EXPECTED_GIFS:
            with self.subTest(gif=name):
                pat = re.compile(rf"assets/{re.escape(name)}")
                self.assertRegex(text, pat, f"docs/architecture.md must reference assets/{name}")

    def test_architecture_doc_has_footprint_table_citing_run(self):
        self.assertTrue(os.path.isfile(ARCH_DOC), f"missing {ARCH_DOC}")
        with open(ARCH_DOC, encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn("47694190287", text, "docs/architecture.md must cite DX measurement run 47694190287")
        self.assertIn(
            "measurements/2026-12-06-dx-first-object-quickstart.md",
            text,
            "docs/architecture.md must cite measurements/2026-12-06-dx-first-object-quickstart.md",
        )
        for token in (
            "AwanFS",
            "SeaweedFS",
            "Garage",
            "RustFS",
            "12.4 MiB",
            "13,047,608",
            "10.4 MiB",
            "10,889,216",
            "13.4 MiB",
            "14,068,643",
            "46.4 MiB",
            "48,705,323",
            "269.6 MiB",
            "282,730,192",
            "66.2 MiB",
            "69,426,824",
            "26.4 MiB",
            "27,669,457",
            "116.8 MiB",
            "122,476,523",
            "111.8 MiB",
            "117,223,006",
            "128.6 MiB",
            "134,848,685",
        ):
            with self.subTest(token=token):
                self.assertIn(token, text, f"footprint table must include {token}")

    def test_architecture_grid_is_single_column_full_width(self):
        self.assertTrue(os.path.isfile(THEME_CSS), f"missing {THEME_CSS}")
        with open(THEME_CSS, encoding="utf-8") as fh:
            css = fh.read()
        css_no_comments = re.sub(r"/\*.*?\*/", "", css, flags=re.DOTALL)

        grid_blocks = re.findall(r"main\s+\.awan-arch-grid\s*\{([^}]*)\}", css_no_comments)
        self.assertTrue(grid_blocks, "docs/theme/custom.css must define main .awan-arch-grid")
        for block in grid_blocks:
            self.assertNotIn(
                "repeat(2",
                block.lower(),
                "main .awan-arch-grid must not use a 2-column repeat(2, ...) layout",
            )
        self.assertRegex(
            grid_blocks[0],
            r"grid-template-columns\s*:\s*(?:1fr|minmax\(\s*0\s*,\s*1fr\s*\))\s*;",
            "main .awan-arch-grid must configure single-column grid-template-columns: 1fr",
        )

        img_blocks = re.findall(r"main\s+\.awan-arch-frame\s+img\s*\{([^}]*)\}", css_no_comments)
        self.assertTrue(img_blocks, "docs/theme/custom.css must define main .awan-arch-frame img")
        self.assertRegex(img_blocks[0], r"width\s*:\s*100%\s*;")
        self.assertRegex(img_blocks[0], r"height\s*:\s*auto\s*;")


if __name__ == "__main__":
    unittest.main()
