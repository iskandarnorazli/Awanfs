"""Tests for AwanFS Manim architecture walkthrough MP4 animations (#751, #754, #758, #773).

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

EXPECTED_MP4S = (
    "arch-write-path.mp4",
    "arch-columnar-index.mp4",
    "arch-multipart-extents.mp4",
    "arch-recovery-compaction.mp4",
    "arch-vs-vendors.mp4",
    "arch-footprint-comparison.mp4",
)

LEGACY_GIFS = (
    "arch-write-path.gif",
    "arch-columnar-index.gif",
    "arch-multipart-extents.gif",
    "arch-recovery-compaction.gif",
    "arch-vs-vendors.gif",
    "arch-footprint-comparison.gif",
)

MIN_BYTES = 10 * 1024 + 1  # > 10 KiB
MAX_BYTES = int(1.5 * 1024 * 1024)  # <= 1.5 MiB
EXPECTED_WIDTH = 1920
EXPECTED_HEIGHT = 1080
MIN_FRAMES = 30


def _iter_boxes(buf: bytes, start: int = 0, end: int | None = None):
    """Yield (box_type, box_start, payload_start, box_end) for ISO BMFF boxes."""
    if end is None:
        end = len(buf)
    pos = start
    while pos < end:
        if pos + 8 > end:
            raise ValueError(f"truncated ISO BMFF box header at offset {pos}")
        size, box_type_bytes = struct.unpack_from(">I4s", buf, pos)
        try:
            box_type = box_type_bytes.decode("ascii")
        except UnicodeDecodeError as exc:
            raise ValueError(f"non-ASCII ISO BMFF box type at offset {pos}") from exc
        header_len = 8
        if size == 1:
            if pos + 16 > end:
                raise ValueError(f"truncated 64-bit ISO BMFF box size for {box_type}")
            (size,) = struct.unpack_from(">Q", buf, pos + 8)
            header_len = 16
        elif size == 0:
            size = end - pos
        if size < header_len or pos + size > end:
            raise ValueError(f"invalid ISO BMFF box size {size} for {box_type} at offset {pos}")
        yield box_type, pos, pos + header_len, pos + size
        pos += size


def _find_boxes(buf: bytes, box_type: str, start: int = 0, end: int | None = None):
    return [b for b in _iter_boxes(buf, start, end) if b[0] == box_type]


def parse_mp4_info(data: bytes) -> dict:
    """Parse an ISO BMFF MP4 buffer and return codec, dimensions, frame count, and faststart flag."""
    if len(data) < 16:
        raise ValueError("MP4 data too short")

    top_boxes = list(_iter_boxes(data))
    if not top_boxes or top_boxes[0][0] != "ftyp":
        raise ValueError("missing leading ftyp box")

    ftyp_payload_start, ftyp_end = top_boxes[0][2], top_boxes[0][3]
    if ftyp_end - ftyp_payload_start < 8:
        raise ValueError("truncated ftyp box")

    moov_boxes = [b for b in top_boxes if b[0] == "moov"]
    if not moov_boxes:
        raise ValueError("missing moov box")
    moov_start, moov_payload_start, moov_end = moov_boxes[0][1], moov_boxes[0][2], moov_boxes[0][3]

    mdat_boxes = [b for b in top_boxes if b[0] == "mdat"]
    if not mdat_boxes:
        raise ValueError("missing mdat box")
    faststart = moov_start < mdat_boxes[0][1]

    for _, _, trak_ps, trak_end in _find_boxes(data, "trak", moov_payload_start, moov_end):
        tkhd_list = _find_boxes(data, "tkhd", trak_ps, trak_end)
        mdia_list = _find_boxes(data, "mdia", trak_ps, trak_end)
        if not tkhd_list or not mdia_list:
            continue

        _, _, tkhd_ps, tkhd_end = tkhd_list[0]
        if tkhd_end - tkhd_ps < 4:
            raise ValueError("truncated tkhd box")
        tkhd_ver = data[tkhd_ps]
        dim_offset = tkhd_ps + (76 if tkhd_ver == 0 else 88 if tkhd_ver == 1 else -1)
        if dim_offset < 0 or dim_offset + 8 > tkhd_end:
            raise ValueError(f"unsupported or truncated tkhd version {tkhd_ver}")
        tkhd_w_fp, tkhd_h_fp = struct.unpack_from(">II", data, dim_offset)
        tkhd_width = tkhd_w_fp >> 16
        tkhd_height = tkhd_h_fp >> 16

        _, _, mdia_ps, mdia_end = mdia_list[0]
        minf_list = _find_boxes(data, "minf", mdia_ps, mdia_end)
        if not minf_list:
            continue
        _, _, minf_ps, minf_end = minf_list[0]
        stbl_list = _find_boxes(data, "stbl", minf_ps, minf_end)
        if not stbl_list:
            continue
        _, _, stbl_ps, stbl_end = stbl_list[0]

        stsd_list = _find_boxes(data, "stsd", stbl_ps, stbl_end)
        stts_list = _find_boxes(data, "stts", stbl_ps, stbl_end)
        stsz_list = _find_boxes(data, "stsz", stbl_ps, stbl_end)
        if not stsd_list:
            continue

        _, _, stsd_ps, stsd_end = stsd_list[0]
        if stsd_end - stsd_ps < 8:
            raise ValueError("truncated stsd box")
        (entry_count,) = struct.unpack_from(">I", data, stsd_ps + 4)
        if entry_count < 1:
            continue

        entries = list(_iter_boxes(data, stsd_ps + 8, stsd_end))
        avc1_entries = [e for e in entries if e[0] == "avc1"]
        if not avc1_entries:
            continue

        _, avc1_start, avc1_ps, avc1_end = avc1_entries[0]
        # VisualSampleEntry: 8B SampleEntry + 16B pre_defined/reserved before u16 width, height
        if avc1_end - avc1_ps < 28:
            raise ValueError("truncated avc1 sample entry")
        sample_width, sample_height = struct.unpack_from(">HH", data, avc1_ps + 24)

        stts_frames = 0
        if stts_list:
            _, _, stts_ps, stts_end = stts_list[0]
            if stts_end - stts_ps < 8:
                raise ValueError("truncated stts box")
            (stts_count,) = struct.unpack_from(">I", data, stts_ps + 4)
            pos = stts_ps + 8
            for _ in range(stts_count):
                if pos + 8 > stts_end:
                    raise ValueError("truncated stts entry")
                sample_cnt, _sample_delta = struct.unpack_from(">II", data, pos)
                stts_frames += sample_cnt
                pos += 8

        stsz_frames = 0
        if stsz_list:
            _, _, stsz_ps, stsz_end = stsz_list[0]
            if stsz_end - stsz_ps < 12:
                raise ValueError("truncated stsz box")
            _sample_size, stsz_frames = struct.unpack_from(">II", data, stsz_ps + 4)

        frames = stsz_frames or stts_frames
        return {
            "codec": "avc1",
            "width": sample_width,
            "height": sample_height,
            "tkhd_width": tkhd_width,
            "tkhd_height": tkhd_height,
            "frames": frames,
            "stts_frames": stts_frames,
            "stsz_frames": stsz_frames,
            "faststart": faststart,
        }

    raise ValueError("no H.264 (avc1) video track found in moov")


def _make_box(box_type: str, payload: bytes) -> bytes:
    return struct.pack(">I4s", 8 + len(payload), box_type.encode("ascii")) + payload


def _build_minimal_mp4(width: int, height: int, frames: int, codec: str = "avc1", faststart: bool = True) -> bytes:
    ftyp = _make_box("ftyp", b"isom\x00\x00\x02\x00isomavc1")
    tkhd_payload = bytearray(84)
    struct.pack_into(">II", tkhd_payload, 76, width << 16, height << 16)
    tkhd = _make_box("tkhd", bytes(tkhd_payload))

    sample_entry_payload = bytearray(28)
    struct.pack_into(">HH", sample_entry_payload, 24, width, height)
    sample_entry = _make_box(codec, bytes(sample_entry_payload))
    stsd = _make_box("stsd", struct.pack(">II", 0, 1) + sample_entry)
    stts = _make_box("stts", struct.pack(">IIII", 0, 1, frames, 1000))
    stsz = _make_box("stsz", struct.pack(">III", 0, 100, frames))
    stbl = _make_box("stbl", stsd + stts + stsz)
    minf = _make_box("minf", stbl)
    mdia = _make_box("mdia", minf)
    trak = _make_box("trak", tkhd + mdia)
    moov = _make_box("moov", trak)
    mdat = _make_box("mdat", b"\x00" * 16)
    return ftyp + (moov + mdat if faststart else mdat + moov)


class ArchScenesTest(unittest.TestCase):
    def test_mp4_parser_rejects_invalid_and_parses_valid_mp4(self):
        for bad in (
            b"",
            b"GIF89a\x01\x00\x01\x00\x00\x00\x00;",
            b"\x00\x00\x00\x08ftyp",
            _make_box("ftyp", b"isom\x00\x00\x02\x00") + _make_box("mdat", b"\x00" * 8),
            _build_minimal_mp4(1920, 1080, 30, codec="mp4v"),
        ):
            with self.assertRaises(ValueError):
                parse_mp4_info(bad)

        valid = _build_minimal_mp4(1920, 1080, 45, codec="avc1", faststart=True)
        info = parse_mp4_info(valid)
        self.assertEqual(info["codec"], "avc1")
        self.assertEqual(info["width"], 1920)
        self.assertEqual(info["height"], 1080)
        self.assertEqual(info["tkhd_width"], 1920)
        self.assertEqual(info["tkhd_height"], 1080)
        self.assertEqual(info["frames"], 45)
        self.assertEqual(info["stts_frames"], 45)
        self.assertTrue(info["faststart"])

    def test_manim_scene_script_exists(self):
        self.assertTrue(os.path.isfile(SCENE_SCRIPT), f"missing scene generator: {SCENE_SCRIPT}")

    def test_legacy_gifs_removed(self):
        for name in LEGACY_GIFS:
            path = os.path.join(ASSETS_DIR, name)
            with self.subTest(gif=name):
                self.assertFalse(os.path.exists(path), f"legacy GIF must be removed: {path}")

    def test_architecture_mp4s_valid_1080p_and_compact(self):
        for name in EXPECTED_MP4S:
            path = os.path.join(ASSETS_DIR, name)
            with self.subTest(mp4=name):
                self.assertTrue(os.path.isfile(path), f"missing MP4 asset: {path}")
                size = os.path.getsize(path)
                self.assertGreaterEqual(size, MIN_BYTES, f"{name} too small ({size} bytes)")
                self.assertLessEqual(size, MAX_BYTES, f"{name} exceeds 1.5 MiB ({size} bytes)")
                with open(path, "rb") as fh:
                    info = parse_mp4_info(fh.read())
                self.assertEqual(info["codec"], "avc1", f"{name} must use H.264 avc1")
                self.assertEqual(info["width"], EXPECTED_WIDTH, f"{name} avc1 width != {EXPECTED_WIDTH}")
                self.assertEqual(info["height"], EXPECTED_HEIGHT, f"{name} avc1 height != {EXPECTED_HEIGHT}")
                self.assertEqual(info["tkhd_width"], EXPECTED_WIDTH, f"{name} tkhd width != {EXPECTED_WIDTH}")
                self.assertEqual(info["tkhd_height"], EXPECTED_HEIGHT, f"{name} tkhd height != {EXPECTED_HEIGHT}")
                self.assertGreaterEqual(
                    info["frames"],
                    MIN_FRAMES,
                    f"{name} has only {info['frames']} frames (need >= {MIN_FRAMES})",
                )
                self.assertGreaterEqual(
                    info["stts_frames"],
                    MIN_FRAMES,
                    f"{name} stts has only {info['stts_frames']} frames (need >= {MIN_FRAMES})",
                )
                self.assertTrue(info["faststart"], f"{name} must have moov before mdat (+faststart)")

    def test_architecture_doc_embeds_looping_mp4_videos(self):
        self.assertTrue(os.path.isfile(ARCH_DOC), f"missing {ARCH_DOC}")
        with open(ARCH_DOC, encoding="utf-8") as fh:
            text = fh.read()
        self.assertNotRegex(
            text,
            r"arch-[a-z0-9-]+\.gif",
            "docs/architecture.md must not reference legacy arch-*.gif files",
        )
        video_blocks = re.findall(r"<video\b([^>]*)>(.*?)</video>", text, flags=re.DOTALL | re.IGNORECASE)
        self.assertGreaterEqual(len(video_blocks), len(EXPECTED_MP4S), "expected 6 <video> blocks in docs/architecture.md")
        for name in EXPECTED_MP4S:
            with self.subTest(mp4=name):
                matching = [
                    attrs
                    for attrs, body in video_blocks
                    if re.search(rf"assets/{re.escape(name)}", body)
                ]
                self.assertEqual(
                    len(matching),
                    1,
                    f"docs/architecture.md must embed assets/{name} inside a <video> element",
                )
                attrs = matching[0]
                for required_attr in ("autoplay", "loop", "muted", "playsinline"):
                    self.assertRegex(
                        attrs,
                        rf"\b{required_attr}\b",
                        f"<video> for {name} must include '{required_attr}'",
                    )
                self.assertRegex(attrs, r'\bwidth\s*=\s*"1920"', f"<video> for {name} must specify width=\"1920\"")
                self.assertRegex(attrs, r'\bheight\s*=\s*"1080"', f"<video> for {name} must specify height=\"1080\"")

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

        frame_blocks = re.findall(
            r"([^{}]*main\s+\.awan-arch-frame\s+video[^{}]*)\{([^}]*)\}",
            css_no_comments,
        )
        self.assertTrue(frame_blocks, "docs/theme/custom.css must style main .awan-arch-frame video")
        selectors, body = frame_blocks[0]
        self.assertRegex(selectors, r"main\s+\.awan-arch-frame\s+img")
        self.assertRegex(body, r"width\s*:\s*100%\s*;")
        self.assertRegex(body, r"height\s*:\s*auto\s*;")
        self.assertRegex(body, r"display\s*:\s*block\s*;")


if __name__ == "__main__":
    unittest.main()
