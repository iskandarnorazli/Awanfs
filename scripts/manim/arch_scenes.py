"""Manim architecture animation generator for AwanFS documentation (#751, #754, #773).

Renders crisp 1920x1080 @ 30fps looping H.264 (yuv420p, +faststart) MP4s into
docs/assets/ without LaTeX or committed build caches:
  - docs/assets/arch-write-path.mp4
  - docs/assets/arch-columnar-index.mp4
  - docs/assets/arch-multipart-extents.mp4
  - docs/assets/arch-recovery-compaction.mp4
  - docs/assets/arch-vs-vendors.mp4
  - docs/assets/arch-footprint-comparison.mp4

Usage:
    uv run --python 3.12 --with manim python scripts/manim/arch_scenes.py
"""
import argparse
import pathlib
import tempfile
import av
import numpy as np
from manim import (
    Arrow,
    DOWN,
    FadeIn,
    FadeOut,
    GrowArrow,
    GrowFromEdge,
    Indicate,
    LEFT,
    RIGHT,
    RoundedRectangle,
    Scene,
    Text,
    UP,
    VGroup,
    config,
)

ROOT = pathlib.Path(__file__).resolve().parents[2]
ASSETS_DIR = ROOT / "docs" / "assets"

BG_SLATE = "#0f172a"
BG_RGB = (15, 23, 42)
CARD_BG = "#1e293b"
CARD_DARK = "#162033"
BORDER_SLATE = "#334155"
TEXT_WHITE = "#f8fafc"
TEXT_MUTED = "#94a3b8"
CYAN = "#38bdf8"
EMERALD = "#34d399"
AMBER = "#fbbf24"
CORAL = "#fb7185"

FONT_SANS = "Segoe UI"
FONT_MONO = "Consolas"


def make_box(
    width: float,
    height: float,
    stroke: str = BORDER_SLATE,
    fill: str = CARD_BG,
    stroke_width: float = 2.0,
    radius: float = 0.14,
) -> RoundedRectangle:
    return RoundedRectangle(
        width=width,
        height=height,
        corner_radius=radius,
        stroke_color=stroke,
        stroke_width=stroke_width,
        fill_color=fill,
        fill_opacity=1.0,
    )


def make_header(title: str, subtitle: str) -> VGroup:
    t = Text(title, font=FONT_SANS, font_size=26, weight="BOLD", color=TEXT_WHITE)
    s = Text(subtitle, font=FONT_SANS, font_size=15, color=TEXT_MUTED)
    s.next_to(t, DOWN, buff=0.10)
    grp = VGroup(t, s)
    grp.to_edge(UP, buff=0.28)
    return grp


class WritePathScene(Scene):
    """4096B WORM Needle Append & Group Commit."""

    def construct(self):
        self.camera.background_color = BG_SLATE
        header = make_header(
            "4096B WORM Needle Append & Group Commit",
            "Lock-free atomic fetch_add reservation -> aligned append -> batched fdatasync",
        )
        self.add(header)

        # Column 1: Concurrent PUT requests
        puts_panel = make_box(2.7, 3.9, stroke=CYAN, fill=CARD_DARK)
        puts_panel.move_to([-4.95, -0.35, 0])
        puts_title = Text("Concurrent S3 PUTs", font=FONT_SANS, font_size=16, weight="BOLD", color=CYAN)
        puts_title.next_to(puts_panel.get_top(), DOWN, buff=0.20)

        put_cards = VGroup()
        for label, meta in [
            ("PUT obj_a", "64 KiB · CRC32C"),
            ("PUT obj_b", "128 KiB · CRC32C"),
            ("PUT obj_c", "4 KiB · CRC32C"),
        ]:
            c = make_box(2.25, 0.78, stroke=BORDER_SLATE, fill=CARD_BG, radius=0.10)
            t1 = Text(label, font=FONT_MONO, font_size=14, weight="BOLD", color=TEXT_WHITE)
            t2 = Text(meta, font=FONT_MONO, font_size=11, color=TEXT_MUTED)
            t1.move_to(c.get_center() + UP * 0.13)
            t2.move_to(c.get_center() + DOWN * 0.15)
            put_cards.add(VGroup(c, t1, t2))
        put_cards.arrange(DOWN, buff=0.22)
        put_cards.next_to(puts_title, DOWN, buff=0.25)

        # Column 2: Atomic fetch_add reservation + Needle layout
        res_box = make_box(3.15, 1.22, stroke=AMBER, fill=CARD_BG)
        res_box.move_to([-1.25, 1.08, 0])
        res_t1 = Text("Atomic fetch_add", font=FONT_MONO, font_size=15, weight="BOLD", color=AMBER)
        res_t2 = Text("offset += align_4096(len)", font=FONT_MONO, font_size=12, color=TEXT_WHITE)
        res_t3 = Text("0x1000 -> 0x12000 -> 0x33000", font=FONT_MONO, font_size=10, color=TEXT_MUTED)
        res_t1.move_to(res_box.get_center() + UP * 0.32)
        res_t2.move_to(res_box.get_center())
        res_t3.move_to(res_box.get_center() + DOWN * 0.32)
        res_grp = VGroup(res_box, res_t1, res_t2, res_t3)

        needle_panel = make_box(3.15, 2.15, stroke=BORDER_SLATE, fill=CARD_DARK)
        needle_panel.move_to([-1.25, -1.22, 0])
        needle_lbl = Text("4096B-Aligned Needle", font=FONT_SANS, font_size=14, weight="BOLD", color=TEXT_WHITE)
        needle_lbl.next_to(needle_panel.get_top(), DOWN, buff=0.18)

        seg_hdr = make_box(0.86, 0.78, stroke=CYAN, fill="#0c4a6e", radius=0.06)
        seg_hdr_t = Text("Header\n64B\nAWN3", font=FONT_MONO, font_size=11, color=TEXT_WHITE)
        seg_hdr_t.move_to(seg_hdr)
        seg_pay = make_box(1.18, 0.78, stroke=EMERALD, fill="#064e3b", radius=0.06)
        seg_pay_t = Text("Key +\nPayload", font=FONT_MONO, font_size=11, color=TEXT_WHITE)
        seg_pay_t.move_to(seg_pay)
        seg_crc = make_box(0.76, 0.78, stroke=AMBER, fill="#451a03", radius=0.06)
        seg_crc_t = Text("CRC32C\n+ Pad", font=FONT_MONO, font_size=11, color=TEXT_WHITE)
        seg_crc_t.move_to(seg_crc)
        needle_segs = VGroup(
            VGroup(seg_hdr, seg_hdr_t),
            VGroup(seg_pay, seg_pay_t),
            VGroup(seg_crc, seg_crc_t),
        ).arrange(RIGHT, buff=0.06)
        needle_segs.next_to(needle_lbl, DOWN, buff=0.18)

        align_note = Text("sector % 4096 == 0", font=FONT_MONO, font_size=12, color=CYAN)
        align_note.next_to(needle_segs, DOWN, buff=0.16)

        # Column 3: Volume file + Group Commit + Live Index
        vol_panel = make_box(4.8, 2.22, stroke=EMERALD, fill=CARD_DARK)
        vol_panel.move_to([3.55, 0.56, 0])
        vol_title = Text("volume_0001.dat (32 GiB Sparse / Growing)", font=FONT_MONO, font_size=13, weight="BOLD", color=EMERALD)
        vol_title.next_to(vol_panel.get_top(), DOWN, buff=0.18)

        slots = VGroup()
        slot_labels = ["Superblock\n4096B", "Needle 0\nobj_a", "Needle 1\nobj_b", "Needle 2\nobj_c"]
        slot_colors = [BORDER_SLATE, CYAN, CYAN, CYAN]
        for lbl, col in zip(slot_labels, slot_colors):
            sb = make_box(1.04, 0.84, stroke=col, fill=CARD_BG, radius=0.08)
            st = Text(lbl, font=FONT_MONO, font_size=11, color=TEXT_WHITE)
            st.move_to(sb)
            slots.add(VGroup(sb, st))
        slots.arrange(RIGHT, buff=0.08)
        slots.next_to(vol_title, DOWN, buff=0.20)

        idx_bar = make_box(4.52, 0.44, stroke=AMBER, fill=CARD_BG, radius=0.08)
        idx_bar_t = Text("volume_0001.idx (42B journal) + single fdatasync()", font=FONT_MONO, font_size=11, weight="BOLD", color=AMBER)
        idx_bar_t.move_to(idx_bar)
        idx_bar_grp = VGroup(idx_bar, idx_bar_t)
        idx_bar_grp.next_to(slots, DOWN, buff=0.18)

        commit_panel = make_box(4.8, 1.14, stroke=EMERALD, fill=CARD_BG)
        commit_panel.move_to([3.55, -1.78, 0])
        c_t1 = Text("Atomic Live Index Publish -> HTTP 200 OK", font=FONT_SANS, font_size=15, weight="BOLD", color=EMERALD)
        c_t2 = Text("ObjectMeta FLAG_ACTIVE visible after durable group sync", font=FONT_MONO, font_size=11, color=TEXT_MUTED)
        c_t1.move_to(commit_panel.get_center() + UP * 0.20)
        c_t2.move_to(commit_panel.get_center() + DOWN * 0.20)
        commit_grp = VGroup(commit_panel, c_t1, c_t2)

        arr1 = Arrow(puts_panel.get_right(), res_box.get_left(), buff=0.12, color=CYAN, stroke_width=3, max_tip_length_to_length_ratio=0.16)
        arr2 = Arrow(res_box.get_bottom(), needle_panel.get_top(), buff=0.10, color=AMBER, stroke_width=3, max_tip_length_to_length_ratio=0.28)
        arr3 = Arrow(needle_panel.get_right(), vol_panel.get_left() + DOWN * 0.35, buff=0.12, color=EMERALD, stroke_width=3, max_tip_length_to_length_ratio=0.15)
        arr4 = Arrow(vol_panel.get_bottom(), commit_panel.get_top(), buff=0.08, color=EMERALD, stroke_width=3, max_tip_length_to_length_ratio=0.28)

        self.play(FadeIn(puts_panel), FadeIn(puts_title), FadeIn(put_cards), run_time=0.55)
        self.play(GrowArrow(arr1), FadeIn(res_grp), run_time=0.55)
        self.play(Indicate(res_t1, color=AMBER), run_time=0.45)
        self.play(
            GrowArrow(arr2),
            FadeIn(needle_panel),
            FadeIn(needle_lbl),
            FadeIn(needle_segs),
            FadeIn(align_note),
            run_time=0.65,
        )
        self.play(
            GrowArrow(arr3),
            FadeIn(vol_panel),
            FadeIn(vol_title),
            FadeIn(slots[0]),
            run_time=0.5,
        )
        self.play(FadeIn(slots[1]), FadeIn(slots[2]), FadeIn(slots[3]), lag_ratio=0.2, run_time=0.75)
        self.play(FadeIn(idx_bar_grp), run_time=0.45)
        self.play(Indicate(idx_bar, color=AMBER), run_time=0.4)
        self.play(GrowArrow(arr4), FadeIn(commit_grp), run_time=0.55)
        self.play(Indicate(commit_panel, color=EMERALD), run_time=0.45)
        self.wait(0.9)


class ColumnarIndexScene(Scene):
    """64B Columnar SoA Index & Single-Read Cold GET."""

    def construct(self):
        self.camera.background_color = BG_SLATE
        header = make_header(
            "64B Columnar SoA Index & Single-Read Cold GET",
            "Prefix / XXH3 lookup -> 64-byte ObjectMeta SoA slot -> single pread() without inode walk",
        )
        self.add(header)

        # Left: GET request + Lookup path
        req_box = make_box(3.1, 1.35, stroke=CYAN, fill=CARD_BG)
        req_box.move_to([-4.75, 1.05, 0])
        req_t1 = Text("Cold GET Request", font=FONT_SANS, font_size=16, weight="BOLD", color=CYAN)
        req_t2 = Text("GET /bucket/model.bin", font=FONT_MONO, font_size=13, color=TEXT_WHITE)
        req_t3 = Text("XXH3(bucket, key) -> O(1)", font=FONT_MONO, font_size=11, color=TEXT_MUTED)
        req_t1.move_to(req_box.get_center() + UP * 0.34)
        req_t2.move_to(req_box.get_center())
        req_t3.move_to(req_box.get_center() + DOWN * 0.34)
        req_grp = VGroup(req_box, req_t1, req_t2, req_t3)

        art_box = make_box(3.1, 1.55, stroke=AMBER, fill=CARD_DARK)
        art_box.move_to([-4.75, -1.15, 0])
        art_t1 = Text("Prefix Index & Arena", font=FONT_SANS, font_size=15, weight="BOLD", color=AMBER)
        art_t2 = Text("ART prefix -> row_idx[42]", font=FONT_MONO, font_size=12, color=TEXT_WHITE)
        art_t3 = Text("Key String Arena verifies key", font=FONT_MONO, font_size=11, color=TEXT_MUTED)
        art_t1.move_to(art_box.get_center() + UP * 0.38)
        art_t2.move_to(art_box.get_center() + UP * 0.02)
        art_t3.move_to(art_box.get_center() + DOWN * 0.36)
        art_grp = VGroup(art_box, art_t1, art_t2, art_t3)

        # Center: 64B ObjectMeta SoA Table
        soa_panel = make_box(4.55, 4.15, stroke=CYAN, fill=CARD_DARK)
        soa_panel.move_to([-0.25, -0.35, 0])
        soa_title = Text("@flat ObjectMeta SoA (64B / row)", font=FONT_MONO, font_size=14, weight="BOLD", color=CYAN)
        soa_title.next_to(soa_panel.get_top(), DOWN, buff=0.18)

        fields = [
            ("key_hash", "[u64; N]  8B", BORDER_SLATE),
            ("bucket_flags", "[u64; N]  8B", BORDER_SLATE),
            ("vol_offset", "[u64; N]  8B  (vol_id | off)", EMERALD),
            ("size", "[u64; N]  8B  (payload len)", EMERALD),
            ("etag_hi", "[u64; N]  8B  (MD5 hi)", BORDER_SLATE),
            ("etag_lo", "[u64; N]  8B  (MD5 lo)", BORDER_SLATE),
            ("created_at", "[u64; N]  8B  (ns)", BORDER_SLATE),
            ("key_slice", "[u64; N]  8B  (off | len)", BORDER_SLATE),
        ]
        rows = VGroup()
        for fname, fdesc, fcol in fields:
            rbox = make_box(4.15, 0.34, stroke=fcol, fill=CARD_BG, stroke_width=1.5, radius=0.06)
            fn = Text(fname, font=FONT_MONO, font_size=12, weight="BOLD", color=TEXT_WHITE)
            fd = Text(fdesc, font=FONT_MONO, font_size=11, color=EMERALD if fcol == EMERALD else TEXT_MUTED)
            fn.align_to(rbox.get_left(), LEFT).shift(RIGHT * 0.14)
            fd.align_to(rbox.get_right(), RIGHT).shift(LEFT * 0.14)
            rows.add(VGroup(rbox, fn, fd))
        rows.arrange(DOWN, buff=0.07)
        rows.next_to(soa_title, DOWN, buff=0.18)

        # Right: Direct Volume pread()
        read_box = make_box(3.55, 2.05, stroke=EMERALD, fill=CARD_BG)
        read_box.move_to([4.55, 0.65, 0])
        rb_t1 = Text("Single Direct pread()", font=FONT_SANS, font_size=16, weight="BOLD", color=EMERALD)
        rb_t2 = Text("pread(fd, off, len)", font=FONT_MONO, font_size=13, color=TEXT_WHITE)
        rb_t3 = Text("volume_0001.dat @ 0x40000", font=FONT_MONO, font_size=11, color=CYAN)
        rb_t4 = Text("1 syscall · 0 inode walks", font=FONT_MONO, font_size=12, weight="BOLD", color=AMBER)
        rb_t1.move_to(read_box.get_center() + UP * 0.56)
        rb_t2.move_to(read_box.get_center() + UP * 0.16)
        rb_t3.move_to(read_box.get_center() + DOWN * 0.20)
        rb_t4.move_to(read_box.get_center() + DOWN * 0.58)
        read_grp = VGroup(read_box, rb_t1, rb_t2, rb_t3, rb_t4)

        resp_box = make_box(3.55, 1.35, stroke=CYAN, fill=CARD_DARK)
        resp_box.move_to([4.55, -1.55, 0])
        rs_t1 = Text("HTTP 200 Payload Stream", font=FONT_SANS, font_size=15, weight="BOLD", color=TEXT_WHITE)
        rs_t2 = Text("Verified ETag · Page-cache read", font=FONT_MONO, font_size=11, color=TEXT_MUTED)
        rs_t1.move_to(resp_box.get_center() + UP * 0.22)
        rs_t2.move_to(resp_box.get_center() + DOWN * 0.20)
        resp_grp = VGroup(resp_box, rs_t1, rs_t2)

        arr1 = Arrow(req_box.get_bottom(), art_box.get_top(), buff=0.08, color=CYAN, stroke_width=3, max_tip_length_to_length_ratio=0.25)
        arr2 = Arrow(req_box.get_right(), soa_panel.get_left() + UP * 1.15, buff=0.12, color=CYAN, stroke_width=3, max_tip_length_to_length_ratio=0.18)
        arr3 = Arrow(soa_panel.get_right() + UP * 0.55, read_box.get_left(), buff=0.12, color=EMERALD, stroke_width=3, max_tip_length_to_length_ratio=0.18)
        arr4 = Arrow(read_box.get_bottom(), resp_box.get_top(), buff=0.08, color=EMERALD, stroke_width=3, max_tip_length_to_length_ratio=0.25)

        self.play(FadeIn(req_grp), run_time=0.55)
        self.play(GrowArrow(arr1), FadeIn(art_grp), run_time=0.55)
        self.play(GrowArrow(arr2), FadeIn(soa_panel), FadeIn(soa_title), FadeIn(rows), run_time=0.75)
        self.play(Indicate(rows[2][1], color=EMERALD), Indicate(rows[3][1], color=EMERALD), run_time=0.6)
        self.play(GrowArrow(arr3), FadeIn(read_grp), run_time=0.55)
        self.play(Indicate(rb_t4, color=AMBER), run_time=0.45)
        self.play(GrowArrow(arr4), FadeIn(resp_grp), run_time=0.6)
        self.wait(0.9)


class MultipartExtentsScene(Scene):
    """Zero-Copy Multipart Upload & Extent Streaming."""

    def construct(self):
        self.camera.background_color = BG_SLATE
        header = make_header(
            "Zero-Copy Multipart Upload & Extent Streaming",
            "Parallel UploadPart writes -> compact PartExtent manifest (0 byte copy) -> Range GET",
        )
        self.add(header)

        # Left: Parallel UploadPart writes
        parts_panel = make_box(3.4, 4.0, stroke=CYAN, fill=CARD_DARK)
        parts_panel.move_to([-4.55, -0.35, 0])
        parts_title = Text("Parallel UploadPart", font=FONT_SANS, font_size=16, weight="BOLD", color=CYAN)
        parts_title.next_to(parts_panel.get_top(), DOWN, buff=0.18)

        part_cards = VGroup()
        for pnum, rng, off in [
            ("Part 1 (5 MiB)", "part_00001.dat", "off 0x001000"),
            ("Part 2 (5 MiB)", "part_00002.dat", "off 0x501000"),
            ("Part 3 (2 MiB)", "part_00003.dat", "off 0xA01000"),
        ]:
            pb = make_box(2.95, 0.85, stroke=BORDER_SLATE, fill=CARD_BG, radius=0.10)
            pt1 = Text(pnum, font=FONT_MONO, font_size=13, weight="BOLD", color=TEXT_WHITE)
            pt2 = Text(f"{rng} · {off}", font=FONT_MONO, font_size=10, color=TEXT_MUTED)
            pt1.move_to(pb.get_center() + UP * 0.16)
            pt2.move_to(pb.get_center() + DOWN * 0.16)
            part_cards.add(VGroup(pb, pt1, pt2))
        part_cards.arrange(DOWN, buff=0.20)
        part_cards.next_to(parts_title, DOWN, buff=0.22)

        # Center: CompleteMultipartUpload -> PartExtent Manifest (Zero Copy)
        cmp_box = make_box(4.42, 1.05, stroke=AMBER, fill=CARD_BG)
        cmp_box.move_to([0.0, 1.22, 0])
        cmp_t1 = Text("CompleteMultipartUpload", font=FONT_SANS, font_size=15, weight="BOLD", color=AMBER)
        cmp_t2 = Text("Writes manifest needle AWNMPU1 · 0 payload copy", font=FONT_MONO, font_size=10, color=TEXT_WHITE)
        cmp_t1.move_to(cmp_box.get_center() + UP * 0.19)
        cmp_t2.move_to(cmp_box.get_center() + DOWN * 0.19)
        cmp_grp = VGroup(cmp_box, cmp_t1, cmp_t2)

        ext_panel = make_box(4.15, 2.30, stroke=EMERALD, fill=CARD_DARK)
        ext_panel.move_to([0.0, -1.18, 0])
        ext_title = Text("@flat PartExtent Table", font=FONT_MONO, font_size=14, weight="BOLD", color=EMERALD)
        ext_title.next_to(ext_panel.get_top(), DOWN, buff=0.15)

        ext_rows = VGroup()
        for p, end, ref in [
            ("P1: off=0x001000  5M", "end=5M", "ref=1"),
            ("P2: off=0x501000  5M", "end=10M", "ref=1"),
            ("P3: off=0xA01000  2M", "end=12M", "ref=1"),
        ]:
            eb = make_box(3.75, 0.44, stroke=BORDER_SLATE, fill=CARD_BG, radius=0.07)
            et = Text(f"{p}  {end}  {ref}", font=FONT_MONO, font_size=10, color=TEXT_WHITE)
            et.move_to(eb)
            ext_rows.add(VGroup(eb, et))
        ext_rows.arrange(DOWN, buff=0.11)
        ext_rows.next_to(ext_title, DOWN, buff=0.14)

        # Right: Range GET streaming across extents
        get_box = make_box(3.45, 1.95, stroke=CYAN, fill=CARD_BG)
        get_box.move_to([4.55, 0.68, 0])
        gt1 = Text("Range GET Streaming", font=FONT_SANS, font_size=16, weight="BOLD", color=CYAN)
        gt2 = Text("bytes=4M-7M -> O(log P)", font=FONT_MONO, font_size=12, color=AMBER)
        gt3 = Text("Binary search cumulative_end", font=FONT_MONO, font_size=11, color=TEXT_MUTED)
        gt4 = Text("Slices P1[4M..5M] + P2[0..2M]", font=FONT_MONO, font_size=11, color=EMERALD)
        gt1.move_to(get_box.get_center() + UP * 0.56)
        gt2.move_to(get_box.get_center() + UP * 0.16)
        gt3.move_to(get_box.get_center() + DOWN * 0.20)
        gt4.move_to(get_box.get_center() + DOWN * 0.56)
        get_grp = VGroup(get_box, gt1, gt2, gt3, gt4)

        out_box = make_box(3.45, 1.25, stroke=EMERALD, fill=CARD_DARK)
        out_box.move_to([4.55, -1.65, 0])
        ot1 = Text("Zero-Copy / Stream Out", font=FONT_SANS, font_size=15, weight="BOLD", color=EMERALD)
        ot2 = Text("ETag: <32-hex-md5>-3", font=FONT_MONO, font_size=12, color=TEXT_WHITE)
        ot1.move_to(out_box.get_center() + UP * 0.22)
        ot2.move_to(out_box.get_center() + DOWN * 0.20)
        out_grp = VGroup(out_box, ot1, ot2)

        arr1 = Arrow(parts_panel.get_right() + UP * 1.15, cmp_box.get_left(), buff=0.12, color=CYAN, stroke_width=3, max_tip_length_to_length_ratio=0.18)
        arr2 = Arrow(cmp_box.get_bottom(), ext_panel.get_top(), buff=0.08, color=AMBER, stroke_width=3, max_tip_length_to_length_ratio=0.28)
        arr3 = Arrow(ext_panel.get_right() + UP * 0.85, get_box.get_left(), buff=0.12, color=EMERALD, stroke_width=3, max_tip_length_to_length_ratio=0.18)
        arr4 = Arrow(get_box.get_bottom(), out_box.get_top(), buff=0.08, color=EMERALD, stroke_width=3, max_tip_length_to_length_ratio=0.26)

        self.play(FadeIn(parts_panel), FadeIn(parts_title), FadeIn(part_cards), run_time=0.6)
        self.play(Indicate(part_cards[0][1], color=CYAN), Indicate(part_cards[1][1], color=CYAN), Indicate(part_cards[2][1], color=CYAN), run_time=0.55)
        self.play(GrowArrow(arr1), FadeIn(cmp_grp), run_time=0.55)
        self.play(GrowArrow(arr2), FadeIn(ext_panel), FadeIn(ext_title), FadeIn(ext_rows), run_time=0.75)
        self.play(Indicate(ext_rows[0][1], color=AMBER), Indicate(ext_rows[1][1], color=AMBER), run_time=0.55)
        self.play(GrowArrow(arr3), FadeIn(get_grp), run_time=0.6)
        self.play(GrowArrow(arr4), FadeIn(out_grp), run_time=0.5)
        self.play(Indicate(out_box, color=EMERALD), run_time=0.45)
        self.wait(0.9)


class RecoveryCompactionScene(Scene):
    """Crash Recovery Replay & Live Compaction."""

    def construct(self):
        self.camera.background_color = BG_SLATE
        header = make_header(
            "Crash Recovery Replay & Live Compaction",
            "Verify CRC32C & drop torn tail on boot -> compact live needles & reclaim tombstones",
        )
        self.add(header)

        # Top row: Crash Recovery Replay
        rec_panel = make_box(12.3, 1.95, stroke=BORDER_SLATE, fill=CARD_DARK)
        rec_panel.move_to([0, 0.72, 0])
        rec_title = Text("1. Crash Recovery Replay (Boot)", font=FONT_SANS, font_size=15, weight="BOLD", color=CYAN)
        rec_title.next_to(rec_panel.get_top(), DOWN, buff=0.14).align_to(rec_panel.get_left(), LEFT).shift(RIGHT * 0.25)

        blocks = VGroup()
        specs = [
            ("SUPB\nv3", BORDER_SLATE, CARD_BG),
            ("Live #1\nCRC OK", EMERALD, "#064e3b"),
            ("Tomb #2\n0x0002", AMBER, "#451a03"),
            ("Live #3\nCRC OK", EMERALD, "#064e3b"),
            ("Torn Tail\nBAD CRC", CORAL, "#4c0519"),
        ]
        for txt, scol, fcol in specs:
            b = make_box(1.55, 0.90, stroke=scol, fill=fcol, radius=0.08)
            t = Text(txt, font=FONT_MONO, font_size=11, weight="BOLD", color=TEXT_WHITE)
            t.move_to(b)
            blocks.add(VGroup(b, t))
        blocks.arrange(RIGHT, buff=0.14)
        blocks.move_to([-1.65, 0.56, 0])

        boot_note = make_box(3.55, 1.15, stroke=CYAN, fill=CARD_BG)
        boot_note.move_to([4.15, 0.56, 0])
        bn1 = Text("Replay .idx + Scan", font=FONT_MONO, font_size=13, weight="BOLD", color=CYAN)
        bn2 = Text("Drop torn tail at 4096B\nRebuild 64B SoA Index", font=FONT_MONO, font_size=11, color=TEXT_WHITE)
        bn1.move_to(boot_note.get_center() + UP * 0.24)
        bn2.move_to(boot_note.get_center() + DOWN * 0.20)
        boot_grp = VGroup(boot_note, bn1, bn2)

        # Bottom row: Rate-Limited Live Compaction
        cmp_panel = make_box(12.3, 2.05, stroke=BORDER_SLATE, fill=CARD_DARK)
        cmp_panel.move_to([0, -1.55, 0])
        cmp_title = Text("2. Rate-Limited Live Compaction (50 MB/s token bucket, >= 20% dead space)", font=FONT_SANS, font_size=15, weight="BOLD", color=EMERALD)
        cmp_title.next_to(cmp_panel.get_top(), DOWN, buff=0.14).align_to(cmp_panel.get_left(), LEFT).shift(RIGHT * 0.25)

        old_vol = make_box(4.5, 1.08, stroke=AMBER, fill=CARD_BG)
        old_vol.move_to([-3.6, -1.72, 0])
        ov_t1 = Text("Sealed vol_0001.dat", font=FONT_MONO, font_size=12, weight="BOLD", color=AMBER)
        ov_t2 = Text("[Live #1] [Tomb #2] [Live #3]", font=FONT_MONO, font_size=11, color=TEXT_WHITE)
        ov_t1.move_to(old_vol.get_center() + UP * 0.22)
        ov_t2.move_to(old_vol.get_center() + DOWN * 0.18)
        old_grp = VGroup(old_vol, ov_t1, ov_t2)

        new_vol = make_box(4.5, 1.08, stroke=EMERALD, fill="#064e3b")
        new_vol.move_to([3.6, -1.72, 0])
        nv_t1 = Text("Compact vol_0002.dat", font=FONT_MONO, font_size=12, weight="BOLD", color=EMERALD)
        nv_t2 = Text("[Live #1] [Live #3] · Reclaimed!", font=FONT_MONO, font_size=11, color=TEXT_WHITE)
        nv_t1.move_to(new_vol.get_center() + UP * 0.22)
        nv_t2.move_to(new_vol.get_center() + DOWN * 0.18)
        new_grp = VGroup(new_vol, nv_t1, nv_t2)

        copy_arr = Arrow(old_vol.get_right(), new_vol.get_left(), buff=0.18, color=EMERALD, stroke_width=3.5, max_tip_length_to_length_ratio=0.14)
        copy_lbl = Text("Copy live only\n(unlinks old)", font=FONT_MONO, font_size=11, color=EMERALD)
        copy_lbl.next_to(copy_arr, UP, buff=0.08)

        self.play(FadeIn(rec_panel), FadeIn(rec_title), FadeIn(blocks), run_time=0.65)
        self.play(Indicate(blocks[4][1], color=CORAL), run_time=0.55)
        self.play(FadeOut(blocks[4]), FadeIn(boot_grp), run_time=0.75)
        self.play(Indicate(bn1, color=CYAN), run_time=0.45)
        self.play(FadeIn(cmp_panel), FadeIn(cmp_title), FadeIn(old_grp), run_time=0.65)
        self.play(GrowArrow(copy_arr), FadeIn(copy_lbl), FadeIn(new_grp), run_time=0.8)
        self.play(Indicate(nv_t1, color=EMERALD), run_time=0.55)
        self.wait(1.0)


class VendorComparisonScene(Scene):
    """Side-by-side S3 Architecture Comparison (64 KiB PUT & Cold GET)."""

    def construct(self):
        self.camera.background_color = BG_SLATE
        header = make_header(
            "How AwanFS Differs from Other S3 Vendors",
            "Durable 64 KiB PUT & Cold GET across 3 storage architectures",
        )
        self.add(header)

        columns_spec = [
            {
                "x": -4.40,
                "stroke": CORAL,
                "fill": CARD_DARK,
                "title": "File-Per-Object / Erasure",
                "sub": "MinIO / RustFS / VersityGW",
                "sub_color": TEXT_MUTED,
                "steps": [
                    ("1. Path hash + dir walk", BORDER_SLATE, CARD_BG, TEXT_WHITE),
                    ("2. Temp file + sidecar meta", BORDER_SLATE, CARD_BG, TEXT_WHITE),
                    ("3. Multi fsync() per PUT", CORAL, "#4c0519", CORAL),
                    ("4. Rename + GET open/stat", BORDER_SLATE, CARD_BG, TEXT_WHITE),
                ],
                "badge": "Multiple fsync() & inode walks",
                "badge_color": CORAL,
                "highlight_idx": 2,
            },
            {
                "x": 0.0,
                "stroke": AMBER,
                "fill": CARD_DARK,
                "title": "Multi-Daemon / External KV",
                "sub": "SeaweedFS / Garage",
                "sub_color": TEXT_MUTED,
                "steps": [
                    ("1. S3 gateway HTTP parse", BORDER_SLATE, CARD_BG, TEXT_WHITE),
                    ("2. Master / LMDB-KV lookup", BORDER_SLATE, CARD_BG, TEXT_WHITE),
                    ("3. Network / IPC volume hop", AMBER, "#451a03", AMBER),
                    ("4. Volume write + 2-hop GET", BORDER_SLATE, CARD_BG, TEXT_WHITE),
                ],
                "badge": "Extra KV & RPC/IPC hop",
                "badge_color": AMBER,
                "highlight_idx": 2,
            },
            {
                "x": 4.40,
                "stroke": EMERALD,
                "fill": "#0d1f1e",
                "title": "AwanFS (Single Binary)",
                "sub": "WORM Needle + 64B SoA Index",
                "sub_color": CYAN,
                "steps": [
                    ("1. Atomic fetch_add offset", CYAN, CARD_BG, TEXT_WHITE),
                    ("2. 4 KiB-aligned append", CYAN, CARD_BG, TEXT_WHITE),
                    ("3. 1 batched group fdatasync", EMERALD, "#064e3b", EMERALD),
                    ("4. Cold GET: 1 direct pread()", CYAN, "#0c4a6e", TEXT_WHITE),
                ],
                "badge": "0 dir walks · batched sync",
                "badge_color": EMERALD,
                "highlight_idx": 2,
            },
        ]

        col_groups = []
        col_steps = []
        col_badges = []
        for spec in columns_spec:
            panel = make_box(4.12, 4.10, stroke=spec["stroke"], fill=spec["fill"])
            panel.move_to([spec["x"], 0.10, 0])
            ctitle = Text(spec["title"], font=FONT_SANS, font_size=15, weight="BOLD", color=spec["stroke"])
            ctitle.next_to(panel.get_top(), DOWN, buff=0.16)
            csub = Text(spec["sub"], font=FONT_MONO, font_size=11, color=spec["sub_color"])
            csub.next_to(ctitle, DOWN, buff=0.08)

            steps_grp = VGroup()
            for label, s_stroke, s_fill, t_color in spec["steps"]:
                sbox = make_box(3.72, 0.56, stroke=s_stroke, fill=s_fill, stroke_width=1.6, radius=0.08)
                stxt = Text(label, font=FONT_MONO, font_size=11, weight="BOLD" if t_color != TEXT_WHITE else "NORMAL", color=t_color)
                stxt.move_to(sbox)
                steps_grp.add(VGroup(sbox, stxt))
            steps_grp.arrange(DOWN, buff=0.12)
            steps_grp.next_to(csub, DOWN, buff=0.18)

            badge_box = make_box(3.72, 0.42, stroke=spec["badge_color"], fill=CARD_BG, stroke_width=1.5, radius=0.08)
            badge_box.next_to(panel.get_bottom(), UP, buff=0.15)
            badge_txt = Text(spec["badge"], font=FONT_MONO, font_size=11, weight="BOLD", color=spec["badge_color"])
            badge_txt.move_to(badge_box)
            badge_grp = VGroup(badge_box, badge_txt)

            col_groups.append(VGroup(panel, ctitle, csub))
            col_steps.append(steps_grp)
            col_badges.append(badge_grp)

        foot_box = make_box(12.92, 0.96, stroke=CYAN, fill=CARD_BG, radius=0.12)
        foot_box.move_to([0.0, -2.72, 0])
        foot_t1 = Text(
            "Measured Synced 64 KiB PUT:  3.15x vs MinIO (run 43400978818)  |  262.3 MiB/s @ c=64, 4c (run 47664674400)",
            font=FONT_MONO,
            font_size=12,
            weight="BOLD",
            color=EMERALD,
        )
        foot_t2 = Text(
            "Default group-commit durability: PUT waits for fdatasync() before 200 OK; 1 pread() syscall on cold GET",
            font=FONT_SANS,
            font_size=12,
            color=TEXT_MUTED,
        )
        foot_t1.move_to(foot_box.get_center() + UP * 0.20)
        foot_t2.move_to(foot_box.get_center() + DOWN * 0.20)
        foot_grp = VGroup(foot_box, foot_t1, foot_t2)

        for cg, sg, bg in zip(col_groups, col_steps, col_badges):
            self.play(FadeIn(cg), run_time=0.35)
            self.play(FadeIn(sg[0]), FadeIn(sg[1]), FadeIn(sg[2]), FadeIn(sg[3]), lag_ratio=0.18, run_time=0.65)
            self.play(FadeIn(bg), run_time=0.25)

        self.play(
            Indicate(col_steps[0][2][1], color=CORAL),
            Indicate(col_steps[1][2][1], color=AMBER),
            Indicate(col_steps[2][2][1], color=EMERALD),
            Indicate(col_steps[2][3][1], color=CYAN),
            run_time=0.75,
        )
        self.play(FadeIn(foot_grp), run_time=0.55)
        self.play(Indicate(foot_t1, color=EMERALD), run_time=0.45)
        self.wait(1.0)


class FootprintComparisonScene(Scene):
    """Measured Binary & Distroless Container Footprint Comparison."""

    def _build_bar_panel(self, title: str, subtitle: str, center_x: float, border: str, rows: list[tuple[str, float, str, str]], max_val: float):
        panel = make_box(6.24, 3.85, stroke=border, fill=CARD_DARK)
        panel.move_to([center_x, 0.25, 0])
        ptitle = Text(title, font=FONT_SANS, font_size=16, weight="BOLD", color=border)
        ptitle.next_to(panel.get_top(), DOWN, buff=0.18)
        psub = Text(subtitle, font=FONT_MONO, font_size=10, color=TEXT_MUTED)
        psub.next_to(ptitle, DOWN, buff=0.07)

        max_bar_w = 2.85
        bar_h = 0.42
        row_y_start = 0.92
        row_step = 0.72
        bar_left_x = center_x - 1.46

        label_mobs = VGroup()
        bar_mobs = VGroup()
        val_mobs = VGroup()

        for idx, (store, val_mib, byte_note, col) in enumerate(rows):
            y = row_y_start - idx * row_step
            lbl = Text(store, font=FONT_SANS, font_size=13, weight="BOLD" if store == "AwanFS" else "NORMAL", color=EMERALD if store == "AwanFS" else TEXT_WHITE)
            lbl.move_to([center_x - 2.32, y, 0])
            label_mobs.add(lbl)

            track = make_box(max_bar_w, bar_h, stroke=BORDER_SLATE, fill=CARD_BG, stroke_width=1.0, radius=0.06)
            track.move_to([bar_left_x + max_bar_w / 2.0, y, 0])
            label_mobs.add(track)

            bar_w = max(0.16, max_bar_w * (val_mib / max_val))
            bar = make_box(bar_w, bar_h, stroke=col, fill=col, stroke_width=1.0, radius=0.06)
            bar.move_to([bar_left_x + bar_w / 2.0, y, 0])
            bar_mobs.add(bar)

            label_str = f"{val_mib:.1f} MiB ({byte_note})" if byte_note else f"{val_mib:.1f} MiB"
            vtxt = Text(label_str, font=FONT_MONO, font_size=11 if byte_note else 12, weight="BOLD" if store == "AwanFS" else "NORMAL", color=EMERALD if store == "AwanFS" else TEXT_WHITE)
            vtxt.move_to([bar_left_x + bar_w + 0.12 + vtxt.width / 2.0, y, 0])
            val_mobs.add(vtxt)

        return VGroup(panel, ptitle, psub), label_mobs, bar_mobs, val_mobs

    def construct(self):
        self.camera.background_color = BG_SLATE
        header = make_header(
            "Single-Binary & Container Footprint (Measured)",
            "Exact release binary & distroless container sizes from DX run 47694190287",
        )
        self.add(header)

        bin_rows = [
            ("AwanFS", 12.4, "Win 10.4 MiB", EMERALD),
            ("SeaweedFS", 46.4, "", CYAN),
            ("Garage", 66.2, "", AMBER),
            ("RustFS", 116.8, "", CORAL),
        ]
        img_rows = [
            ("AwanFS", 13.4, "distroless", EMERALD),
            ("Garage", 26.4, "", CYAN),
            ("RustFS", 128.6, "", AMBER),
            ("SeaweedFS", 269.6, "", CORAL),
        ]

        l_frame, l_labels, l_bars, l_vals = self._build_bar_panel(
            "Linux Release Binary (MiB)",
            "13,047,608 B (AwanFS) vs 122,476,523 B (RustFS)",
            -3.28,
            CYAN,
            bin_rows,
            116.8,
        )
        r_frame, r_labels, r_bars, r_vals = self._build_bar_panel(
            "Linux Container Image (MiB)",
            "14,068,643 B (AwanFS) vs 282,730,192 B (SeaweedFS)",
            3.28,
            EMERALD,
            img_rows,
            269.6,
        )

        why_box = make_box(12.80, 1.15, stroke=EMERALD, fill=CARD_BG, radius=0.12)
        why_box.move_to([0.0, -2.55, 0])
        why_t1 = Text(
            "Why 12.4 MiB binary / 13.4 MiB image?  (9.4x smaller binary vs RustFS · 20.1x smaller image vs SeaweedFS)",
            font=FONT_SANS,
            font_size=14,
            weight="BOLD",
            color=EMERALD,
        )
        why_t2 = Text(
            "Single static Rust binary · Zero GC · Zero embedded RocksDB/C++ DB or web console bloat · 64B ObjectMeta SoA",
            font=FONT_MONO,
            font_size=11,
            color=TEXT_WHITE,
        )
        why_t1.move_to(why_box.get_center() + UP * 0.22)
        why_t2.move_to(why_box.get_center() + DOWN * 0.22)
        why_grp = VGroup(why_box, why_t1, why_t2)

        self.play(FadeIn(l_frame), FadeIn(l_labels), FadeIn(r_frame), FadeIn(r_labels), run_time=0.6)
        self.play(
            *[GrowFromEdge(b, LEFT) for b in l_bars],
            FadeIn(l_vals),
            run_time=0.85,
        )
        self.play(
            *[GrowFromEdge(b, LEFT) for b in r_bars],
            FadeIn(r_vals),
            run_time=0.85,
        )
        self.play(Indicate(l_bars[0], color=EMERALD), Indicate(r_bars[0], color=EMERALD), run_time=0.55)
        self.play(FadeIn(why_grp), run_time=0.55)
        self.play(Indicate(why_t1, color=EMERALD), run_time=0.45)
        self.wait(1.0)


SCENES = {
    "arch-write-path.mp4": WritePathScene,
    "arch-columnar-index.mp4": ColumnarIndexScene,
    "arch-multipart-extents.mp4": MultipartExtentsScene,
    "arch-recovery-compaction.mp4": RecoveryCompactionScene,
    "arch-vs-vendors.mp4": VendorComparisonScene,
    "arch-footprint-comparison.mp4": FootprintComparisonScene,
}


def snap_background(arr: np.ndarray, tol: int = 6) -> np.ndarray:
    """Snap near-background H.264 pixels cleanly back to flat BG_RGB (#0f172a)."""
    diff = np.abs(arr.astype(np.int16) - np.array(BG_RGB, dtype=np.int16))
    mask = (diff[:, :, 0] <= tol) & (diff[:, :, 1] <= tol) & (diff[:, :, 2] <= tol)
    out = arr.copy()
    out[mask] = BG_RGB
    return out


def transcode_faststart_mp4(
    raw_mp4: pathlib.Path,
    out_mp4: pathlib.Path,
    width: int = 1920,
    height: int = 1080,
    fps: int = 30,
    crf: str = "20",
) -> tuple[int, int]:
    """Re-encode Manim MP4 to crisp H.264 yuv420p with +faststart and clean BG_RGB background."""
    frames: list[np.ndarray] = []
    with av.open(str(raw_mp4)) as in_container:
        for frame in in_container.decode(video=0):
            arr = snap_background(frame.to_ndarray(format="rgb24"))
            frames.append(arr)

    if not frames:
        raise RuntimeError(f"decoded 0 frames from {raw_mp4}")

    out_mp4.parent.mkdir(parents=True, exist_ok=True)
    with av.open(str(out_mp4), mode="w", options={"movflags": "+faststart"}) as out_container:
        stream = out_container.add_stream("libx264", rate=fps)
        stream.width = width
        stream.height = height
        stream.pix_fmt = "yuv420p"
        stream.options = {"crf": crf, "preset": "slow"}

        for arr in frames:
            vframe = av.VideoFrame.from_ndarray(arr, format="rgb24")
            for packet in stream.encode(vframe):
                out_container.mux(packet)
        for packet in stream.encode():
            out_container.mux(packet)

    return len(frames), out_mp4.stat().st_size


def render_scene(mp4_name: str, scene_cls: type[Scene], tmp_root: pathlib.Path) -> tuple[int, int]:
    scene_media = tmp_root / scene_cls.__name__
    scene_media.mkdir(parents=True, exist_ok=True)

    config.media_dir = str(scene_media)
    config.pixel_width = 1920
    config.pixel_height = 1080
    config.frame_rate = 30
    config.format = "mp4"
    config.save_as_gif = False
    config.write_to_movie = True
    config.background_color = BG_SLATE

    scene = scene_cls()
    scene.render()

    mp4s = [p for p in scene_media.rglob("*.mp4") if "partial_movie_files" not in p.parts]
    if not mp4s:
        raise RuntimeError(f"no rendered mp4 found for {scene_cls.__name__} in {scene_media}")
    out_mp4 = ASSETS_DIR / mp4_name
    return transcode_faststart_mp4(mp4s[0], out_mp4, width=1920, height=1080, fps=30, crf="20")


def main() -> int:
    parser = argparse.ArgumentParser(description="Render AwanFS Manim architecture MP4s")
    parser.add_argument(
        "--only",
        choices=sorted(SCENES.keys()),
        help="Render a single MP4 by filename",
    )
    args = parser.parse_args()

    selected = {args.only: SCENES[args.only]} if args.only else SCENES
    with tempfile.TemporaryDirectory(prefix="awan_manim_", ignore_cleanup_errors=True) as tmp:
        tmp_root = pathlib.Path(tmp)
        for mp4_name, scene_cls in selected.items():
            frames, size = render_scene(mp4_name, scene_cls, tmp_root)
            print(f"Rendered {mp4_name}: {frames} frames, {size:,} bytes ({size / 1024:.1f} KiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
