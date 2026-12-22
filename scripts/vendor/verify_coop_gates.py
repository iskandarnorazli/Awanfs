#!/usr/bin/env python3
"""Deterministic gate verifier for Dual-Stack Co-Op (iskandar-stack + studio-stack).

Subcommands:
  verify_coop_gates.py verify-product --report-dir <dir> [--max-bot-flips 4] [--min-matches 50]
  verify_coop_gates.py verify-deep-spec --spec-file <path.json>
  verify_coop_gates.py verify-subagent-contract --contract-file <path.json>
  verify_coop_gates.py verify-parity-vectors --vectors-dir <dir> [--sdks rust,ts] [--require-resumable]
"""
from __future__ import annotations

import argparse
import json
import struct
import sys
from pathlib import Path
from typing import Any

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"

REQUIRED_SPEC_PILLARS = (
    "syntax_and_dx",
    "frontend_and_incremental_cas",
    "owned_middle_end_and_codegen",
    "runtime_storage_and_io",
    "stdlib_zero_unchecked_debt",
    "ui_graphics_and_shader_surface",
    "visual_inspector_and_playground",
)


class CoopGateError(RuntimeError):
    """Fail-closed Co-Op gate error with stable COOP-E-* diagnostic code."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"{code}: {message}")


def _load_json(path: Path, missing_code: str) -> dict[str, Any]:
    if not path.is_file():
        raise CoopGateError(missing_code, f"required file missing: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise CoopGateError(missing_code, f"invalid JSON in {path.name}: {exc}") from exc
    if not isinstance(data, dict):
        raise CoopGateError(missing_code, f"expected JSON object in {path.name}")
    return data


def _load_json_strict(path: Path, code: str) -> Any:
    if not path.is_file():
        raise CoopGateError(code, f"required file missing: {path}")
    dupes: list[str] = []

    def _pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in items:
            if k in out:
                dupes.append(k)
            out[k] = v
        return out

    try:
        data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_pairs)
    except json.JSONDecodeError as exc:
        raise CoopGateError(code, f"invalid JSON in {path.name}: {exc}") from exc
    if dupes:
        raise CoopGateError(code, f"duplicate JSON key(s) in {path.name}: {dupes}")
    return data


def _is_valid_code_scalar(val: Any) -> bool:
    if isinstance(val, bool):
        return False
    if isinstance(val, int):
        return True
    return isinstance(val, str) and bool(val.strip())


def _read_png_dimensions(path: Path) -> tuple[int, int]:
    if not path.is_file():
        raise CoopGateError("COOP-E-CONTACT-SHEET", f"mechanics contact sheet missing: {path}")
    raw = path.read_bytes()
    if len(raw) < 24 or raw[:8] != PNG_SIGNATURE or raw[12:16] != b"IHDR":
        raise CoopGateError("COOP-E-CONTACT-SHEET", f"{path.name}: invalid PNG header")
    width, height = struct.unpack(">II", raw[16:24])
    return int(width), int(height)


def verify_product_reports(
    report_dir: Path,
    max_bot_flips: int = 4,
    min_matches: int = 50,
    min_clients: int = 4,
    min_panels: int = 8,
) -> dict[str, Any]:
    """Verify L1-L5 Co-Op Product X-ray visibility and soak artifacts."""
    root = report_dir.resolve()
    asset_rep = _load_json(root / "asset_binding_report.json", "COOP-E-ASSET-PARITY")
    scene_rep = _load_json(root / "scene_inspector.json", "COOP-E-SCENE-SOCKET")
    soak_rep = _load_json(root / "soak_telemetry.json", "COOP-E-SOAK-INVARIANT")

    # L1: 1:1 Sim-to-Asset, Socket & Server Parity
    unmapped = asset_rep.get("unmapped") or []
    collapsed = asset_rep.get("collapsed_fallbacks") or []
    server_missing = asset_rep.get("server_missing") or []
    total_bound = int(asset_rep.get("total_bound", 0))
    if total_bound <= 0 or unmapped or collapsed or server_missing:
        raise CoopGateError(
            "COOP-E-ASSET-PARITY",
            f"L1 parity failed (total_bound={total_bound}, unmapped={unmapped}, "
            f"collapsed_fallbacks={collapsed}, server_missing={server_missing})",
        )

    # L2: Headless Render Draw-Graph & Socket Transform Oracle
    socket_violations = scene_rep.get("socket_violations") or []
    flip_mismatches = scene_rep.get("flip_mismatches") or []
    unrendered_proj = int(scene_rep.get("unrendered_projectiles", 0))
    states_inspected = int(scene_rep.get("states_inspected", 0))
    if states_inspected <= 0 or socket_violations or flip_mismatches or unrendered_proj > 0:
        raise CoopGateError(
            "COOP-E-SCENE-SOCKET",
            f"L2 draw-graph failed (states_inspected={states_inspected}, "
            f"socket_violations={socket_violations}, flip_mismatches={flip_mismatches}, "
            f"unrendered_projectiles={unrendered_proj})",
        )

    # L3 & L4: Single-Engine Behavioral Soak + Multi-Client Server Soak
    matches_soaked = int(soak_rep.get("matches_soaked", 0))
    crashes = int(soak_rep.get("crashes", 0))
    post_finish_events = int(soak_rep.get("post_finish_events", 0))
    bot_flips = int(soak_rep.get("max_bot_flips_per_40_ticks", 999))
    stuck_ratio = float(soak_rep.get("bot_stuck_ratio", 1.0))
    unused_mechanics = soak_rep.get("unused_mechanics") or []
    mp_clients = int(soak_rep.get("multiplayer_clients_soaked", 0))
    mp_hash_mismatches = int(soak_rep.get("multiplayer_hash_mismatches", 0))

    if (
        matches_soaked < min_matches
        or crashes > 0
        or post_finish_events > 0
        or bot_flips > max_bot_flips
        or stuck_ratio >= 0.05
        or unused_mechanics
        or mp_clients < min_clients
        or mp_hash_mismatches > 0
    ):
        raise CoopGateError(
            "COOP-E-SOAK-INVARIANT",
            f"L3/L4 soak failed (matches={matches_soaked}, crashes={crashes}, "
            f"post_finish_events={post_finish_events}, max_bot_flips={bot_flips}, "
            f"stuck_ratio={stuck_ratio:.4f}, unused_mechanics={unused_mechanics}, "
            f"mp_clients={mp_clients}, mp_hash_mismatches={mp_hash_mismatches})",
        )

    # L5: Event-Triggered Mechanics Contact Sheet
    strip_w, strip_h = _read_png_dimensions(root / "mechanics_strip.png")
    panels_captured = int(scene_rep.get("panels_captured", soak_rep.get("panels_captured", 0)))
    if strip_w < 800 or strip_h < 600 or panels_captured < min_panels:
        raise CoopGateError(
            "COOP-E-CONTACT-SHEET",
            f"L5 mechanics_strip.png invalid ({strip_w}x{strip_h}, panels_captured={panels_captured}, min={min_panels})",
        )

    return {
        "status": "PASS",
        "protocol": "co-op-product",
        "total_bound_assets": total_bound,
        "states_inspected": states_inspected,
        "matches_soaked": matches_soaked,
        "multiplayer_clients_soaked": mp_clients,
        "contact_sheet_size": [strip_w, strip_h],
        "panels_captured": panels_captured,
    }


def verify_deep_spec(spec_file: Path) -> dict[str, Any]:
    """Verify a 7-Pillar Co-Op Deep Spec & Wave-Planner manifest."""
    data = _load_json(spec_file.resolve(), "COOP-E-SPEC-PILLAR")
    pillars = data.get("pillars")
    if not isinstance(pillars, dict):
        raise CoopGateError("COOP-E-SPEC-PILLAR", "spec manifest missing 'pillars' object")

    missing_pillars = [
        p
        for p in REQUIRED_SPEC_PILLARS
        if not isinstance(pillars.get(p), dict) or len(pillars[p].get("decisions") or []) == 0
    ]
    if missing_pillars:
        raise CoopGateError(
            "COOP-E-SPEC-PILLAR",
            f"deep spec missing required populated pillars: {', '.join(missing_pillars)}",
        )

    kcda = data.get("keep_change_drop_add")
    if not isinstance(kcda, list) or len(kcda) == 0:
        raise CoopGateError("COOP-E-SPEC-POSTMORTEM", "keep_change_drop_add evidence table must be non-empty")
    for idx, row in enumerate(kcda):
        if not isinstance(row, dict) or not str(row.get("evidence", "")).strip():
            raise CoopGateError("COOP-E-SPEC-POSTMORTEM", f"keep_change_drop_add[{idx}] missing measured evidence citation")

    exps = data.get("falsifiable_experiments")
    if not isinstance(exps, list) or len(exps) == 0:
        raise CoopGateError("COOP-E-SPEC-EXPERIMENT", "requires >= 1 falsifiable Phase-0 EXP-* prototype benchmark")
    for idx, exp in enumerate(exps):
        if (
            not isinstance(exp, dict)
            or not str(exp.get("id", "")).startswith("EXP-")
            or not str(exp.get("command", "")).strip()
            or not str(exp.get("pass_threshold", "")).strip()
        ):
            raise CoopGateError(
                "COOP-E-SPEC-EXPERIMENT",
                f"falsifiable_experiments[{idx}] must include EXP-* id, command, and pass_threshold",
            )

    waves = data.get("waves")
    if not isinstance(waves, list) or len(waves) < 2:
        raise CoopGateError("COOP-E-SPEC-UNWIRED-WAVE", "wave ratchet requires >= 2 gated vertical waves")
    for idx, wave in enumerate(waves):
        if (
            not isinstance(wave, dict)
            or not str(wave.get("oracle_gate", "")).strip()
            or wave.get("zero_unchecked_debt") is not True
        ):
            raise CoopGateError(
                "COOP-E-SPEC-UNWIRED-WAVE",
                f"waves[{idx}] must define a non-empty oracle_gate and zero_unchecked_debt=true",
            )

    return {
        "status": "PASS",
        "protocol": "co-op-deep-spec",
        "pillars_verified": len(REQUIRED_SPEC_PILLARS),
        "postmortem_rows": len(kcda),
        "experiments": len(exps),
        "waves": len(waves),
    }


def verify_subagent_contract(contract_file: Path) -> dict[str, Any]:
    """Verify a Typed Subagent Seam Contract manifest (zero untyped prose delegation)."""
    data = _load_json(contract_file.resolve(), "COOP-E-SEAM-CONTRACT")
    entries = data.get("entrypoints")
    if not isinstance(entries, list) or len(entries) == 0:
        raise CoopGateError("COOP-E-SEAM-CONTRACT", "contract must define non-empty 'entrypoints' list")

    for idx, ep in enumerate(entries):
        if not isinstance(ep, dict):
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}] must be a JSON object")
        name = ep.get("name")
        in_keys = ep.get("input_keys")
        out_keys = ep.get("output_keys")
        err_codes = ep.get("error_codes")
        preserves = ep.get("preserves_state_keys")
        infallible = ep.get("infallible", False)

        if not isinstance(name, str) or not name.strip():
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}].name must be a non-empty string")
        if not isinstance(in_keys, list) or not in_keys or not all(isinstance(k, str) and k.strip() for k in in_keys):
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}].input_keys must be a non-empty list of strings")
        if not isinstance(out_keys, list) or not out_keys or not all(isinstance(k, str) and k.strip() for k in out_keys):
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}].output_keys must be a non-empty list of strings")
        if not isinstance(err_codes, list) or not all(isinstance(c, str) and c.strip() for c in err_codes):
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}].error_codes must be a list of strings")
        if len(err_codes) == 0 and infallible is not True:
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}] must declare error_codes or infallible=true")
        if not isinstance(preserves, bool):
            raise CoopGateError("COOP-E-SEAM-CONTRACT", f"entrypoints[{idx}].preserves_state_keys must be a boolean")

    return {
        "status": "PASS",
        "protocol": "subagent-seam-contract",
        "entrypoints_verified": len(entries),
    }


def verify_parity_vectors(
    vectors_dir: Path,
    sdks: list[str] | None = None,
    require_resumable: bool = False,
) -> dict[str, Any]:
    """Verify cross-language SDK parity fixtures (rpc_coverage, error_mapping, output_resume)."""
    root = vectors_dir.resolve()

    # 1. rpc_coverage.json: bidirectional 1:1 operation coverage across >= 2 SDKs
    cov = _load_json_strict(root / "rpc_coverage.json", "COOP-E-PARITY-COVERAGE")
    if not isinstance(cov, dict) or not cov:
        raise CoopGateError("COOP-E-PARITY-COVERAGE", "rpc_coverage.json must be a non-empty JSON object")

    if sdks is not None:
        expected_sdks = sorted({s.strip() for s in sdks if s.strip()})
    else:
        inferred: set[str] = set()
        for mapping in cov.values():
            if isinstance(mapping, dict):
                inferred.update(k for k in mapping.keys() if isinstance(k, str) and k.strip())
        expected_sdks = sorted(inferred)

    if len(expected_sdks) < 2:
        raise CoopGateError("COOP-E-PARITY-COVERAGE", f"cross-SDK parity requires >= 2 SDKs, found: {expected_sdks}")

    for op, mapping in cov.items():
        if not isinstance(op, str) or not op.strip() or not isinstance(mapping, dict):
            raise CoopGateError("COOP-E-PARITY-COVERAGE", f"operation {op!r} must map to an SDK method object")
        for sdk in expected_sdks:
            method = mapping.get(sdk)
            if not isinstance(method, str) or not method.strip():
                raise CoopGateError(
                    "COOP-E-PARITY-COVERAGE",
                    f"operation {op!r} missing non-empty method mapping for SDK {sdk!r}",
                )

    # 2. error_mapping.json: exact error classification & bidirectional retryability controls
    err_cases = _load_json_strict(root / "error_mapping.json", "COOP-E-PARITY-ERROR-MAP")
    if not isinstance(err_cases, list) or not err_cases:
        raise CoopGateError("COOP-E-PARITY-ERROR-MAP", "error_mapping.json must be a non-empty JSON array")

    retryable_true = 0
    retryable_false = 0
    for idx, case in enumerate(err_cases):
        if not isinstance(case, dict):
            raise CoopGateError("COOP-E-PARITY-ERROR-MAP", f"error_mapping[{idx}] must be an object")
        if not _is_valid_code_scalar(case.get("code")) or not isinstance(case.get("message"), str):
            raise CoopGateError("COOP-E-PARITY-ERROR-MAP", f"error_mapping[{idx}] requires valid 'code' and string 'message'")
        if "trailer" in case and not isinstance(case["trailer"], str):
            raise CoopGateError("COOP-E-PARITY-ERROR-MAP", f"error_mapping[{idx}].trailer must be a string")
        want = case.get("want")
        if not isinstance(want, dict):
            raise CoopGateError("COOP-E-PARITY-ERROR-MAP", f"error_mapping[{idx}].want must be an object")
        if (
            not isinstance(want.get("kind"), str)
            or not want["kind"].strip()
            or not _is_valid_code_scalar(want.get("code"))
            or not isinstance(want.get("retryable"), bool)
        ):
            raise CoopGateError(
                "COOP-E-PARITY-ERROR-MAP",
                f"error_mapping[{idx}].want must declare non-empty 'kind', valid 'code', and boolean 'retryable'",
            )
        if want["retryable"]:
            retryable_true += 1
        else:
            retryable_false += 1

    if retryable_true == 0 or retryable_false == 0:
        raise CoopGateError(
            "COOP-E-PARITY-ERROR-MAP",
            f"error_mapping.json must include both retryable=true ({retryable_true}) and retryable=false ({retryable_false}) controls",
        )

    # 3. output_resume.json: byte-offset resumable streaming invariants
    resume_path = root / "output_resume.json"
    resume_scenarios = 0
    if require_resumable or resume_path.is_file():
        scenarios = _load_json_strict(resume_path, "COOP-E-PARITY-RESUME")
        if not isinstance(scenarios, list) or not scenarios:
            raise CoopGateError("COOP-E-PARITY-RESUME", "output_resume.json must be a non-empty JSON array")

        seen_names: set[str] = set()
        has_resumed_success = False
        has_budget_exhaustion = False
        has_budget_reset = False
        has_non_retryable = False

        for idx, sc in enumerate(scenarios):
            if not isinstance(sc, dict):
                raise CoopGateError("COOP-E-PARITY-RESUME", f"output_resume[{idx}] must be an object")
            name = sc.get("name")
            if not isinstance(name, str) or not name.strip() or name in seen_names:
                raise CoopGateError("COOP-E-PARITY-RESUME", f"output_resume[{idx}] must have a unique non-empty 'name'")
            seen_names.add(name)

            attempts = sc.get("attempts")
            want = sc.get("want")
            if not isinstance(attempts, list) or not attempts or not isinstance(want, dict):
                raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} requires non-empty 'attempts' and 'want' object")

            out_off = 0
            err_off = 0
            stdout_parts: list[str] = []
            stderr_parts: list[str] = []
            delivered_exit_code: int | None = None
            expected_offsets: list[list[int]] = []
            zero_streak = 0
            max_zero_streak = 0
            had_zero_then_progress_then_zero = False
            saw_zero_before_progress = False
            saw_progress_after_zero = False

            for a_idx, att in enumerate(attempts):
                if not isinstance(att, dict):
                    raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} attempts[{a_idx}] must be an object")
                repeat = att.get("repeat", 1)
                if isinstance(repeat, bool) or not isinstance(repeat, int) or repeat < 1:
                    raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} attempts[{a_idx}].repeat must be int >= 1")
                msgs = att.get("messages", [])
                if not isinstance(msgs, list):
                    raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} attempts[{a_idx}].messages must be a list")
                end_obj = att.get("end")
                if not isinstance(end_obj, dict) or not end_obj or not (
                    end_obj.get("eof") is True
                    or end_obj.get("cancel") is True
                    or end_obj.get("close") is True
                    or _is_valid_code_scalar(end_obj.get("code"))
                ):
                    raise CoopGateError(
                        "COOP-E-PARITY-RESUME",
                        f"scenario {name!r} attempts[{a_idx}].end must specify eof/cancel/close=true or a valid 'code'",
                    )

                for _ in range(repeat):
                    expected_offsets.append([out_off, err_off])
                    made_progress = False
                    for msg in msgs:
                        if not isinstance(msg, dict):
                            raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} message must be an object")
                        extra_msg_keys = set(msg.keys()) - {"stdout", "stderr", "exit_code"}
                        if extra_msg_keys or not msg:
                            raise CoopGateError(
                                "COOP-E-PARITY-RESUME",
                                f"scenario {name!r} message must contain stdout/stderr/exit_code (got keys: {sorted(msg.keys())})",
                            )
                        if "stdout" in msg:
                            if not isinstance(msg["stdout"], str):
                                raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} stdout chunk must be a string")
                            stdout_parts.append(msg["stdout"])
                            chunk_len = len(msg["stdout"].encode("utf-8"))
                            out_off += chunk_len
                            if chunk_len > 0:
                                made_progress = True
                        if "stderr" in msg:
                            if not isinstance(msg["stderr"], str):
                                raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} stderr chunk must be a string")
                            stderr_parts.append(msg["stderr"])
                            chunk_len = len(msg["stderr"].encode("utf-8"))
                            err_off += chunk_len
                            if chunk_len > 0:
                                made_progress = True
                        if "exit_code" in msg:
                            ec = msg["exit_code"]
                            if isinstance(ec, bool) or not isinstance(ec, int):
                                raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} message exit_code must be an integer")
                            if delivered_exit_code is not None and delivered_exit_code != ec:
                                raise CoopGateError(
                                    "COOP-E-PARITY-RESUME",
                                    f"scenario {name!r} delivered conflicting exit_code values ({delivered_exit_code} vs {ec})",
                                )
                            delivered_exit_code = ec
                            made_progress = True
                    if made_progress:
                        if zero_streak > 0:
                            saw_zero_before_progress = True
                            saw_progress_after_zero = True
                        zero_streak = 0
                    else:
                        zero_streak += 1
                        max_zero_streak = max(max_zero_streak, zero_streak)
                        if saw_zero_before_progress and saw_progress_after_zero:
                            had_zero_then_progress_then_zero = True

            want_offsets = want.get("offsets")
            if want_offsets != expected_offsets:
                raise CoopGateError(
                    "COOP-E-PARITY-RESUME",
                    f"scenario {name!r} offset mismatch: want.offsets={want_offsets} != simulated={expected_offsets}",
                )

            has_exit = "exit_code" in want and not isinstance(want["exit_code"], bool) and isinstance(want["exit_code"], int)
            err_obj = want.get("error")
            if has_exit == (err_obj is not None):
                raise CoopGateError(
                    "COOP-E-PARITY-RESUME",
                    f"scenario {name!r} want must specify exactly one of integer 'exit_code' or 'error' object",
                )

            if has_exit:
                if delivered_exit_code is None or delivered_exit_code != want["exit_code"]:
                    raise CoopGateError(
                        "COOP-E-PARITY-RESUME",
                        f"scenario {name!r} want.exit_code={want['exit_code']} != delivered exit_code={delivered_exit_code}",
                    )
                if "stdout" in want and want["stdout"] != "".join(stdout_parts):
                    raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} want.stdout does not match delivered chunks")
                if "stderr" in want and want["stderr"] != "".join(stderr_parts):
                    raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} want.stderr does not match delivered chunks")
                if len(expected_offsets) >= 2 and any(o[0] > 0 or o[1] > 0 for o in expected_offsets[1:]):
                    has_resumed_success = True
                if had_zero_then_progress_then_zero:
                    has_budget_reset = True
            else:
                if delivered_exit_code is not None:
                    raise CoopGateError(
                        "COOP-E-PARITY-RESUME",
                        f"scenario {name!r} delivered exit_code={delivered_exit_code} but want expects error",
                    )
                if (
                    not isinstance(err_obj, dict)
                    or not isinstance(err_obj.get("kind"), str)
                    or not err_obj["kind"].strip()
                    or not _is_valid_code_scalar(err_obj.get("code"))
                    or not isinstance(err_obj.get("retryable"), bool)
                ):
                    raise CoopGateError("COOP-E-PARITY-RESUME", f"scenario {name!r} want.error missing kind/code/retryable")
                if "received" in err_obj:
                    rec = err_obj["received"]
                    if isinstance(rec, bool) or not isinstance(rec, int) or rec != out_off + err_off:
                        raise CoopGateError(
                            "COOP-E-PARITY-RESUME",
                            f"scenario {name!r} want.error.received={rec} != delivered bytes {out_off + err_off}",
                        )
                if err_obj["retryable"] and max_zero_streak >= 2:
                    has_budget_exhaustion = True
                if not err_obj["retryable"]:
                    has_non_retryable = True

        missing_controls = []
        if not has_resumed_success:
            missing_controls.append("resumed_nonzero_offset_success")
        if not has_budget_exhaustion:
            missing_controls.append("zero_progress_budget_exhaustion")
        if not has_budget_reset:
            missing_controls.append("progress_resets_retry_budget")
        if not has_non_retryable:
            missing_controls.append("permanent_non_retryable_error")
        if missing_controls:
            raise CoopGateError(
                "COOP-E-PARITY-RESUME",
                f"output_resume.json missing required conformance control scenarios: {', '.join(missing_controls)}",
            )
        resume_scenarios = len(scenarios)

    return {
        "status": "PASS",
        "protocol": "client-parity-vectors",
        "operations_verified": len(cov),
        "sdks": expected_sdks,
        "error_mapping_cases": len(err_cases),
        "output_resume_scenarios": resume_scenarios,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify Dual-Stack Co-Op Product & Deep-Spec Gates")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_prod = sub.add_parser("verify-product", help="Verify L1-L5 Co-Op Product soak and visibility artifacts")
    p_prod.add_argument("--report-dir", required=True, type=Path)
    p_prod.add_argument("--max-bot-flips", type=int, default=4)
    p_prod.add_argument("--min-matches", type=int, default=50)
    p_prod.add_argument("--min-clients", type=int, default=4)
    p_prod.add_argument("--min-panels", type=int, default=8)

    p_spec = sub.add_parser("verify-deep-spec", help="Verify 7-Pillar Co-Op Deep Spec & Wave-Planner manifest")
    p_spec.add_argument("--spec-file", required=True, type=Path)

    p_seam = sub.add_parser("verify-subagent-contract", help="Verify Typed Subagent Seam Contract manifest")
    p_seam.add_argument("--contract-file", required=True, type=Path)

    p_par = sub.add_parser("verify-parity-vectors", help="Verify cross-language SDK parity & resumable-streaming vectors")
    p_par.add_argument("--vectors-dir", required=True, type=Path)
    p_par.add_argument("--sdks", default="", help="Comma-separated required SDK keys (e.g. rust,ts,gdscript,dart)")
    p_par.add_argument("--require-resumable", action="store_true", help="Require output_resume.json in vectors-dir")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "verify-product":
            res = verify_product_reports(
                args.report_dir,
                max_bot_flips=args.max_bot_flips,
                min_matches=args.min_matches,
                min_clients=args.min_clients,
                min_panels=args.min_panels,
            )
        elif args.cmd == "verify-deep-spec":
            res = verify_deep_spec(args.spec_file)
        elif args.cmd == "verify-subagent-contract":
            res = verify_subagent_contract(args.contract_file)
        else:
            sdk_list = [s.strip() for s in args.sdks.split(",") if s.strip()] or None
            res = verify_parity_vectors(args.vectors_dir, sdks=sdk_list, require_resumable=args.require_resumable)
    except CoopGateError as exc:
        print(json.dumps({"status": "FAIL", "code": exc.code, "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
