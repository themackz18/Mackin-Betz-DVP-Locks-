import os
import json
import logging
import pandas as pd
import numpy as np
from itertools import combinations
from datetime import datetime
from PIL import Image, ImageDraw, ImageFont
from collections import defaultdict

logger = logging.getLogger(__name__)

DATA_DIR = "data"
FALLBACK_CSV = os.getenv("FALLBACK_CSV", "data/fallback.csv")
APIFY_CSV   = os.getenv("APIFY_CSV", "data/apify_prizepicks.csv")

OUTPUT_JSON = "data/mackin_report.json"
OUTPUT_IMG  = "data/mackin_cheatsheet.png"

SIM_RUNS = 800
PAYOUTS = {2: 3, 3: 5, 4: 10, 5: 20, 6: 25}

# Season is regular season right now (Dec 2026) — keep mild adjustment
PLAYOFF_MULTIPLIER = 0.92

def load_prizepicks_lines():
    lines = {}
    if not os.path.exists(APIFY_CSV):
        logger.warning(f"Apify CSV not found: {APIFY_CSV}")
        return lines
    try:
        df = pd.read_csv(APIFY_CSV)
        logger.info(f"Loaded {len(df)} rows from Apify CSV")
        stat_map = {
            "POINTS": "PTS", "REBOUNDS": "REB", "ASSISTS": "AST",
            "PTS+REBS+ASTS": "PRA", "PRA": "PRA",
            "FANTASY SCORE": "FS", "FANTASY": "FS",
            "FIELD GOALS MADE": "FG", "FG MADE": "FG",
            "FIELD GOAL ATTEMPTS": "FGA", "FGA": "FGA",
            "DEFENSIVE REBOUNDS": "DREB", "DREB": "DREB",
            "DUNKS": "DUNKS", "DUNK": "DUNKS"
        }
        for _, row in df.iterrows():
            name = str(row.get("player_name", row.get("Name", ""))).strip()
            if not name:
                continue
            stat_raw = str(row.get("stat", row.get("market", ""))).upper().strip()
            stat = stat_map.get(stat_raw, stat_raw.replace(" ", "_").replace("+", ""))
            try:
                line = float(row.get("line", row.get("Line", 0)))
                if line > 0:
                    lines.setdefault(name, {})[stat] = line
            except Exception:
                continue
        logger.info(f"Extracted posted lines for {len(lines)} players")
        return lines
    except Exception as e:
        logger.error(f"Apify load error: {e}")
        return {}

def simulate_hit_rate(proj, line, std=3.1):
    if line <= 0:
        return 0.5
    sims = np.random.normal(proj, std, SIM_RUNS)
    return float(np.mean(sims > line))

def dvp_boost(dvp_rank):
    """L5_dvp_rank: lower number = softer matchup for the player."""
    try:
        r = float(dvp_rank)
    except Exception:
        return 1.0
    if r <= 5:
        return 1.06
    if r <= 10:
        return 1.03
    if r >= 25:
        return 0.96
    return 1.0

def get_matchup_grade(dvp_rank):
    try:
        r = float(dvp_rank)
    except Exception:
        return {"grade": "B", "color": "#f59e0b"}
    if r <= 5:
        return {"grade": "A+", "color": "#10b981"}
    if r <= 10:
        return {"grade": "A", "color": "#10b981"}
    if r <= 15:
        return {"grade": "B+", "color": "#f59e0b"}
    if r <= 22:
        return {"grade": "B", "color": "#f59e0b"}
    return {"grade": "C", "color": "#ef4444"}

def build_players(df, lines):
    players = []
    for _, r in df.iterrows():
        # Support both old and new column names
        first = str(r.get("first_name", "") or "").strip()
        last = str(r.get("last_name", "") or "").strip()
        name = f"{first} {last}".strip() if first or last else str(r.get("Name", "")).strip()
        if not name:
            continue

        team = str(r.get("team", r.get("Team", "N/A"))).strip()
        opp = str(r.get("opp", r.get("Opp", "N/A"))).strip()
        game_key = f"{team} vs {opp}"

        # DVP rank (lower = better matchup)
        dvp = float(r.get("L5_dvp_rank", r.get("DVP", 15.0)) or 15.0)

        # Projection base
        base_pts = float(r.get("ppg_projection", r.get("Projection", r.get("PTS", 0))) or 0)
        if base_pts <= 0:
            continue

        # Rough secondary stat estimates from points
        base_reb = float(r.get("REB", base_pts * 0.30) or base_pts * 0.30)
        base_ast = float(r.get("AST", base_pts * 0.24) or base_pts * 0.24)
        base_pra = base_pts + base_reb + base_ast
        base_fs  = base_pra * 1.05 + 2.5   # rough fantasy score

        stat_bases = {
            "PTS": min(base_pts, 38),
            "REB": min(base_reb, 16),
            "AST": min(base_ast, 14),
            "PRA": min(base_pra, 55),
            "FS":  min(base_fs, 52),
        }

        for stat, base_proj in stat_bases.items():
            if base_proj < 4:
                continue

            # Prefer real PrizePicks line when available
            posted = lines.get(name, {}).get(stat)
            line = posted if posted and posted > 0 else round(base_proj * 0.98, 1)

            proj = round(base_proj * PLAYOFF_MULTIPLIER * dvp_boost(dvp), 1)

            std = max(2.4, proj * 0.28)
            hit_rate = simulate_hit_rate(proj, line, std)
            edge = round(((proj - line) / line * 100) if line > 0 else 0, 1)

            confidence = min(9, max(1, int(hit_rate * 9 + 0.4)))
            if edge > 8:
                rec = "OVER"
            elif edge < -8:
                rec = "UNDER"
            else:
                rec = "EVEN"

            grade = get_matchup_grade(dvp)

            players.append({
                "name": name,
                "team": team,
                "opp": opp,
                "game": game_key,
                "stat": stat,
                "line": line,
                "proj": proj,
                "edge": edge,
                "hit_rate": round(hit_rate * 100, 1),
                "dvp": round(dvp, 1),
                "confidence": confidence,
                "recommended_pick": rec,
                "matchup_grade": grade
            })

    logger.info(f"Built {len(players)} props from {len(df)} rows")
    return players

def rank_props(players):
    overs = sorted(
        [p for p in players if p["edge"] >= 0],
        key=lambda x: (x["hit_rate"], x["edge"]),
        reverse=True
    )[:60]
    unders = sorted(
        [p for p in players if p["edge"] < 0],
        key=lambda x: x["edge"]
    )[:25]
    return overs, unders

def build_slips(players, size):
    candidates = sorted(
        players,
        key=lambda x: (x["hit_rate"], x["edge"]),
        reverse=True
    )[:18]
    slips = []
    for combo in combinations(candidates, size):
        names = [p["name"] for p in combo]
        if len(set(names)) < size:
            continue
        prob = 1.0
        for p in combo:
            prob *= (p["hit_rate"] / 100.0)
        payout = PAYOUTS.get(size, 10)
        ev = prob * payout
        slips.append({
            "players": names,
            "total_proj": round(sum(p["proj"] for p in combo), 1),
            "win_prob": round(prob * 100, 1),
            "ev": round(ev, 2)
        })
    return sorted(slips, key=lambda x: x["ev"], reverse=True)[:8]

def create_cheatsheet(top_over, top_under):
    img = Image.new("RGB", (1100, 980), (12, 10, 20))
    draw = ImageDraw.Draw(img)
    try:
        font_title = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 42)
        font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 24)
        small = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 20)
    except Exception:
        font_title = font = small = ImageFont.load_default()

    draw.text((50, 35), "MACKIN BETZ  •  DVP LOCKS", fill="#e7c35a", font=font_title)
    draw.text((50, 95), datetime.now().strftime("%B %d, %Y"), fill="#94a3b8", font=small)

    y = 160
    draw.text((50, y), "TOP OVERS", fill="#4ade80", font=font)
    y += 45
    for p in top_over[:11]:
        draw.text((50, y), f"{p['name'][:22]}  {p['stat']} O {p['line']}", fill="#e8e0f8", font=font)
        draw.text((720, y), f"{p['hit_rate']}%  conf {p['confidence']}", fill="#fcd34d", font=small)
        y += 38

    y += 30
    draw.text((50, y), "STRONG UNDERS", fill="#f87171", font=font)
    y += 45
    for p in top_under[:8]:
        draw.text((50, y), f"{p['name'][:22]}  {p['stat']} U {p['line']}", fill="#e8e0f8", font=font)
        draw.text((720, y), f"{p['hit_rate']}%  conf {p['confidence']}", fill="#fcd34d", font=small)
        y += 38

    os.makedirs(DATA_DIR, exist_ok=True)
    img.save(OUTPUT_IMG)

def run_daily_scrape():
    try:
        if not os.path.exists(FALLBACK_CSV):
            raise FileNotFoundError(f"{FALLBACK_CSV} missing")

        df = pd.read_csv(FALLBACK_CSV)
        logger.info(f"Loaded fallback.csv → {len(df)} rows | cols: {list(df.columns)[:8]}...")

        lines = load_prizepicks_lines()
        players = build_players(df, lines)

        if not players:
            logger.error("No players built — check column mapping")
            raise ValueError("Zero props generated from CSV")

        top_overs, top_unders = rank_props(players)

        game_groups = defaultdict(list)
        for p in top_overs:
            if p["hit_rate"] >= 62 and p["confidence"] >= 5:
                game_groups[p["game"]].append(p)

        same_game_p4 = [
            {
                "game": g,
                "alpha": sorted(ps, key=lambda x: x["hit_rate"], reverse=True)[:6]
            }
            for g, ps in game_groups.items() if len(ps) >= 3
        ]

        report = {
            "generated_at": datetime.now().isoformat(),
            "game_count": len(game_groups),
            "same_game_p4": same_game_p4[:10],
            "slips": {
                "2": build_slips(top_overs, 2),
                "3": build_slips(top_overs, 3),
                "4": build_slips(top_overs, 4),
                "5": build_slips(top_overs, 5),
            },
            "top_overs": top_overs,
            "top_unders": top_unders,
            "top_locks": [p for p in top_overs if p["confidence"] >= 7][:25],
            "value_plays": [p for p in top_overs if 4 <= p["confidence"] <= 6 and p["edge"] > 6][:15],
            "ev_unders": [p for p in top_unders if p["edge"] < -7][:12],
        }

        os.makedirs(DATA_DIR, exist_ok=True)
        with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

        try:
            create_cheatsheet(top_overs, top_unders)
        except Exception as img_err:
            logger.warning(f"Cheatsheet image failed (non-fatal): {img_err}")

        logger.info(f"✅ Report ready — {len(top_overs)} overs / {len(top_unders)} unders")
        return report

    except Exception as e:
        logger.error(f"run_daily_scrape failed: {e}", exc_info=True)
        raise
