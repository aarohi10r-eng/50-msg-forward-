from __future__ import annotations

import asyncio
import json
import os
import random
import time
from datetime import datetime, timezone
from telethon import TelegramClient
from telethon.errors import FloodWaitError, FileReferenceExpiredError
from telethon.sessions import StringSession
from telethon.tl.types import InputPeerChannel

# ==========================================
# CONFIGURATION — READY FOR GITHUB & RAILWAY
# ==========================================
API_ID = int(os.getenv("API_ID", "39569901"))
API_HASH = os.getenv("API_HASH", "694625ce4df4368aa5b036467aa6547b")
SESSION_STRING = os.getenv(
    "SESSION_STRING",
    "1BVtsOGcBux8Zz6KdFYl29s-02YnL3f88Jzprlg4xqNhr9YhUVpfYEfFMONQMmR7Qcz8qx4KYbE8ynRsTwrZoM3G86zr4cUk-afemVpo-kUYX9AZFPrcwRXS-M07fCUvUsvYHYLBI96RKiCWh_d4tCqkOHOHsarfXE_EyGmtswEnHpezNcrzWCpQOGyMjcyJgDoi-OxSIb_9Jd7sJkhbfgRi49-5C7poXShvdMXPHEFlqa3VcUmUu1FLfa0Nzm21SvYhip7dbFKc-QCfKvMtlJ6DDbVpSq1Jo_B6aG7eNNgTqndz3dXTMNdUzVmd4eUo5QmFmui1tzo6GmfUkn5uQC-fGQI5oT8U=",
).strip()

# ALAG-ALAG SOURCES FOR MODE 1 AND MODE 2
DAILY_50_SOURCE = os.getenv("DAILY_50_SOURCE", "-1004448221220")
GAP_4H_SOURCE = os.getenv("GAP_6H_SOURCE", os.getenv("GAP_4H_SOURCE", "-1003925741167"))

# BEHAVIOR 1: DAILY 50 videos (bina tag ke)
DAILY_50_CHANNELS = [
    "-1003799991765",
]
DAILY_50_LIMIT = int(os.getenv("DAILY_50_LIMIT", "50"))
DAILY_50_POLL_SEC = int(os.getenv("DAILY_50_POLL_SEC", "300"))
DAILY_50_MSG_DELAY = float(os.getenv("DAILY_50_MSG_DELAY", "3.5"))

# BEHAVIOR 2: 25 videos per block + unique groups rotation (duplicate ID hataya gaya)
GAP_4H_CHANNELS = [
    "-1004393178481",
    "-1004485896730",
    "-1004487017859",
    "-1004401053514",
    "-1004359780097",
    "-1003719454749",
    "-1004440817972",
    "-1003954532467",
]
BLOCK_SIZE = int(os.getenv("BLOCK_SIZE", "25"))
ALWAYS_SAME_MSG_IDS = [1181, 1182]
BATCH_GAP_SECONDS = int(os.getenv("BATCH_GAP_SECONDS", str(4 * 3600)))
GAP_4H_POLL_SEC = int(os.getenv("GAP_6H_POLL_SEC", os.getenv("GAP_4H_POLL_SEC", "120")))
ALLOW_WRAP_AROUND = os.getenv("ALLOW_WRAP_AROUND", "false").lower() in ("1", "true", "yes")

# 0 = poori history scan
SCAN_BATCH_SIZE = int(os.getenv("SCAN_BATCH_SIZE", "0"))
MIN_MSG_DELAY = float(os.getenv("MIN_MSG_DELAY", "2.5"))
MAX_MSG_DELAY = float(os.getenv("MAX_MSG_DELAY", "4.5"))

STATE_FILE = os.getenv("STATE_FILE", "dual_video_forwarder_state.json")
STATE_PREFIX = "DUAL_FWD_STATE_V8:"
_state_lock = asyncio.Lock()
_conn_lock = asyncio.Lock()


def parse_chat_peer(peer):
    if isinstance(peer, int):
        return peer
    s = str(peer).strip()
    if s.lstrip("-").isdigit():
        return int(s)
    return s


def today_utc_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def is_video_message(msg) -> bool:
    if not msg:
        return False
    if msg.video:
        return True
    if msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video/"):
        return True
    return False


def format_target_label(peer_str: str, entity) -> str:
    title = getattr(entity, "title", None)
    if title:
        return f"{title} ({peer_str})"
    return str(peer_str)


async def ensure_connected(client: TelegramClient):
    async with _conn_lock:
        if not client.is_connected():
            await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("Session unauthorized hai; naya SESSION_STRING lagayein.")


async def reconnect_client(client: TelegramClient):
    async with _conn_lock:
        try:
            await client.disconnect()
        except Exception:
            pass
        await asyncio.sleep(2)
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("Session unauthorized hai; naya SESSION_STRING lagayein.")


def build_default_state(daily_keys: list[str], gap_keys: list[str]) -> dict:
    return {
        "daily_50": {
            key: {
                "date": today_utc_str(),
                "count_today": 0,
                "sent_msg_ids": [],
            }
            for key in daily_keys
        },
        "gap_4h": {
            key: {
                "batches_sent": 0,
                "sent_msg_ids": [],
                "last_batch_ts": 0.0,
                "last_sent_msg_id": 0,
            }
            for key in gap_keys
        },
        "gap_4h_global_cursor_id": 0,
        "gap_4h_global_sent_ids": [],
    }


def normalize_state(raw_data: dict, daily_keys: list[str], gap_keys: list[str]) -> dict:
    state = build_default_state(daily_keys, gap_keys)
    if not isinstance(raw_data, dict):
        return state

    d50 = raw_data.get("daily_50", {})
    if isinstance(d50, dict):
        for key in daily_keys:
            entry = d50.get(key)
            if isinstance(entry, dict):
                dt = entry.get("date", today_utc_str())
                cnt = int(entry.get("count_today", 0) or 0)
                if dt != today_utc_str():
                    dt = today_utc_str()
                    cnt = 0
                sent_ids = [
                    int(x) for x in entry.get("sent_msg_ids", [])
                    if isinstance(x, int) or str(x).isdigit()
                ]
                state["daily_50"][key] = {
                    "date": dt,
                    "count_today": cnt,
                    "sent_msg_ids": sent_ids[-20000:],
                }

    g4h = raw_data.get("gap_4h") or raw_data.get("gap_6h") or {}
    max_id_seen = int(raw_data.get("gap_4h_global_cursor_id", 0) or 0)
    global_sent = [
        int(x) for x in raw_data.get("gap_4h_global_sent_ids", [])
        if isinstance(x, int) or str(x).isdigit()
    ]

    if isinstance(g4h, dict):
        for key in gap_keys:
            entry = g4h.get(key)
            if isinstance(entry, dict):
                sent_ids = [
                    int(x) for x in entry.get("sent_msg_ids", [])
                    if isinstance(x, int) or str(x).isdigit()
                ]
                last_ts = float(entry.get("last_batch_ts", entry.get("last_sent_ts", 0.0)) or 0.0)
                last_mid = int(entry.get("last_sent_msg_id", 0) or 0)
                if sent_ids:
                    last_mid = max(last_mid, max(sent_ids))
                max_id_seen = max(max_id_seen, last_mid)
                global_sent.extend(sent_ids)
                state["gap_4h"][key] = {
                    "batches_sent": int(entry.get("batches_sent", entry.get("sent_count", 0)) or 0),
                    "sent_msg_ids": sent_ids[-20000:],
                    "last_batch_ts": last_ts,
                    "last_sent_msg_id": last_mid,
                }

    state["gap_4h_global_cursor_id"] = max_id_seen
    state["gap_4h_global_sent_ids"] = list(dict.fromkeys(global_sent))[-30000:]
    return state


def load_local_state(daily_keys: list[str], gap_keys: list[str]) -> dict | None:
    if not os.path.exists(STATE_FILE):
        return None
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return normalize_state(data, daily_keys, gap_keys)
    except Exception:
        return None


def save_local_state(state: dict):
    parent_dir = os.path.dirname(os.path.abspath(STATE_FILE))
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    tmp_path = f"{STATE_FILE}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp_path, STATE_FILE)


async def load_remote_state(client: TelegramClient, daily_keys: list[str], gap_keys: list[str]) -> dict | None:
    try:
        await ensure_connected(client)
        msgs = await client.get_messages("me", limit=30)
        for m in msgs:
            if m and m.message and m.message.startswith(STATE_PREFIX):
                payload = m.message[len(STATE_PREFIX):]
                data = json.loads(payload)
                return normalize_state(data, daily_keys, gap_keys)
    except Exception as e:
        print(f"[State Warning] Saved Messages se state load nahi ho paya: {e}")
    return None


async def save_remote_state(client: TelegramClient, state: dict):
    try:
        await ensure_connected(client)
        compact_state = {
            "daily_50": {
                k: {
                    "date": v["date"],
                    "count_today": v["count_today"],
                    "sent_msg_ids": v["sent_msg_ids"][-400:],
                }
                for k, v in state.get("daily_50", {}).items()
            },
            "gap_4h": {
                k: {
                    "batches_sent": v["batches_sent"],
                    "sent_msg_ids": v["sent_msg_ids"][-250:],
                    "last_batch_ts": v["last_batch_ts"],
                    "last_sent_msg_id": v.get("last_sent_msg_id", 0),
                }
                for k, v in state.get("gap_4h", {}).items()
            },
            "gap_4h_global_cursor_id": int(state.get("gap_4h_global_cursor_id", 0) or 0),
            "gap_4h_global_sent_ids": state.get("gap_4h_global_sent_ids", [])[-1200:],
        }
        text = STATE_PREFIX + json.dumps(compact_state, separators=(",", ":"))
        if len(text) > 4000:
            compact_state["gap_4h_global_sent_ids"] = compact_state["gap_4h_global_sent_ids"][-300:]
            for k in compact_state["gap_4h"]:
                compact_state["gap_4h"][k]["sent_msg_ids"] = compact_state["gap_4h"][k]["sent_msg_ids"][-50:]
            text = STATE_PREFIX + json.dumps(compact_state, separators=(",", ":"))

        old_msgs = await client.get_messages("me", limit=20)
        old_ids = [m.id for m in old_msgs if m and m.message and m.message.startswith(STATE_PREFIX)]
        await client.send_message("me", text)
        if old_ids:
            await client.delete_messages("me", old_ids)
    except Exception as e:
        print(f"[State Warning] Saved Messages me state save nahi ho paya: {e}")


async def persist_state(client: TelegramClient, state: dict, sync_remote: bool = False):
    save_local_state(state)
    if sync_remote:
        await save_remote_state(client, state)


async def resolve_entity_safe(client: TelegramClient, peer_str: str, label: str):
    await ensure_connected(client)
    parsed = parse_chat_peer(peer_str)
    try:
        return await client.get_entity(parsed)
    except Exception:
        pass

    if isinstance(parsed, int) and str(parsed).startswith("-100"):
        raw_str = str(parsed)[4:]
        if raw_str.isdigit():
            try:
                peer_obj = InputPeerChannel(channel_id=int(raw_str), access_hash=0)
                await client.get_messages(peer_obj, limit=1)
                return await client.get_entity(peer_obj)
            except Exception as e2:
                print(f"[Entity Warning] {label} ('{peer_str}') resolve nahi ho paya: {e2}")
                return None

    print(f"[Entity Warning] {label} ('{peer_str}') resolve nahi ho paya.")
    return None


async def fetch_source_videos(client: TelegramClient, source_entity, limit: int) -> list:
    await ensure_connected(client)
    if limit and limit > 0:
        messages = await client.get_messages(source_entity, limit=limit)
        vids = [m for m in reversed(messages) if is_video_message(m)]
    else:
        collected = []
        async for m in client.iter_messages(source_entity, reverse=True):
            if is_video_message(m):
                collected.append(m)
        vids = collected

    vids.sort(key=lambda m: m.id)
    return vids


async def send_without_tag(
    client: TelegramClient,
    target_entity,
    source_entity,
    msg_id: int,
    cached_msg=None,
    target_label: str = "",
):
    await ensure_connected(client)
    msg = cached_msg if cached_msg is not None else await client.get_messages(source_entity, ids=msg_id)
    if not msg or (not msg.media and not msg.message):
        print(f"[Skip] Source me Msg ID {msg_id} khali ya unavailable hai.")
        return False

    label = target_label or str(getattr(target_entity, "id", target_entity))
    refreshed = False
    reconnected = False

    while True:
        try:
            if msg.media:
                await client.send_message(
                    entity=target_entity,
                    file=msg.media,
                    message=msg.message or "",
                    formatting_entities=msg.entities,
                )
            else:
                await client.send_message(
                    entity=target_entity,
                    message=msg.message,
                    formatting_entities=msg.entities,
                )
            return True
        except FileReferenceExpiredError:
            if refreshed:
                return False
            refreshed = True
            msg = await client.get_messages(source_entity, ids=msg_id)
            if not msg:
                return False
        except FloodWaitError as fw:
            wait_time = int(fw.seconds) + 2
            print(f"[FloodWait] {label} par {wait_time}s wait kiya ja raha hai...")
            await asyncio.sleep(wait_time)
        except Exception as e:
            err_msg = str(e)
            print(f"[Error] {label} ko msg {msg_id} bhejne me error: {err_msg}")
            if "disconnected" in err_msg.lower() and not reconnected:
                reconnected = True
                try:
                    await reconnect_client(client)
                    continue
                except Exception as re_err:
                    print(f"[Reconnect Error] {re_err}")
            return False


def select_sequential_block(
    video_msgs: list,
    sent_ids: set[int],
    global_sent_ids: set[int],
    cursor_id: int,
    block_size: int,
    allow_wrap: bool,
) -> tuple[list, bool]:
    if not video_msgs or block_size <= 0:
        return [], False

    blocked = sent_ids | global_sent_ids

    after_cursor = [m for m in video_msgs if m.id > cursor_id and m.id not in blocked]
    if len(after_cursor) >= block_size:
        return after_cursor[:block_size], False

    before_cursor = [m for m in video_msgs if m.id <= cursor_id and m.id not in blocked]
    combined = after_cursor + before_cursor
    if combined:
        return combined[:block_size], False

    if not allow_wrap:
        return [], False

    wrapped_after = [m for m in video_msgs if m.id > cursor_id]
    wrapped_pool = wrapped_after if wrapped_after else video_msgs
    return wrapped_pool[:block_size], True


async def daily_50_worker(
    client: TelegramClient,
    daily_source_entity,
    daily_targets: list[tuple[str, object, str]],
    state: dict,
):
    if not daily_source_entity or not daily_targets:
        print("[Daily-50] Source ya target channel available nahi hai.")
        return

    while True:
        try:
            await ensure_connected(client)
            async with _state_lock:
                today = today_utc_str()
                changed = False
                for key, _, _ in daily_targets:
                    ch_st = state["daily_50"][key]
                    if ch_st.get("date") != today:
                        ch_st["date"] = today
                        ch_st["count_today"] = 0
                        changed = True
                if changed:
                    await persist_state(client, state, sync_remote=True)

            all_reached_limit = True
            for key, _, _ in daily_targets:
                async with _state_lock:
                    cur_cnt = int(state["daily_50"][key].get("count_today", 0) or 0)
                if cur_cnt < DAILY_50_LIMIT:
                    all_reached_limit = False
                    break

            if all_reached_limit:
                await asyncio.sleep(DAILY_50_POLL_SEC)
                continue

            video_msgs = await fetch_source_videos(client, daily_source_entity, SCAN_BATCH_SIZE)
            if not video_msgs:
                await asyncio.sleep(DAILY_50_POLL_SEC)
                continue

            for key, tgt_entity, label in daily_targets:
                async with _state_lock:
                    ch_st = state["daily_50"][key]
                    cur_count = int(ch_st.get("count_today", 0) or 0)
                    remaining = DAILY_50_LIMIT - cur_count
                    sent_set = set(ch_st["sent_msg_ids"])

                if remaining <= 0:
                    continue

                candidates = [m for m in video_msgs if m.id not in sent_set]
                if not candidates:
                    continue

                to_send = candidates[:remaining]
                sent_in_batch = 0
                for msg in to_send:
                    ok = await send_without_tag(
                        client, tgt_entity, daily_source_entity, msg.id, cached_msg=msg, target_label=label
                    )
                    if ok:
                        sent_in_batch += 1
                        async with _state_lock:
                            ch_st = state["daily_50"][key]
                            ch_st["count_today"] = int(ch_st.get("count_today", 0) or 0) + 1
                            if msg.id not in ch_st["sent_msg_ids"]:
                                ch_st["sent_msg_ids"].append(msg.id)
                            ch_st["sent_msg_ids"] = ch_st["sent_msg_ids"][-20000:]
                            cur_count = ch_st["count_today"]
                            reached_now = cur_count >= DAILY_50_LIMIT
                            await persist_state(client, state, sync_remote=(reached_now or sent_in_batch % 5 == 0))
                        if reached_now:
                            break
                    await asyncio.sleep(random.uniform(DAILY_50_MSG_DELAY, DAILY_50_MSG_DELAY + 2.0))

        except Exception as e:
            print(f"[Daily-50 Error] {e}")
            try:
                await reconnect_client(client)
            except Exception:
                pass

        await asyncio.sleep(DAILY_50_POLL_SEC)


async def gap_4h_worker(
    client: TelegramClient,
    gap_source_entity,
    gap_targets: list[tuple[str, object, str]],
    state: dict,
):
    if not gap_source_entity or not gap_targets:
        print("[4H-Seq] Source ya target channel/group available nahi hai.")
        return

    num_groups = len(gap_targets)

    while True:
        try:
            await ensure_connected(client)
            now_ts = time.time()
            video_msgs = await fetch_source_videos(client, gap_source_entity, SCAN_BATCH_SIZE)

            if not video_msgs and not ALWAYS_SAME_MSG_IDS:
                await asyncio.sleep(GAP_4H_POLL_SEC)
                continue

            did_send_any_batch = False

            for group_idx, (key, tgt_entity, label) in enumerate(gap_targets):
                async with _state_lock:
                    ch_st = state["gap_4h"][key]
                    last_batch_ts = float(ch_st.get("last_batch_ts", 0.0) or 0.0)
                    batch_num = int(ch_st.get("batches_sent", 0) or 0)
                    sent_set = set(ch_st.get("sent_msg_ids", []))
                    global_sent_set = set(state.get("gap_4h_global_sent_ids", []))
                    cursor_id = int(state.get("gap_4h_global_cursor_id", 0) or 0)

                if last_batch_ts > 0 and (now_ts - last_batch_ts) < BATCH_GAP_SECONDS:
                    continue

                selected_block, wrapped = select_sequential_block(
                    video_msgs=video_msgs,
                    sent_ids=sent_set,
                    global_sent_ids=global_sent_set,
                    cursor_id=cursor_id,
                    block_size=BLOCK_SIZE,
                    allow_wrap=ALLOW_WRAP_AROUND,
                )

                if not selected_block:
                    print(f"[4H-Seq Skip] {label}: Naye unseen videos nahi bache (ALLOW_WRAP_AROUND={ALLOW_WRAP_AROUND}).")
                    continue

                sent_ids_in_batch = []
                sent_any = False

                for msg in selected_block:
                    ok = await send_without_tag(
                        client, tgt_entity, gap_source_entity, msg.id, cached_msg=msg, target_label=label
                    )
                    if ok:
                        sent_any = True
                        sent_ids_in_batch.append(msg.id)
                    await asyncio.sleep(random.uniform(MIN_MSG_DELAY, MAX_MSG_DELAY))

                for same_mid in ALWAYS_SAME_MSG_IDS:
                    ok = await send_without_tag(
                        client, tgt_entity, gap_source_entity, same_mid, target_label=label
                    )
                    if ok:
                        sent_any = True
                    await asyncio.sleep(random.uniform(MIN_MSG_DELAY, MAX_MSG_DELAY))

                if sent_any:
                    did_send_any_batch = True
                    async with _state_lock:
                        ch_st = state["gap_4h"][key]
                        ch_st["batches_sent"] = int(ch_st.get("batches_sent", 0) or 0) + 1
                        g_sent = state.setdefault("gap_4h_global_sent_ids", [])
                        for mid in sent_ids_in_batch:
                            if mid not in ch_st["sent_msg_ids"]:
                                ch_st["sent_msg_ids"].append(mid)
                            if mid not in g_sent:
                                g_sent.append(mid)
                        ch_st["sent_msg_ids"] = ch_st["sent_msg_ids"][-20000:]
                        state["gap_4h_global_sent_ids"] = g_sent[-30000:]
                        if sent_ids_in_batch:
                            max_batch_id = max(sent_ids_in_batch)
                            ch_st["last_sent_msg_id"] = max(int(ch_st.get("last_sent_msg_id", 0) or 0), max_batch_id)
                            state["gap_4h_global_cursor_id"] = max(
                                int(state.get("gap_4h_global_cursor_id", 0) or 0),
                                max_batch_id,
                            )
                        ch_st["last_batch_ts"] = time.time()
                        await persist_state(client, state, sync_remote=False)
                    print(f"[4H-Seq Done] {label} (Group {group_idx + 1}/{num_groups}) | Batch #{batch_num + 1}")

            if did_send_any_batch:
                async with _state_lock:
                    await persist_state(client, state, sync_remote=True)

        except Exception as e:
            print(f"[4H-Seq Error] {e}")
            try:
                await reconnect_client(client)
            except Exception:
                pass

        await asyncio.sleep(GAP_4H_POLL_SEC)


async def run_dual_forwarder():
    if not API_ID or not API_HASH or not SESSION_STRING:
        raise ValueError("Kripya API_ID, API_HASH aur SESSION_STRING configure karein.")

    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
    await client.start()
    await client.get_dialogs()

    daily_source_entity = await resolve_entity_safe(client, DAILY_50_SOURCE, "DAILY_50_SOURCE")
    gap_source_entity = await resolve_entity_safe(client, GAP_4H_SOURCE, "GAP_4H_SOURCE")

    daily_targets = []
    for ch in DAILY_50_CHANNELS:
        key = str(ch).strip()
        ent = await resolve_entity_safe(client, key, f"DAILY_50_CHANNEL {key}")
        if ent is not None:
            daily_targets.append((key, ent, format_target_label(key, ent)))

    seen_gap = set()
    gap_targets = []
    for ch in GAP_4H_CHANNELS:
        key = str(ch).strip()
        if key in seen_gap:
            continue
        seen_gap.add(key)
        ent = await resolve_entity_safe(client, key, f"GAP_4H_CHANNEL {key}")
        if ent is not None:
            gap_targets.append((key, ent, format_target_label(key, ent)))

    daily_keys = [k for k, _, _ in daily_targets]
    gap_keys = [k for k, _, _ in gap_targets]

    local_st = load_local_state(daily_keys, gap_keys)
    remote_st = await load_remote_state(client, daily_keys, gap_keys)

    if local_st is not None and remote_st is not None:
        state = local_st
        merged_global = list(
            dict.fromkeys(
                remote_st.get("gap_4h_global_sent_ids", [])
                + local_st.get("gap_4h_global_sent_ids", [])
            )
        )
        for k in gap_keys:
            r_entry = remote_st["gap_4h"][k]
            l_entry = local_st["gap_4h"][k]
            merged_ids = list(
                dict.fromkeys(r_entry.get("sent_msg_ids", []) + l_entry.get("sent_msg_ids", []))
            )
            merged_global.extend(merged_ids)
            state["gap_4h"][k] = {
                "batches_sent": max(int(r_entry.get("batches_sent", 0) or 0), int(l_entry.get("batches_sent", 0) or 0)),
                "sent_msg_ids": merged_ids[-20000:],
                "last_batch_ts": max(float(r_entry.get("last_batch_ts", 0.0) or 0.0), float(l_entry.get("last_batch_ts", 0.0) or 0.0)),
                "last_sent_msg_id": max(int(r_entry.get("last_sent_msg_id", 0) or 0), int(l_entry.get("last_sent_msg_id", 0) or 0)),
            }
        state["gap_4h_global_sent_ids"] = list(dict.fromkeys(merged_global))[-30000:]
        state["gap_4h_global_cursor_id"] = max(
            int(local_st.get("gap_4h_global_cursor_id", 0) or 0),
            int(remote_st.get("gap_4h_global_cursor_id", 0) or 0),
        )
    elif remote_st is not None:
        state = remote_st
    elif local_st is not None:
        state = local_st
    else:
        state = build_default_state(daily_keys, gap_keys)

    async with _state_lock:
        await persist_state(client, state, sync_remote=True)

    try:
        await asyncio.gather(
            daily_50_worker(client, daily_source_entity, daily_targets, state),
            gap_4h_worker(client, gap_source_entity, gap_targets, state),
        )
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(run_dual_forwarder())
