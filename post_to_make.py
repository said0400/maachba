#!/usr/bin/env python3
"""
Daily Facebook photo poster.

GitHub Actions chooses the image and the caption, keeps ALL state in
state.json and sends the post to a Make.com custom webhook. Make only
publishes to Facebook and answers with a confirmation.

Nothing is consumed (image index, shuffled queues, "last posted" markers)
until Make confirms the publication with a matching request_id.
"""

import os
import json
import random
import time
import uuid
import tempfile
from datetime import datetime
from urllib.parse import quote
from zoneinfo import ZoneInfo

import requests


# =========================================================
# SETTINGS
# =========================================================

def env_flag(name):
    return os.getenv(name, "").strip().lower() in ("1", "true", "yes")


TZ = ZoneInfo("Africa/Casablanca")

REPO = os.getenv("GITHUB_REPOSITORY", "").strip()
BRANCH = (
    os.getenv("POST_BRANCH")
    or os.getenv("GITHUB_REF_NAME")
    or "main"
).strip()
WEBHOOK_URL = os.getenv("MAKE_WEBHOOK_URL", "").strip()
WEBHOOK_API_KEY = os.getenv("MAKE_WEBHOOK_API_KEY", "").strip()

DRY_RUN = env_flag("DRY_RUN")      # show what would be posted, change nothing
FORCE_POST = env_flag("FORCE_POST")  # TEST ONLY: ignore "already posted today"

IMAGES_DIR = "images"
CAPTIONS_FILE = "captions.txt"
STATE_FILE = "state.json"

# Instagram needs JPEG, Facebook accepts all of these.
VALID_EXTS = (".jpg", ".jpeg", ".png", ".webp")

SCHEMA_VERSION = 2

# Retry policy. Worst case per run is about 10 minutes
# (4 attempts x ~105 s of timeouts + 200 s of waiting).
MAX_RETRIES = 4
RETRY_DELAYS = [20, 60, 120]
REQUEST_TIMEOUT = (15, 60)       # (connect, read) for the Make webhook
PREFLIGHT_TIMEOUT = (10, 20)     # for the image URL check

# Scheduled runs may publish only inside this Morocco-local window
# (minutes since midnight, end exclusive): 20:00 <= time < 23:00.
# It tolerates GitHub's cron delays and never posts late at night.
POST_WINDOW_START = 20 * 60
POST_WINDOW_END = 23 * 60

CORE_STATE_KEYS = [
    "phase",
    "current_index",
    "shuffled_queue",
    "last_posted",
    "caption_queue",
    "last_caption",
    "last_success_date",
    "pending_post",
]

# State that is applied only after Make confirms the publication.
COMMIT_KEYS = [
    "phase",
    "current_index",
    "shuffled_queue",
    "known_images",
    "last_posted",
    "caption_queue",
    "known_captions",
    "last_caption",
]

PENDING_KEYS = [
    "request_id",
    "image_name",
    "image_url",
    "caption",
    "mode",
    "created_date",
    "commit_state",
]


class PermanentError(RuntimeError):
    """An error that retrying cannot fix (bad URL, bad API key...)."""


# =========================================================
# UTILITIES
# =========================================================

def now_local():
    return datetime.now(TZ)


def today_local():
    return now_local().date().isoformat()


def redact(value):
    """Hide the webhook URL, its token and the API key from any text."""
    text = str(value)
    secrets = []

    if WEBHOOK_URL:
        secrets.append(WEBHOOK_URL)
        token = WEBHOOK_URL.rstrip("/").rsplit("/", 1)[-1]
        if len(token) >= 8:
            secrets.append(token)

    if len(WEBHOOK_API_KEY) >= 6:
        secrets.append(WEBHOOK_API_KEY)

    for secret in secrets:
        text = text.replace(secret, "[hidden]")

    return text


def log(message):
    print(redact(f"[{now_local().isoformat()}] {message}"), flush=True)


def warn(message):
    log(f"WARNING: {message}")
    print(f"::warning::{redact(message)}", flush=True)


def atomic_save_state(state):
    directory = os.path.dirname(os.path.abspath(STATE_FILE))

    fd, temp_path = tempfile.mkstemp(
        prefix="state_",
        suffix=".tmp",
        dir=directory
    )

    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())

        os.replace(temp_path, STATE_FILE)

    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


# =========================================================
# STATE
# =========================================================

def validate_pending(pending):
    problem = (
        "pending_post in state.json is malformed. If you are sure "
        "nothing was published, set it to null."
    )

    if not isinstance(pending, dict):
        raise RuntimeError(problem)

    for key in PENDING_KEYS:
        if key not in pending:
            raise RuntimeError(f"{problem} (missing: {key})")

    commit = pending["commit_state"]

    if not isinstance(commit, dict):
        raise RuntimeError(problem)

    for key in CORE_STATE_KEYS[:6]:
        if key not in commit:
            raise RuntimeError(f"{problem} (commit_state missing: {key})")


def load_state():
    if not os.path.exists(STATE_FILE):
        raise RuntimeError("state.json is missing.")

    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            state = json.load(f)
    except ValueError as exc:
        raise RuntimeError("state.json is not valid JSON.") from exc

    if not isinstance(state, dict):
        raise RuntimeError("state.json must contain a JSON object.")

    for key in CORE_STATE_KEYS:
        if key not in state:
            raise RuntimeError(
                f"state.json is missing required field: {key}"
            )

    # Fields added in schema 2: older files are upgraded transparently.
    state.setdefault("schema_version", SCHEMA_VERSION)
    state.setdefault("known_images", None)
    state.setdefault("known_captions", None)
    state.setdefault("last_request_id", None)

    if state["phase"] not in ("sequential", "random"):
        raise RuntimeError(
            f"Invalid phase in state.json: {state['phase']!r}"
        )

    index = state["current_index"]

    if isinstance(index, bool) or not isinstance(index, int) or index < 0:
        raise RuntimeError("current_index must be an integer >= 0.")

    for key in ("shuffled_queue", "caption_queue"):
        if not isinstance(state[key], list):
            raise RuntimeError(f"{key} must be a list.")

    for key in ("known_images", "known_captions"):
        if state[key] is not None and not isinstance(state[key], list):
            raise RuntimeError(f"{key} must be a list or null.")

    if state["pending_post"] is not None:
        validate_pending(state["pending_post"])

    return state


# =========================================================
# LOAD IMAGES
# =========================================================

def image_number(filename):
    return int(os.path.splitext(filename)[0])


def get_images():
    if not os.path.isdir(IMAGES_DIR):
        raise RuntimeError("images folder does not exist.")

    by_number = {}

    for filename in sorted(os.listdir(IMAGES_DIR)):
        path = os.path.join(IMAGES_DIR, filename)

        if not os.path.isfile(path):
            continue

        stem, ext = os.path.splitext(filename)

        if ext.lower() not in VALID_EXTS:
            continue

        if not (stem.isascii() and stem.isdigit()):
            warn(
                f"Ignoring image '{filename}': the name must be a "
                "number such as 12.jpg."
            )
            continue

        if os.path.getsize(path) == 0:
            warn(f"Ignoring empty image file '{filename}'.")
            continue

        number = int(stem)

        if number in by_number:
            raise RuntimeError(
                f"Duplicate image number {number}: "
                f"{by_number[number]} and {filename}."
            )

        by_number[number] = filename

    if not by_number:
        raise RuntimeError("No valid images found.")

    return [by_number[n] for n in sorted(by_number)]


# =========================================================
# LOAD CAPTIONS
# =========================================================

def get_captions():
    if not os.path.isfile(CAPTIONS_FILE):
        raise RuntimeError("captions.txt is missing.")

    # utf-8-sig removes the invisible BOM some Windows editors add.
    with open(CAPTIONS_FILE, "r", encoding="utf-8-sig") as f:
        lines = [line.strip() for line in f if line.strip()]

    # Remove duplicate lines while keeping their order.
    captions = list(dict.fromkeys(lines))

    if not captions:
        raise RuntimeError("No captions found.")

    return captions


# =========================================================
# RANDOM CYCLES (shared by images and captions)
# =========================================================

def shuffled_cycle(items, last_item):
    """A new shuffled cycle that does not start with last_item."""
    queue = list(items)
    random.shuffle(queue)

    if len(queue) > 1 and queue[0] == last_item:
        queue[0], queue[1] = queue[1], queue[0]

    return queue


def sync_queue(queue, known, current):
    """
    Bring a saved queue in line with the items that exist right now.

    - Deleted items (and duplicates) are removed from the queue.
    - Items that appeared since the queue was built (not in `known`)
      are inserted at random positions in the CURRENT cycle, so they
      are used once in this cycle instead of waiting for the next one.
    - `known` None means an older state file: every current item is
      treated as already known.
    """
    current_set = set(current)
    seen = set()
    cleaned = []

    for item in queue:
        if item in current_set and item not in seen:
            cleaned.append(item)
            seen.add(item)

    known_set = set(current) if known is None else set(known)

    for item in current:
        if item not in known_set and item not in seen:
            cleaned.insert(random.randint(0, len(cleaned)), item)
            seen.add(item)

    return cleaned, list(current)


# =========================================================
# SELECT IMAGE
# =========================================================

def pick_image(state, images):
    """Returns (image_name, state_fields_to_commit, mode)."""
    last_posted = state.get("last_posted")
    by_number = {image_number(img): img for img in images}

    if state["phase"] == "sequential":
        current_index = state["current_index"]

        next_number = next(
            (n for n in sorted(by_number) if n >= current_index),
            None
        )

        if next_number is not None:
            selected = by_number[next_number]

            return selected, {
                "phase": "sequential",
                "current_index": next_number + 1,
                "shuffled_queue": [],
                "known_images": state.get("known_images"),
                "last_posted": selected,
            }, "sequential"

        log("Sequential cycle finished: switching to random cycles.")
        queue, known = [], None

    else:
        queue = state["shuffled_queue"]
        known = state.get("known_images")

    queue, known = sync_queue(queue, known, images)

    if not queue:
        queue = shuffled_cycle(images, last_posted)

    selected = queue.pop(0)

    return selected, {
        "phase": "random",
        "current_index": state["current_index"],
        "shuffled_queue": queue,
        "known_images": known,
        "last_posted": selected,
    }, "random"


# =========================================================
# SELECT CAPTION
# =========================================================

def pick_caption(state, captions):
    queue, known = sync_queue(
        state["caption_queue"],
        state.get("known_captions"),
        captions
    )

    if not queue:
        queue = shuffled_cycle(captions, state.get("last_caption"))

    selected = queue.pop(0)

    return selected, queue, known


# =========================================================
# PENDING POST
# =========================================================

def build_pending(state, images, captions):
    image, image_fields, mode = pick_image(state, images)
    caption, caption_queue, known_captions = pick_caption(state, captions)

    commit_state = dict(image_fields)
    commit_state["caption_queue"] = caption_queue
    commit_state["known_captions"] = known_captions
    commit_state["last_caption"] = caption

    image_url = (
        "https://raw.githubusercontent.com/"
        f"{REPO}/{BRANCH}/{IMAGES_DIR}/{quote(image)}"
    )

    return {
        "request_id": f"{today_local()}-{uuid.uuid4().hex[:12]}",
        "image_name": image,
        "image_url": image_url,
        "caption": caption,
        "mode": mode,
        "created_date": today_local(),
        "created_at": now_local().isoformat(),
        "attempts": 0,
        "last_error": None,
        "commit_state": commit_state,
    }


# =========================================================
# MAKE WEBHOOK
# =========================================================

def check_image_url(url):
    """Make sure the image can really be downloaded from GitHub."""
    response = requests.get(url, stream=True, timeout=PREFLIGHT_TIMEOUT)

    try:
        status = response.status_code
        content_type = response.headers.get("Content-Type", "")
    finally:
        response.close()

    if status != 200:
        raise RuntimeError(
            f"Image URL is not reachable (HTTP {status}). The repository "
            "must be public and the image must be pushed to the branch."
        )

    if content_type.lower().startswith("text/"):
        raise RuntimeError(
            f"Image URL returned '{content_type}' instead of an image."
        )


def send_to_make(pending):
    check_image_url(pending["image_url"])

    payload = {
        "request_id": pending["request_id"],
        "image_url": pending["image_url"],
        "caption": pending["caption"],
        "image_name": pending["image_name"],
        "mode": pending["mode"],
        "date": pending["created_date"],
    }

    headers = {}

    if WEBHOOK_API_KEY:
        headers["x-make-apikey"] = WEBHOOK_API_KEY

    response = requests.post(
        WEBHOOK_URL,
        json=payload,
        headers=headers,
        timeout=REQUEST_TIMEOUT
    )

    status = response.status_code

    if status >= 400:
        body = redact(response.text)[:300]

        # 4xx errors (wrong URL, wrong API key...) will not fix themselves.
        if status < 500 and status not in (408, 429):
            raise PermanentError(
                f"Make rejected the request (HTTP {status}): {body}"
            )

        raise RuntimeError(f"Make returned HTTP {status}: {body}")

    try:
        data = response.json()
    except ValueError as exc:
        # Make answers with the plain text "Accepted" when the scenario
        # has no Webhook Response or did not reach it in time.
        raise RuntimeError(
            "Make did not return a JSON confirmation: "
            + redact(response.text)[:200]
        ) from exc

    if not isinstance(data, dict):
        raise RuntimeError("Make returned an unexpected response.")

    if data.get("status") == "failed":
        raise RuntimeError(
            "Make reported a publication failure: "
            + redact(data.get("error", ""))[:200]
        )

    if data.get("status") != "published":
        raise RuntimeError("Make did not confirm successful publication.")

    if data.get("request_id") != pending["request_id"]:
        raise RuntimeError("Confirmation request_id does not match.")

    return data


# =========================================================
# COMMIT SUCCESS
# =========================================================

def finalize_success(state):
    pending = state.get("pending_post")

    if not pending:
        raise RuntimeError("No pending post to finalize.")

    for key in COMMIT_KEYS:
        if key in pending["commit_state"]:
            state[key] = pending["commit_state"][key]

    # The day the publication really happened (a resumed post counts
    # for today, which keeps the backup run from posting again).
    state["last_success_date"] = today_local()
    state["last_request_id"] = pending["request_id"]
    state["schema_version"] = SCHEMA_VERSION
    state["pending_post"] = None

    atomic_save_state(state)

    log("Publication confirmed: " + pending["image_name"])


# =========================================================
# PUBLISH WITH RETRIES
# =========================================================

def publish_pending(state):
    pending = state["pending_post"]

    log(
        f"Publishing {pending['image_name']} "
        f"(request_id={pending['request_id']}, "
        f"earlier attempts: {pending.get('attempts', 0)})"
    )

    last_error = None
    made = 0

    for attempt in range(1, MAX_RETRIES + 1):
        made = attempt
        log(f"Attempt {attempt}/{MAX_RETRIES}")

        try:
            send_to_make(pending)

        except PermanentError as exc:
            last_error = exc
            log(f"Permanent error, not retrying: {exc}")
            break

        except Exception as exc:
            last_error = exc
            log(f"Attempt failed: {type(exc).__name__}: {str(exc)[:500]}")

            if attempt < MAX_RETRIES:
                delay = RETRY_DELAYS[min(attempt - 1, len(RETRY_DELAYS) - 1)]
                log(f"Waiting {delay} seconds before retrying.")
                time.sleep(delay)

            continue

        # Confirmed by Make. Finalizing happens OUTSIDE the try block so
        # a local error here can never trigger a second send.
        finalize_success(state)
        return True

    pending["attempts"] = int(pending.get("attempts") or 0) + made
    pending["last_error"] = redact(last_error)[:300]
    pending["last_attempt_at"] = now_local().isoformat()
    atomic_save_state(state)

    log(f"Publication failed. The pending post was kept: {redact(last_error)[:300]}")

    return False


# =========================================================
# SCHEDULE GUARD
# =========================================================

def schedule_guard():
    """
    Cron runs on UTC while the target time is Morocco-local. Since
    20 September 2026 Morocco is permanently on UTC+0, but the local time
    is still computed from the Africa/Casablanca time zone (never from a
    hard-coded offset), so a scheduled run that lands outside the
    Morocco-local posting window is ignored.
    """
    if os.getenv("GITHUB_EVENT_NAME", "") != "schedule":
        log("Manual run: time window bypassed.")
        return True

    local = now_local()
    minutes = local.hour * 60 + local.minute
    stamp = f"Morocco time {local:%H:%M} (UTC{local:%z})"

    if POST_WINDOW_START <= minutes < POST_WINDOW_END:
        log(f"Scheduled run accepted: {stamp}.")
        return True

    log(f"Scheduled run ignored: {stamp} is outside the 20:00-23:00 window.")
    return False


# =========================================================
# MAIN
# =========================================================

def main():
    if not REPO:
        raise RuntimeError("GITHUB_REPOSITORY is not configured.")

    if not WEBHOOK_URL and not DRY_RUN:
        raise RuntimeError("MAKE_WEBHOOK_URL secret is missing.")

    if not schedule_guard():
        return

    state = load_state()

    # One publication per day, whatever the number of runs.
    if state["last_success_date"] == today_local() and not FORCE_POST:
        log("A publication is already confirmed for today. Nothing to do.")
        return

    images = get_images()
    pending = state["pending_post"]

    if pending is not None and pending["image_name"] not in images:
        # Nothing was consumed for this post, so it is safe to drop it.
        warn(
            f"The pending image {pending['image_name']} no longer exists. "
            "Discarding the pending post and choosing a new one."
        )
        state["pending_post"] = None
        pending = None

        if not DRY_RUN:
            atomic_save_state(state)

    if pending is None:
        captions = get_captions()
        pending = build_pending(state, images, captions)
        state["pending_post"] = pending

        # Saved BEFORE sending, so a crash can never lose the choice.
        if not DRY_RUN:
            atomic_save_state(state)
    else:
        log("Resuming existing pending post: " + pending["image_name"])

    if DRY_RUN:
        log("DRY RUN - nothing is sent and nothing is saved.")
        log(f"Image  : {pending['image_name']} ({pending['mode']})")
        log(f"URL    : {pending['image_url']}")
        log(f"Caption: {pending['caption']}")
        check_image_url(pending["image_url"])
        log("Image URL is reachable. Dry run finished.")
        return

    if not publish_pending(state):
        raise RuntimeError(
            "Publication failed. The pending post has been preserved "
            "in state.json and will be resumed by the next run."
        )


if __name__ == "__main__":
    main()
