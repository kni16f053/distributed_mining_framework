"""
Example user-owned parse function for Forvo.
"""

from __future__ import annotations

import os
import time
from typing import Any, Dict, List, Optional

from playwright.sync_api import sync_playwright


_REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
}


def parse(word: str) -> Dict[str, Any]:
    word = (word or "").strip()
    if not word:
        return {"word": "", "gender": None, "audio_urls": [], "error": "empty word"}

    headless = os.getenv("HEADLESS", "1") != "0"
    base_url = (os.getenv("BASE_URL") or "https://ru.forvo.com/").rstrip("/") + "/"

    audio_urls: List[str] = []
    gender: Optional[str] = None

    # Playwright/Chromium can occasionally crash in containers (SIGSEGV, etc.).
    # User-owned parser is responsible for handling this and returning a stable JSON response.
    launch_attempts = int(os.getenv("BROWSER_LAUNCH_ATTEMPTS", "3") or "3")
    launch_sleep_seconds = float(os.getenv("BROWSER_LAUNCH_SLEEP_SECONDS", "1.0") or "1.0")

    last_launch_error: Optional[str] = None

    with sync_playwright() as pw:
        browser = None
        for attempt in range(1, launch_attempts + 1):
            try:
                browser = pw.chromium.launch(headless=headless)
                last_launch_error = None
                break
            except Exception as e:
                last_launch_error = str(e)
                if attempt < launch_attempts:
                    time.sleep(launch_sleep_seconds)

        if browser is None:
            return {
                "word": word,
                "gender": None,
                "audio_urls": [],
                "error": f"browser_launch_failed: {last_launch_error or 'unknown'}",
            }

        context = browser.new_context(
            viewport={"width": 1920, "height": 1080},
            user_agent=_REQUEST_HEADERS["User-Agent"],
        )
        page = context.new_page()

        def on_request(request) -> None:
            if request.method == "GET" and "audio12" in request.url:
                audio_urls.append(request.url)

        page.on("request", on_request)

        try:
            try:
                page.goto(f"{base_url}word/{word}/#en", timeout=5000)
            except Exception:
                pass
            try:
                page.click('button:has-text("СОГЛАСЕН")', timeout=3000)
            except Exception:
                pass

            try:
                page.wait_for_selector(".pronunciations-list", timeout=1000)
            except Exception:
                return {"word": word, "gender": None, "audio_urls": [], "error": "404"}

            try:
                page.wait_for_selector(
                    ".pronunciations-list.pronunciations-list-en_uk", timeout=1000
                )
            except Exception:
                return {"word": word, "gender": None, "audio_urls": [], "error": "NO_UK"}

            uk_block = page.query_selector(".pronunciations-list.pronunciations-list-en_uk")
            if not uk_block:
                return {"word": word, "gender": None, "audio_urls": [], "error": "NO_UK_BLOCK"}

            items = uk_block.query_selector_all("li.pronunciation.en_uk")
            if not items:
                return {"word": word, "gender": None, "audio_urls": [], "error": "NO_PRONUNCIATIONS"}

            items = items[:4]

            for item in items:
                span = item.query_selector("span.from")
                if span:
                    speaker_info = span.inner_text()
                    s = speaker_info.lower()
                    if "женщина" in s or "female" in s:
                        gender = "f"
                    elif "мужчина" in s or "male" in s:
                        gender = "m"
                    else:
                        gender = "unknown"

                play = item.query_selector("div.play.icon-size-xl")
                if play is not None:
                    play.click()
                    time.sleep(0.5)

        finally:
            try:
                page.remove_listener("request", on_request)
            except Exception:
                pass
            context.close()
            browser.close()

    if not audio_urls:
        return {"word": word, "gender": gender, "audio_urls": [], "error": "no audio urls"}

    return {"word": word, "gender": gender or "unknown", "audio_urls": audio_urls, "error": None}

