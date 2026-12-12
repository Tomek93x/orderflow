"""Take README screenshots of a running instance (default http://localhost:8090).

Usage: python scripts/screenshots.py [base_url] [out_dir]
Needs Playwright with Chromium (``pip install -e ".[screenshots]" && playwright install chromium``;
or CHROMIUM_PATH pointing to an installed Chrome). Walks the demo as a guest, light and dark.
"""

import os
import sys
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8090"
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/screenshots")


def shot(page: Page, name: str, full: bool = False) -> None:
    page.screenshot(path=str(OUT / f"{name}.png"), full_page=full)
    print("saved", name)


def wait_text(page: Page, text: str, timeout: float = 40) -> None:
    end = time.time() + timeout
    while time.time() < end:
        if text in page.content():
            return
        time.sleep(0.5)
    print(f"warning: {text!r} not seen")


def run_scenario(page: Page, title: str) -> None:
    page.goto(BASE + "/na-zywo")
    page.get_by_role("button", name=title).first.click()
    page.wait_for_url("**/zamowienia/**")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        executable = os.environ.get("CHROMIUM_PATH")
        browser = p.chromium.launch(executable_path=executable or None)
        for scheme in ("light", "dark"):
            suffix = "" if scheme == "light" else "-dark"
            context = browser.new_context(
                viewport={"width": 1440, "height": 900}, color_scheme=scheme, device_scale_factor=1
            )
            page = context.new_page()
            page.goto(BASE + "/")
            shot(page, f"shop{suffix}")
            if scheme == "dark":
                run_scenario(page, "Duplikat zdarzenia")
                wait_text(page, "Potwierdzone")
                wait_text(page, "E-mail (symulowany)")
                time.sleep(1.5)
                shot(page, "order-duplicate-dark", full=True)
                context.close()
                continue
            page.get_by_role("button", name="Dodaj Klawiatura mechaniczna 75% do koszyka").click()
            time.sleep(0.6)
            shot(page, "cart-toast")
            page.goto(BASE + "/koszyk")
            page.get_by_text("Awaria płatności").first.click()
            shot(page, "cart", full=True)

            run_scenario(page, "Awaria płatności")
            wait_text(page, "Anulowane")
            wait_text(page, "E-mail (symulowany)")
            time.sleep(1.5)
            shot(page, "order-compensation", full=True)

            run_scenario(page, "Chwilowy błąd płatności")
            # Catch the diagram mid-flight: the retries take a few seconds.
            time.sleep(1.6)
            shot(page, "order-retry-live")
            wait_text(page, "Potwierdzone")

            page.goto(BASE + "/na-zywo")
            time.sleep(1.0)
            shot(page, "live", full=True)
            page.goto(BASE + "/jak-to-dziala")
            shot(page, "how-it-works", full=True)
            context.close()

        mobile = browser.new_context(
            viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True
        )
        page = mobile.new_page()
        page.goto(BASE + "/")
        shot(page, "mobile-shop")
        browser.close()


if __name__ == "__main__":
    main()
