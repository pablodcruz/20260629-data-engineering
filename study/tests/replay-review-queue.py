"""Check Review queue count, dashboard preview, and Smart Review in Chromium."""
import json
import os
import re
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

STUDY = Path(__file__).resolve().parent.parent
URL = "https://study-fixture.test/"
KEY = "de-study-lab-progress-v1"
APP = Path(os.environ.get("STUDY_APP_JS", STUDY / "js/app.js"))


def question(number, topic="spark"):
    return {"id": f"q{number}", "topic": topic, "difficulty": "foundational",
            "question": f"Fixture question {number}", "answers": ["Correct", "Incorrect"],
            "correct": 0, "explanation": "Fixture explanation"}


def check(browser, bank, progress=None):
    page = browser.new_page()
    files = {
        "": ("text/html", (STUDY / "index.html").read_text()),
        "css/styles.css": ("text/css", (STUDY / "css/styles.css").read_text()),
        "js/app.js": ("text/javascript", APP.read_text()),
        "questions/bank.js": ("text/javascript", "window.STUDY_QUESTIONS = " + json.dumps(bank)),
    }

    def serve(route):
        item = files.get(route.request.url.removeprefix(URL))
        if item:
            route.fulfill(content_type=item[0], body=item[1])
        else:
            route.abort()

    page.route("**/*", serve)
    if progress is not None:
        page.add_init_script(f"localStorage.setItem({json.dumps(KEY)}, {json.dumps(json.dumps(progress))})")
    page.goto(URL)
    return page


def verify(page, total, preview, review_total=None):
    page.locator('[data-view="dashboard"]').click()
    expect(page.locator("#dashboard-stats .stat-card").filter(has_text="Review queue").locator("strong")).to_have_text(str(total))
    expect(page.locator("#study-queue .result-item")).to_have_count(preview)
    page.locator('[data-view="home"]').click()
    page.locator('label.mode-card:has(input[value="review"])').click()
    count = total if review_total is None else review_total
    expect(page.locator("#available-count")).to_have_text(f"{count} matching question" + ("" if count == 1 else "s"))


def verify_results_retry(browser):
    bank = [question(i) for i in range(1, 5)]
    page = check(browser, bank)
    page.locator("#seed").fill("results-retry")
    page.locator("#question-count").select_option("all")
    page.locator("#start-button").click()
    missed = set()
    for i in range(4):
        if i < 3:
            missed.add(page.locator("#question-text").inner_text())
        choice = "Incorrect" if i < 3 else "Correct"
        page.get_by_role("button", name=re.compile(r"^[A-Z] " + choice + r"$")).click()
        page.locator('[data-confidence="3"]').click()
        page.locator("#submit-button").click()
        page.locator("#next-button").click()
    page.locator("#review-mistakes-button").click()
    correct_slots = []
    for _ in range(3):
        prompt = page.locator("#question-text").inner_text()
        assert prompt in missed, f"unexpected retry question: {prompt}"
        missed.remove(prompt)
        correct = page.get_by_role("button", name=re.compile(r"^[A-Z] Correct$"))
        correct_slots.append(correct.inner_text().strip()[0])
        correct.click()
        page.locator('[data-confidence="3"]').click()
        page.locator("#submit-button").click()
        page.locator("#next-button").click()
    expect(page.locator("#result-score")).to_have_text("100%")
    assert not missed
    assert len(set(correct_slots)) > 1, f"predictable retry positions: {correct_slots}"
    print(f"PASS: retry positions {correct_slots}, missed questions only, 100% with correct answers")
    page.close()


def main():
    with sync_playwright() as driver:
        browser = driver.chromium.launch(executable_path=os.environ.get("CHROMIUM_PATH") or None)
        for answer, confidence, expected in [("Correct", 2, 1), ("Correct", 3, 0), ("Incorrect", 3, 1)]:
            page = check(browser, [question(1)])
            page.locator("#start-button").click()
            page.get_by_role("button", name=re.compile(r"^[A-Z] " + re.escape(answer) + r"$")).click()
            page.locator(f'[data-confidence="{confidence}"]').click()
            page.locator("#submit-button").click()
            page.locator("#next-button").click()
            verify(page, expected, expected)
            if expected:
                page.locator("#start-button").click()
                expect(page.locator("#question-text")).to_have_text("Fixture question 1")
            page.close()
        bank = [question(i, "kafka" if i == 10 else "spark") for i in range(1, 11)]
        low = {"attempts": 1, "correct": 1, "wrong": 0, "confidenceTotal": 2}
        progress = {"sessions": [], "questions": {q["id"]: low for q in bank} | {"removed": low}}
        page = check(browser, bank, progress)
        verify(page, 10, 8)
        page.locator('#topic-filters label').filter(has_text="Kafka").click()
        expect(page.locator("#available-count")).to_have_text("9 matching questions")
        verify(page, 10, 8, review_total=9)
        page.close()
        verify_results_retry(browser)
        browser.close()
    print("PASS: Unsure, Confident, missed, preview limit, topic filter, removed questions")


if __name__ == "__main__":
    main()
