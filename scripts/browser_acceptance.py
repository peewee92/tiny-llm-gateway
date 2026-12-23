"""Chromium smoke test; Playwright is a test-host tool, not an app dependency."""
import argparse
import json
import time

from playwright.sync_api import expect, sync_playwright


def test(url):
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        errors = []
        pages = [
            browser.new_context(viewport={"width": width, "height": 850}).new_page()
            for width in (1280, 385)
        ]
        for page in pages:
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(url)
            expect(page.locator("#status")).to_have_text("会话已就绪。")
            expect(page.locator("#balance")).to_have_text("100")
            assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")

        def click(p, action, status=None):
            p.locator("#" + action).click()
            if status:
                expect(p.locator("#status")).to_contain_text(status)
            if action != "stream":
                expect(p.locator("#send")).to_be_enabled()

        def records(p, action):
            click(p, action)
            return json.loads(p.locator("#records").inner_text())

        a, b = pages
        # Avoid crossing a fixed minute boundary during the deliberate burst.
        second = time.time() % 60
        if second > 45:
            time.sleep(61 - second)
        click(a, "send", "HTTP 200")
        expect(a.locator("#balance")).to_have_text("99")
        assert records(b, "requests")["items"] == []
        assert records(b, "ledger")["items"] == []
        expect(b.locator("#balance")).to_have_text("100")
        print("desktop/mobile: isolated history, ledger, and balances")
        click(a, "failover", "mock-fallback · 尝试 2 次")
        expect(a.locator("#balance")).to_have_text("98")
        click(a, "blocked", "400")
        expect(a.locator("#status")).to_contain_text("content_blocked")
        expect(a.locator("#balance")).to_have_text("98")
        click(a, "stream")
        expect(a.locator("#response")).to_have_text("这是本地模拟回复。")
        click(a, "stop", "已停止生成")
        for _ in range(8):
            if records(a, "summary")["cancelled_count"] == 1:
                break
            time.sleep(0.2)
        else:
            raise AssertionError("499 was not persisted")
        row = next(r for r in records(a, "requests")["items"] if r["status_code"] == 499)
        assert row["usage_status"] == "unknown"
        assert row["prompt_tokens"] is row["completion_tokens"] is None
        ledger = records(a, "ledger")
        refund = next(r for r in ledger["items"] if r["request_id"] == row["request_id"])
        assert refund["entry_type"] == "refund" and refund["delta"] == 5
        assert refund["balance_after"] == 98
        expect(a.locator("#next")).to_be_enabled()
        click(a, "next")
        second_ledger = json.loads(a.locator("#records").inner_text())
        assert second_ledger["items"] and not second_ledger["next_cursor"]
        print("stream: HTTP 499, null usage, +5 refund; ledger pagination")
        click(a, "limit", "429")
        expect(a.locator("#status")).to_contain_text("rate_limited")
        first_page = records(a, "requests")
        assert len(first_page["items"]) == 5 and first_page["next_cursor"]
        click(a, "next")
        second_page = json.loads(a.locator("#records").inner_text())
        assert second_page["items"]
        assert not ({r["request_id"] for r in first_page["items"]}
                    & {r["request_id"] for r in second_page["items"]})
        click(b, "send", "HTTP 200")
        expect(b.locator("#balance")).to_have_text("99")
        click(a, "quota", "mock-degraded")
        expect(a.locator("#balance")).to_have_text("100")
        assert records(a, "ledger")["items"] == []
        report = records(a, "summary")
        assert report["degraded_mock_count"] == 1
        click(a, "copy", "不包含会话密钥")
        expect(a.locator("#records")).to_contain_text("YOUR_VIRTUAL_KEY")
        assert not errors, errors
        print("400 block, 429 RPM, cursor pages, independent zero-quota mock, curl example and summary")
        browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:18080")
    test(parser.parse_args().url)
