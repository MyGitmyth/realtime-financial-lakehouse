"""Real browser integration test; captures the completed scenario when requested."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen
from playwright.sync_api import sync_playwright, expect
ROOT=Path(__file__).resolve().parents[1]
URL="http://127.0.0.1:8765"
def main():
    with tempfile.TemporaryDirectory() as tmp:
        env={**os.environ,"WAREHOUSE_DB":str(Path(tmp)/"demo.sqlite3"),"ENABLE_OLLAMA":"0"}
        server=subprocess.Popen([sys.executable,"-m","uvicorn","financial_lakehouse.api:app","--host","127.0.0.1","--port","8765"],cwd=ROOT,env=env)
        try:
            for _ in range(100):
                try:
                    with urlopen(URL+"/health",timeout=1) as r:
                        if r.status==200:break
                except OSError:
                    if server.poll() is not None:raise RuntimeError("Demo server exited")
                    time.sleep(.1)
            else:raise RuntimeError("Demo server not healthy")
            with sync_playwright() as p:
                browser=p.chromium.launch(executable_path=os.getenv("CHROMIUM_EXECUTABLE"),args=["--no-sandbox"])
                page=browser.new_page(viewport={"width":1440,"height":1000},device_scale_factor=1)
                errors=[]
                page.on("pageerror",lambda exc:errors.append(str(exc)))
                page.goto(URL)
                page.get_by_role("button",name="1. Initial 1,900 events").click()
                expect(page.locator("#accepted")).to_have_text("1,900")
                page.get_by_role("button",name="2. Add 100 late events").click()
                expect(page.locator("#accepted")).to_have_text("2,000")
                page.get_by_role("button",name="3. Replay 2,000").click()
                expect(page.locator("#status")).to_contain_text("committed and reconciled")
                expect(page.locator("#batch")).to_contain_text("2000")
                page.get_by_role("button",name="4. Quarantine examples").click()
                expect(page.locator("#quarantine")).to_contain_text("event_id conflict")
                expect(page.locator("#net")).to_have_text("$560,570.00")
                expect(page.locator("#reconciled")).to_have_text("Passed")
                with page.expect_download() as download:
                 page.get_by_role("link",name="Export CSV").click()
                assert download.value.suggested_filename=="gold.csv"
                if os.getenv("BROWSER_SCREENSHOT"):
                    page.screenshot(path=os.environ["BROWSER_SCREENSHOT"],full_page=True,animations="disabled")
                page.set_viewport_size({"width":390,"height":844})
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"),"mobile overflow"
                assert not errors,errors
                browser.close()
            print("Browser scenario, screenshot, mobile overflow, and page-error checks passed.")
        finally:
            server.terminate();server.wait(timeout=10)
if __name__=="__main__":main()
