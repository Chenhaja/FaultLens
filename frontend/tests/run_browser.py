"""复用产品测试环境运行浏览器，不替换 HTTP、业务或 Worker。"""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests"))
from test_conversation_http import Harness  # noqa: E402


def run() -> None:
    """启动隔离产品环境，逐个外部模型场景执行浏览器验收。

    Raises:
        subprocess.CalledProcessError: 任一浏览器场景不通过。
        AssertionError: 实际模型调用或敏感字段检查不符合预期。
    """
    os.environ.setdefault("PGPASSFILE", str(Path.home() / ".pgpass"))
    with tempfile.TemporaryDirectory(prefix="faultlens-browser-") as directory:
        app = Harness(Path(directory))
        try:
            app.start(worker=True)
            env = dict(os.environ, FAULTLENS_BROWSER_URL=app.origin,
                       FAULTLENS_AUTH_USER=app.env["FAULTLENS_AUTH_USER"],
                       FAULTLENS_AUTH_PASSWORD=app.env["FAULTLENS_AUTH_PASSWORD"])
            cli = ROOT / "frontend/node_modules/@playwright/test/cli.js"
            config = ROOT / "frontend/playwright.config.ts"
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "刷新后读取"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 1, "刷新或页面交互导致重复模型请求"
            assert app.calls[0]["body"]["messages"][-1]["content"] == "请简要介绍可观测性"
            app.reply = {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": None}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "缺失必要回答"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 2, "失败被隐式重试或刷新重新调用了模型"
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "保留草稿"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 2, "断网后出现自动补发"
            app.reply = {"choices": [{"finish_reason": "stop", "message": {
                "role": "assistant", "content": '<script>window.faultlensInjected = true</script>\n' + "历史长材料\n" * 70}}]}
            subprocess.run(["node", str(cli), "test", "--config", str(config),
                            "--grep", "窄矮视口"], cwd=ROOT / "frontend", env=env, check=True)
            assert len(app.calls) == 3
        finally:
            app.close()


if __name__ == "__main__":
    run()
