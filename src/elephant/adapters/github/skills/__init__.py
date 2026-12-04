from functools import cache
from pathlib import Path


@cache
def comment_guidance():
    root = Path(__file__).parent
    instructions = (
        "当前任务源自 GitHub 评论。按当前指令选择适用技能。所有获授权的 @ 指令都要回应；"
        "评论像同事间的对话：先回应对方关心的事，需要时再说明原因；简短结果用一两句话说清。无发现、需要澄清或执行受阻时也要回应。Worker 将证据交回 Leader。"
        "GitHub 评论和 Issue 正文可用 Markdown。流程或调用关系用图更清楚时，可用 mermaid 围栏代码块；简单结论直接用文字。"
        "Leader 的最终答复由 Outbox 回到原帖，避免另用 GitHub 工具重复发布总结。"
    )
    parts = [instructions]
    for name in ("pr-review", "create-issue"):
        parts.append((root / name / "SKILL.md").read_text(encoding="utf-8").strip())
    return "\n\n".join(parts)
