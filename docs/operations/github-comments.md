# 在 GitHub 评论里唤醒 Elephant

在仓库 webhook 中选择 JSON、Issue comments，地址指向 Elephant 的 `POST /webhooks/github`。它接收 Issue 和 PR Conversation 下的新评论。为接收端配置 HTTPS，并只向公网转发这个路径。

在服务配置中添加以下绑定。示例中的 ID 和仓库名需要替换为实际值。

```yaml
github:
  enabled: true
  bot_id: my-elephant-bot
  repositories:
    "12345678": example/project
  sender_ids: ["12345"]
  owner_user_id: "12345"
```

`bot_id` 是专用 GitHub 用户账号的登录名。将其细粒度访问令牌保存在服务环境的 `ELEPHANT_GITHUB_BOT_TOKEN`，并将 webhook 的高熵共享密钥保存在 `ELEPHANT_GITHUB_WEBHOOK_SECRET`。配置变更需要重启。若使用控制台保存过完整运行配置，请检查实际生效的 github 字段。令牌只选择预期仓库和实际需要的权限，包括在目标 Issue 或 PR 上发表评论的写权限。

`sender_ids` 允许指定用户发起对话；`owner_user_id` 将其中一个用户绑定为 Elephant 的所有者，允许其在已有策略下编排任务。只填写自己控制的账号的数字 ID。在公开讨论中执行的任务可能公开回复结果，配置权限时应按该窗口的读者范围选择。自定义拒绝优先的策略需要显式授予接收、读取上下文、执行和发送等所需权限，回帖还会检查 `github.issue.comment` 和目标资源 `issue:github.com/example/project#12`。

评论以 `@my-elephant-bot 帮我总结这个 PR` 开头。leader 收到指令与评论永久链接，同一发送者可以在原讨论串继续追问。GitHub 重投同一评论会复用原输入。验签失败返回 401，忽略的事件返回 204，新输入持久化后返回 202，重复输入返回 200。评论编辑和 PR diff 逐行评论不会创建输入。

出站结果以专用账号回复原帖。对于结果未知的发送，Outbox 保留 UNKNOWN，检查原帖和投递记录后再决定是否补发，避免重复评论。
