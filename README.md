# 🐧 Penguin

Penguin 是一个在本机运行的命令行个人助手。它能在指定目录中查找、读取文本文件，接入模型后可以根据文件内容回答问题并标注出处。会话保存在本地，重启后可以继续使用。

## 快速开始

支持 macOS 和 Linux，需要 Python 3.10 或更高版本，无需安装第三方依赖。在仓库根目录运行以下命令。

```sh
# 离线演示，使用模拟模型和临时样例文件
./penguin --demo

# 只允许两次工具调用，观察未读到变更通知时的回答
./penguin --demo --max-tools 2

# 浏览本地文件，默认工作区为当前目录
./penguin --workspace .
```

## 使用模型问答

选择支持工具调用的 Chat Completions 兼容模型。下面以 zsh 为例，将模型名和工作目录替换为自己的配置。

```zsh
export ASSISTANT_MODEL='你的模型名'
export ASSISTANT_BASE_URL='https://api.openai.com/v1'
read -rs 'ASSISTANT_API_KEY?API Key: '
export ASSISTANT_API_KEY
./penguin --online --workspace ./notes --session study
unset ASSISTANT_API_KEY
```

不指定 `--session` 时，首次使用 `main`，之后恢复该工作区上次选中的会话。指定名称时，程序会切换到对应会话，名称不存在时自动创建。问答以明文保存在程序目录的 `.sessions.sqlite3` 中。启用 `--online` 后，问题、最近六轮问答、文件名和读取的内容可能发送至所配置的模型服务。请选择不含敏感信息的工作区。

可用 `--max-tools 2` 限制每次提问的工具调用次数，默认 50 次。每次提问最多请求模型 20 次，含一次不带工具的收尾总结。时间预算为 180 秒，Token 预算为 100,000。时间在调用之间检查，无法强制中断正在运行的工具。Token 依据服务返回的用量和请求大小估算，实际消耗可能有偏差。预算不足以总结时会显示执行进度。

每轮回答后显示停止原因、模型与工具调用次数以及耗时。模型服务提供完整用量时还会显示输入和输出 Token 数。`completed` 表示模型正常结束回答，`budget_exhausted` 表示达到了执行限制。取消或出错的问答不会写入历史。

## 常用命令

| 命令 | 功能 |
| --- | --- |
| `/files [关键词]` | 列出文件或按路径筛选 |
| `/read 相对路径` | 读取文件开头的内容 |
| `/history` | 查看最近六轮问答 |
| `/new [名称]` | 创建并切换会话，省略名称时自动生成 |
| `/list` | 查看当前工作区的会话，星号标记当前会话 |
| `/switch 名称` | 切换到已有会话 |
| `/reset` | 重置当前会话上下文，旧问答仍保存在本地，但不再进入历史和模型请求 |
| `/quit` | 退出 |
