# 🐧 Penguin

Penguin 是一个在本机运行的命令行个人助手。它能在指定目录中查找、读取文本文件，接入模型后可以根据文件内容回答问题并标注出处。会话保存在本地，重启后可以继续使用。

## 快速开始

支持 macOS 和 Linux，需要 Python 3.10 或更高版本，无需安装第三方依赖。在仓库根目录运行以下命令。

```sh
# 离线演示，使用模拟模型和临时样例文件
./penguin --demo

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

再次指定相同工作区和会话名即可续聊。问答以明文保存在程序目录的 `.sessions.sqlite3` 中。启用 `--online` 后，问题、最近六轮问答、文件名和读取的内容可能发送至所配置的模型服务。请选择不含敏感信息的工作区。

## 常用命令

| 命令 | 功能 |
| --- | --- |
| `/files [关键词]` | 列出文件或按路径筛选 |
| `/read 相对路径` | 读取文件开头的内容 |
| `/history` | 查看最近六轮问答 |
| `/new` | 开始新会话，保留旧记录 |
| `/quit` | 退出 |
