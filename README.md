<p align="center"><img src="desktop/client/icon.svg" alt="" width="96"></p>
<h1 align="center">Penguin</h1>
<p align="center"><strong>在自己的电脑上整理资料、记住偏好，接着上次的工作继续做。</strong></p>

<p align="center">
  <img alt="Python 3.10+" src="https://img.shields.io/badge/Python-3.10%2B-3776AB">
  <img alt="Desktop Tauri 2" src="https://img.shields.io/badge/Desktop-Tauri%202-087E8B">
  <img alt="macOS Apple Silicon" src="https://img.shields.io/badge/macOS-Apple%20Silicon-333333">
  <a href="https://github.com/Yaolong233/penguin/releases/tag/desktop-v0.1.0"><img alt="Desktop 0.1.0 Preview" src="https://img.shields.io/badge/Preview-0.1.0-996517"></a>
</p>

<p align="center">
  <a href="#mac">下载桌面版</a> · <a href="#demo">离线演示</a> · <a href="#features">核心能力</a> · <a href="#cli">接入模型</a> · <a href="#build">源码构建</a>
</p>

Penguin 是一款运行在个人电脑上的 AI 助手。你可以让它从几份通知中找出最新安排，把零散的旅行笔记整理成清单，或分几个会话跟进不同的事。它可以连接本机 Ollama，也可以使用兼容 OpenAI Chat Completions 的远程服务。

**第一次使用？** M 系列 Mac 用户可以直接[下载 Penguin Desktop（约 18 MB）](https://github.com/Yaolong233/penguin/releases/download/desktop-v0.1.0/Penguin-macos-arm64.zip)。如果只想看看助手如何查资料、核对来源，跳到[三行命令演示](#demo)，无需模型或 API Key。

<a name="mac"></a>
## 使用 macOS 桌面版

[下载 ZIP](https://github.com/Yaolong233/penguin/releases/download/desktop-v0.1.0/Penguin-macos-arm64.zip) · [版本说明与 SHA-256 校验文件](https://github.com/Yaolong233/penguin/releases/tag/desktop-v0.1.0)

解压后将 `Penguin.app` 拖入「应用程序」并打开。安装包内置 Python，无需配置开发环境。模型需要自行接入。

> 当前预览版仅支持 Apple Silicon，使用临时签名，未经 Apple 公证。macOS 可能阻止启动，遇到这种情况可尝试[从源码构建](#build)。

### 连接第一个模型

点击 **配置模型**，按已有的模型服务填写。

| 服务 | 地址与模型 | API Key |
| --- | --- | --- |
| 本机 Ollama | 启动 Ollama，填写 `http://localhost:11434/v1`，模型名可通过 `ollama list` 查看 | 留空 |
| DeepSeek / OpenAI | 选择相应预设，填写账号可用的模型名 | 服务商提供 |
| 自定义接口 | 填写 HTTPS 基础地址，省略末尾的 `/chat/completions` | 服务商提供 |

点击 **测试连接**，成功后选择 **应用配置**。测试会发送一条短消息，远程服务可能计费。默认退出后不保留密钥，也可以选择保存到 macOS 钥匙串。

### 试着整理两份旅行笔记

1. 选用支持工具调用的模型，在模型配置中启用 **工作区助手**。该设置对所有对话生效。
2. 点击 **工作目录 → 在访达中打开**，放入两份可供模型读取的文本笔记。
3. 发送下面的请求。按 Enter 发送，Shift + Enter 换行。

   > 把两份旅行笔记合并成一份出发前清单。相同事项只保留一次，时间有冲突的单独列出来，标明来源。保存为 旅行清单.md，保留原文件。

4. 在 **活动** 中查看进度、回答问题或处理审批。写入前先检查目标路径和差异，再决定允许或拒绝。

<a name="demo"></a>
## 离线演示

在 macOS 或 Linux 上准备好 Git 和 Python 3.10+，运行以下命令。已有源码时，在仓库根目录执行最后一行即可。

```sh
git clone https://github.com/Yaolong233/penguin.git
cd penguin
./penguin --demo
```

演示用模拟模型读取临时目录中的真实样例文件。它会搜索通知，依次阅读两份文件，再根据更新内容给出带行号的答案。

```text
find_files → read_file → read_file
时间改为周日上午十点，地点为二楼阅览室。 [update.md:2]
```

演示结束后程序自动退出。想用自己的资料提问，请继续配置模型。

<a name="features"></a>
## 核心能力

桌面版和命令行版共用同一套 Python Agent 运行时。桌面预览版主要覆盖对话、文件处理与审批，更多能力可从命令行使用。

| 你想做的事 | 使用方法 |
| --- | --- |
| 分开处理多个主题 | 桌面版新建、搜索和分组对话。分组不会改变工作目录或访问权限 |
| 跟进正在进行的工作 | 在桌面版查看排队输入和执行进度，按提示处理审批、澄清或恢复 |
| 查看长对话保留了什么 | 在 CLI 输入 `/context` 查看上下文，`/summary` 查看摘要 |
| 管理长期记忆 | 用 `/memory` 搜索记忆，`/candidates` 查看候选，`/forget ID` 删除指定记忆 |
| 让工作在后台继续 | 在 CLI 输入 `/bg 任务内容`，用 `/jobs` 查看状态，`/result ID` 取回结果 |
| 扩展助手 | 用 `/skills` 和 `/tools` 查看当前能力。MCP、插件、多 Agent、提醒和消息渠道等选项见 `./penguin --help` |

<a name="cli"></a>
## 命令行接入模型

以下命令都在仓库根目录运行。以本机 Ollama 为例，先启动服务，再把模型名替换为本机已安装、支持工具调用的模型。

```sh
mkdir -p notes
export ASSISTANT_BASE_URL='http://localhost:11434/v1'
export ASSISTANT_MODEL='你的模型名'
```

已安装 [uv](https://docs.astral.sh/uv/) 时，运行这一行即可准备 Python 环境、安装在线问答依赖并启动助手。首次运行可能需要联网下载依赖。

```sh
uv run --python 3.11 --with 'aiohttp>=3.11,<4' python penguin --online --workspace ./notes
```

<details>
<summary>没有 uv？使用 Python 自带的虚拟环境</summary>

```sh
python3 -m venv .venv
.venv/bin/python -m pip install 'aiohttp>=3.11,<4'
.venv/bin/python penguin --online --workspace ./notes
```

后续启动只需在设置好模型环境变量后运行最后一行。

</details>

**切换到远程模型**时，先将 `ASSISTANT_BASE_URL` 改成服务商的 HTTPS 基础地址，设置 `ASSISTANT_MODEL` 和 `ASSISTANT_API_KEY`，再运行启动命令。请勿将密钥写进仓库。切回本地服务前运行 `unset ASSISTANT_API_KEY`。

**只浏览文件**时无需接入模型。运行 `./penguin --workspace ./notes`，用 `/files` 列出文件，`/read 文件名` 阅读文本，`/history` 查看对话，`/quit` 退出。

<a name="build"></a>
## 从源码构建桌面版

在 Apple Silicon Mac 上准备好 Xcode 命令行工具、Rust stable、Node.js 22.12+ 和 uv。在仓库根目录运行以下命令。

```sh
cd desktop
uv python install 3.11
npm ci
npm run desktop
open src-tauri/target/release/bundle/macos/Penguin.app
```

桌面版使用 Tauri 2、React 和 TypeScript。构建时会打包 Python 运行时，打开应用后自动启动本地 App Server，通过标准输入输出通信，无需另开终端启动后端。

## 数据与隐私

对话和工具记录保存在本机。使用远程模型时，对话上下文、召回的记忆、工作区路径和读取的文件内容可能发送给服务商。建议先用专门的工作目录试用，只放入允许模型处理的资料。
