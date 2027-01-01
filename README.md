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
  <a href="#start">快速开始</a> · <a href="#tour">操作演示</a> · <a href="#mac">下载桌面版</a> · <a href="#demo">离线演示</a> · <a href="#features">核心能力</a> · <a href="#cli">接入模型</a> · <a href="#build">源码构建</a>
</p>

Penguin 是一款运行在个人电脑上的 AI 助手。你可以让它从几份通知中找出最新安排，把零散的旅行笔记整理成清单，或分几个会话跟进不同的事。它可以连接本机 Ollama，也可以使用兼容 OpenAI Chat Completions 的远程服务。

<a name="tour"></a>
![Penguin 桌面版操作演示，从规划杭州周末行程到预览并批准写入出发清单](assets/readme/workflow.gif)

*约 20 秒 · macOS 桌面版实录，使用本地模拟模型，已剪去等待时间。[查看分步截图](#walkthrough)*

<a name="start"></a>
## 快速开始

**只想用桌面版？** M 系列 Mac 可以直接[下载 Penguin Desktop（约 18 MB）](https://github.com/Yaolong233/penguin/releases/download/desktop-v0.1.0/Penguin-macos-arm64.zip)，解压后按[桌面版说明](#mac)连接模型。

**已经下载源码？** 在解压后的项目目录打开终端，运行 `./start.sh`。如果提示权限不足，先执行 `chmod +x start.sh`。也可以用 Git 获取源码并启动。

```sh
git clone https://github.com/Yaolong233/penguin.git
cd penguin
./start.sh
```

| 选择 | 首次启动 | 下次直接运行 |
| --- | --- | --- |
| 1 · macOS 桌面版 | 下载并校验 Apple Silicon 预览版，打开后点击「配置模型」 | `./start.sh desktop` |
| 2 · 命令行 | 创建独立 Python 环境，安装依赖，按提示选择模型 | `./start.sh cli` |
| 3 · 离线演示 | 用样例文件演示一次完整问答，无需 API Key | `./start.sh demo` |

桌面选项安装已发布的 0.1.0 到 `~/Applications/Penguin Desktop 0.1.0/`，再次启动直接打开。要运行本地修改的桌面源码，请看[源码构建](#build)。CLI 与桌面版分别配置模型，脚本不会替你注册服务或下载模型权重。

<a name="mac"></a>
## 使用 macOS 桌面版

[下载 ZIP](https://github.com/Yaolong233/penguin/releases/download/desktop-v0.1.0/Penguin-macos-arm64.zip) · [版本说明与 SHA-256 校验文件](https://github.com/Yaolong233/penguin/releases/tag/desktop-v0.1.0)

解压后将 `Penguin.app` 拖入「应用程序」并打开。安装包内置 Python，无需配置开发环境。模型需要自行接入。

> 当前预览版仅支持 Apple Silicon，使用临时签名，未经 Apple 公证。macOS 可能阻止启动，遇到这种情况可尝试[从源码构建](#build)。

[![Penguin 新对话界面，输入框下方可选择工作目录和配置模型](assets/readme/welcome.png)](assets/readme/welcome.png)

### 连接第一个模型

点击 **配置模型**，按已有的模型服务填写。

| 服务 | 地址与模型 | API Key |
| --- | --- | --- |
| 本机 Ollama | 启动 Ollama，填写 `http://localhost:11434/v1`，模型名可通过 `ollama list` 查看 | 留空 |
| DeepSeek / OpenAI | 选择相应预设，填写账号可用的模型名 | 服务商提供 |
| 自定义接口 | 填写 HTTPS 基础地址，省略末尾的 `/chat/completions` | 服务商提供 |

点击 **测试连接**，成功后选择 **应用配置**。测试会发送一条短消息，远程服务可能计费。默认退出后不保留密钥，也可以选择保存到 macOS 钥匙串。

<a name="walkthrough"></a>
### 试一试，从周末行程到出发清单

选用支持工具调用的模型，在模型配置中启用 **工作区助手**。该设置对所有对话生效。按 Enter 发送，Shift + Enter 换行。

> 周末去杭州两天，想逛西湖、去茶园，不想赶路。帮我排个行程，再给一个雨天备选。

收到行程后，在同一个对话里请 Penguin 保存清单。

> 帮我把出发清单保存成「杭州出发清单.md」。

| 写入之前 · 浅色模式 | 写入之后 · 深色模式 |
| :--- | :--- |
| [![预览文件路径和逐行差异，选择拒绝或仅允许这一次](assets/readme/approval.png)](assets/readme/approval.png) | [![展开执行记录，确认创建文件的操作已完成](assets/readme/result-dark.png)](assets/readme/result-dark.png) |
| 核对文件名和新增内容，再选择 **拒绝** 或 **仅允许这一次**。 | 展开 **执行记录** 查看结果，再通过 **工作目录 → 在访达中打开** 找到清单。 |

点击截图可查看原图。离开对话后，也可以在 **活动** 中查看进度、处理审批或回答问题。

<a name="demo"></a>
## 离线演示

有 Python 3.10+ 时，在源码目录运行以下命令。演示无需安装第三方依赖。

```sh
./start.sh demo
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

macOS 和 Linux 需要 Python 3.10+（含 venv、pip）或 [uv](https://docs.astral.sh/uv/)。首次安装依赖需要联网。启动器优先使用 uv，也可以使用 Python 自带的 venv 和 pip，依赖装在项目的 `.venv-penguin/` 里。

```sh
./start.sh cli
```

1. 选择本机 Ollama、DeepSeek、OpenAI 或自定义兼容服务。用 Ollama 时先启动服务，用 `ollama list` 查看已有模型。
2. 输入支持工具调用的模型名。远程服务还需核对 HTTPS 地址，在隐藏输入提示处填写 API Key。启动器只保存服务地址和模型名到 `~/.config/penguin/cli.json`，远程密钥每次启动时重新输入。请勿把密钥放在地址里。
3. 将一份笔记放到 `~/Penguin Workspace/`，输入 `/files` 查看文件，试着问“帮我总结这份笔记”。用 `/quit` 退出。想切换模型或改正地址时运行 `./start.sh setup`。

<details>
<summary>已有自己的 Python 环境、密钥或工作目录？</summary>

可以直接使用原有的 CLI 入口。下面的示例使用本机 Ollama，请替换模型名。

```sh
mkdir -p notes
export ASSISTANT_BASE_URL='http://localhost:11434/v1'
export ASSISTANT_MODEL='你的模型名'
python3 -m venv .venv
.venv/bin/python -m pip install 'aiohttp>=3.11,<4'
.venv/bin/python penguin --online --workspace ./notes
```

使用远程模型时，设置服务商的 HTTPS 基础地址和模型名，并在环境中提供 `ASSISTANT_API_KEY`。切回本机前执行 `unset ASSISTANT_API_KEY`。交互式启动器不会沿用环境里的密钥。

只浏览文件时运行 `./penguin --workspace ./notes`，无需模型。

</details>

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
