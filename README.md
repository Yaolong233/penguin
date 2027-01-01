# 🐧 Penguin

Penguin 是运行在个人电脑上的 AI 助手。你可以用它整理资料、搜索和修改文本文件、规划行程，或在多个对话中分别处理不同的事。它支持本地模型和兼容 OpenAI Chat Completions 的远程模型。

## 快速体验

命令行版支持 macOS 和 Linux，需要 Python 3.10 或更高版本。运行下面的离线演示即可体验 Penguin 如何查找文件、核对信息并回答问题。演示使用模拟模型和临时文件，无需 API Key。

```sh
git clone https://github.com/Yaolong233/penguin.git
cd penguin
./penguin --demo
```

## 使用 macOS 桌面版

[下载 Penguin Desktop 0.1.0（Apple Silicon）](https://github.com/Yaolong233/penguin/releases/download/desktop-v0.1.0/Penguin-macos-arm64.zip) · [版本说明与校验文件](https://github.com/Yaolong233/penguin/releases/tag/desktop-v0.1.0)

解压后将 `Penguin.app` 拖到「应用程序」并打开。应用已内置 Python。预览版仅做本机临时签名，未经 Apple 公证，macOS 可能阻止打开。遇到这种情况可从源码构建。

<details>
<summary>从源码构建桌面版</summary>

需要 Xcode 命令行工具、Rust stable、Node.js 22.12+ 和 [uv](https://docs.astral.sh/uv/)。在仓库根目录运行以下命令。

```sh
cd desktop
uv python install 3.11
npm ci
npm run desktop
open src-tauri/target/release/bundle/macos/Penguin.app
```

</details>

1. 点击「配置模型」，选择 DeepSeek、OpenAI、Ollama 或自定义接口，填写模型名。远程服务需要 HTTPS 地址和 API Key。本机 Ollama 可使用 `http://localhost:11434/v1` 和已安装的模型名，密钥可留空。
2. 点击「测试连接」，成功后点击「应用配置」。测试会发送一条短消息，可能产生费用。默认退出后不保留密钥，也可以选择保存到 macOS 钥匙串。
3. 按 Enter 发送，Shift + Enter 换行。需要处理文件时，在模型配置中启用「工作区助手」，选择支持工具调用的模型。点击「工作目录 → 在访达中打开」，放入需要处理的文本文件。
4. 例如，输入“把两份旅行笔记合并成一份清单，保存为清单.md”。按提示逐次批准文件操作，写入前可查看差异。在「活动」中查看进度、处理审批或回答问题。

## 使用命令行版

在仓库根目录运行以下命令，创建工作目录并浏览本地文件。

```sh
mkdir -p notes
./penguin --workspace ./notes
```

输入 `/files` 列出文件，`/read 文件名` 阅读文本，`/history` 查看对话，`/quit` 退出。运行 `./penguin --help` 查看更多选项。

接入模型时，先安装依赖。以下示例使用本机 Ollama，请将模型名替换为已安装且支持工具调用的模型。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install 'aiohttp>=3.11,<4'
export ASSISTANT_BASE_URL='http://localhost:11434/v1'
export ASSISTANT_MODEL='你的模型名'
.venv/bin/python penguin --online --workspace ./notes
```

使用远程服务时，将 `ASSISTANT_BASE_URL` 改为服务商的 HTTPS 基础地址，省略末尾的 `/chat/completions`，并在启动前设置 `ASSISTANT_API_KEY`。不要把密钥写进仓库。

**数据与隐私**　对话和工具记录保存在本机。使用远程模型时，对话上下文、工作区路径和读取的文件内容可能发送给服务商。请只放入允许模型处理的资料。
