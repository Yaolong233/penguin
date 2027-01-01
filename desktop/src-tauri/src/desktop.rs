// One serialized session selection per window. No caller-supplied paths or RPC names.
use super::{connected, AppHandle, Host, Manager, Reply};
use serde_json::{json, Value};

fn selection(action: &str, name: Option<&str>) -> Result<Option<(&'static str, Value)>, String> {
    match (action, name) {
        ("connect" | "refresh", None) => Ok(None),
        ("create" | "switch", Some(value))
            if !value.trim().is_empty()
                && value.chars().count() <= 80
                && !value.chars().any(char::is_control) =>
        {
            if action == "create" {
                Ok(Some(("session.create", json!({"name": value.trim()}))))
            } else {
                Ok(Some(("session.switch", json!({"session":value}))))
            }
        }
        _ => Err("无效的会话操作或名称".into()),
    }
}

#[tauri::command]
pub async fn session(app: AppHandle, action: String, name: Option<String>) -> Reply {
    if app.config().identifier != "local.penguin.desktop" {
        return Err("桌面入口不可用".into());
    }
    let select = selection(&action, name.as_deref())?;
    tauri::async_runtime::spawn_blocking(move || {
        let state = app.state::<Host>();
        let mut slot = state.runtime.lock().map_err(|_| "运行服务不可用")?;
        let server = connected(&mut slot, &app, action == "connect")?;
        if let Some((method, params)) = select {
            server.call(method, params)?;
        }
        let list = server.call("session.list", json!({}))?;
        let current = list["current"].as_str().ok_or("无法读取会话")?;
        let snapshot = if action == "refresh" {
            server.call("runtime.snapshot", json!({"session":current}))?
        } else {
            server.observe(current)?
        };
        let history = server.call("session.thread", json!({"session":current, "limit":50}))?;
        let queue = server.call("input.queue", json!({"session":current}))?;
        let controls = match snapshot["foreground"]["run_id"].as_str() {
            Some(id) => server.call("run.controls", json!({"session":current,"run_id":id}))?,
            None => json!({"actions":[]}),
        };
        let mut activity = Value::Null;
        let mut question = Value::Null;
        if let Some(id) = snapshot["foreground"]["run_id"].as_str() {
            let target = json!({"session":current, "run_id":id});
            activity = server.call("run.activity", target.clone())?;
            if snapshot["foreground"]["status"] == "WAITING_USER" {
                question = server.call("question.pending", target)?;
            }
        }
        let feed = server.call("activity.list", json!({}))?;
        let status = server.call("runtime.status", json!({}))?;
        Ok(
            json!({"pid":server.child.id(), "current":current, "sessions": list["sessions"],
                  "feed":feed, "workspace":server.workspace_tools, "activity":activity, "question":question,
                  "history":history, "queue":queue, "model":server.model, "controls":controls, "snapshot":snapshot, "status":status}),
        )
    })
    .await
    .map_err(|_| "宿主调用失败")?
}

#[test]
fn selection_is_typed_and_bounded() {
    assert!(selection("shutdown", None).is_err());
    assert!(selection("connect", Some("main")).is_err());
    assert!(selection("create", Some(" \n")).is_err());
    assert!(selection("create", Some(&"a".repeat(81))).is_err());
    let (method, value) = selection("create", Some(" 旅行 ")).unwrap().unwrap();
    assert_eq!(method, "session.create");
    assert_eq!(value, json!({"name":"旅行"}));
}

fn profile(url: &str, model: &str, key: &str) -> Reply {
    let endpoint = tauri::Url::parse(url).map_err(|_| "请检查接口地址")?;
    let local = matches!(
        endpoint.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    );
    if !(endpoint.scheme() == "https" || local && endpoint.scheme() == "http")
        || endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || model.is_empty()
        || model.len() > 256
        || model.chars().any(char::is_control)
        || (!local && key.is_empty())
        || key.len() > 4096
        || key.chars().any(char::is_control)
        || endpoint.as_str().len() > 2048
    {
        return Err(
            "请检查模型名、密钥和地址。远程接口须使用 HTTPS，地址不能包含凭据或参数。".into(),
        );
    }
    Ok(json!({"model":model,"url":endpoint.as_str(),"key":key}))
}

#[tauri::command]
pub async fn configure(
    app: AppHandle,
    url: String,
    model: String,
    key: String,
    workspace: bool,
    saved: Option<String>,
) -> Reply {
    if app.config().identifier != "local.penguin.desktop" {
        return Err("入口不可用".into());
    }
    tauri::async_runtime::spawn_blocking(move || {
        let settings = if url.is_empty() && model.is_empty() && key.is_empty() && saved.is_none() {
            None
        } else {
            let mut config = resolve(&url, &model, &key, saved.as_deref())?;
            config["workspace"] = json!(workspace);
            Some(config)
        };
        let state = app.state::<Host>();
        let mut slot = state.runtime.lock().map_err(|_| "运行服务不可用")?;
        let server = connected(&mut slot, &app, false)?;
        let current = server.call("session.list", json!({}))?;
        if server.call(
            "session.thread",
            json!({"session":current["current"],"limit":1}),
        )?["busy"]
            != false
        {
            return Err("请先等待所有对话完成，或暂停执行".into());
        }
        slot.take();
        *slot = Some(super::Server::spawn(&app, settings)?);
        Ok(Value::Null)
    })
    .await
    .map_err(|_| "切换失败")?
}

#[tauri::command]
pub async fn chat(app: AppHandle, action: String, params: Value) -> Reply {
    if app.config().identifier != "local.penguin.desktop"
        || !matches!(
            action.as_str(),
            "input.submit"
                | "input.withdraw"
                | "input.resume"
                | "run.pause"
                | "run.cancel"
                | "run.resume"
                | "run.retry"
                | "delivery.ack"
                | "run.decide"
                | "question.answer"
        )
    {
        return Err("操作不可用".into());
    }
    tauri::async_runtime::spawn_blocking(move || {
        let state = app.state::<Host>();
        let mut slot = state.runtime.lock().map_err(|_| "运行服务不可用")?;
        let server = connected(&mut slot, &app, false)?;
        if server.call("session.list", json!({}))?["current"] != params["session"] {
            return Err("会话已切换".into());
        }
        server.call(&action, params)
    })
    .await
    .map_err(|_| "执行失败")?
}

#[test]
fn restrict_endpoints() {
    assert!(profile("http://localhost:11434/v1", "local", "").is_ok());
    assert!(profile("https://example.com/v1", "remote", "").is_err());
    assert!(profile("http://localhost@example.com", "test", "x").is_err());
    assert!(profile("https://example.com?secret=x", "test", "x").is_err());
    assert!(profile("https://example.com/v1", "test", "x").is_ok());
}

#[tauri::command]
pub fn open_workspace(app: AppHandle) -> Result<(), String> {
    if app.config().identifier != "local.penguin.desktop" {
        return Err("入口不可用".into());
    }
    let workspace = app
        .path()
        .app_data_dir()
        .map_err(|_| "目录不可用")?
        .join("Workspace");
    if workspace.is_symlink() || !workspace.is_dir() {
        return Err("工作目录无效".into());
    }
    #[cfg(target_os = "macos")]
    if std::process::Command::new("/usr/bin/open")
        .arg(workspace)
        .status()
        .is_ok_and(|s| s.success())
    {
        return Ok(());
    }
    Err("无法打开工作目录".into())
}

// The webview can select an entry, never read the stored secret or redirect it to a different endpoint.
#[path = "vault.rs"]
mod vault;
fn account(id: &str) -> Result<&str, String> {
    if id.len() != 36 || !id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
        return Err("配置编号无效".into());
    }
    Ok(id)
}

fn resolve(url: &str, model: &str, key: &str, saved: Option<&str>) -> Reply {
    let Some(id) = saved else {
        return profile(url.trim(), model.trim(), key.trim());
    };
    let stored = vault::read(account(id)?)?;
    bound_profile(url, model, &stored)
}

fn bound_profile(url: &str, model: &str, stored: &[u8]) -> Reply {
    let config: Value = serde_json::from_slice(stored).map_err(|_| "钥匙串配置损坏")?;
    let secret = config["key"].as_str().ok_or("缺少密钥")?;
    let checked = profile(url, model, secret)?;
    if config != checked {
        return Err("接口或模型已改变，请重新输入密钥".into());
    }
    Ok(checked)
}

#[test]
fn stored_credentials_cannot_be_retargeted() {
    let config = profile("https://example.com/v1", "demo", "test-only").unwrap();
    let stored = serde_json::to_vec(&config).unwrap();
    assert_eq!(
        bound_profile("https://example.com/v1", "demo", &stored).unwrap(),
        config
    );
    assert!(bound_profile("https://other.example/v1", "demo", &stored).is_err());
    assert!(bound_profile("https://example.com/v1", "other", &stored).is_err());
    assert!(account("invalid").is_err());
}

#[tauri::command]
pub async fn model_profile(
    app: AppHandle,
    action: String,
    url: String,
    model: String,
    key: String,
    id: Option<String>,
) -> Reply {
    if app.config().identifier != "local.penguin.desktop" {
        return Err("入口不可用".into());
    }
    tauri::async_runtime::spawn_blocking(move || {
        match action.as_str() {
            "save" => {
                let config = profile(url.trim(), model.trim(), key.trim())?;
                let name = account(id.as_deref().ok_or("缺少编号")?)?;
                vault::save(name, config.to_string().as_bytes())?;
            }
            "delete" => vault::remove(account(id.as_deref().ok_or("缺少编号")?)?)?,
            "test" => {
                use std::io::Write;
                use std::process::{Command, Stdio};
                let config = resolve(&url, &model, &key, id.as_deref())?;
                let root = app
                    .path()
                    .resource_dir()
                    .map_err(|_| "运行目录不可用")?
                    .join("runtime");
                let mut child = Command::new(root.join("bin/python3.11"))
                    .env_clear()
                    .args(["-I", "-S", "-B"])
                    .arg(root.join("launch.py"))
                    .args(["--online", "--check"])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .map_err(|_| "测试服务启动失败")?;
                let sent = writeln!(child.stdin.take().unwrap(), "{}", config);
                let status = child.wait().map_err(|_| "模型测试中断")?;
                sent.map_err(|_| "测试服务不可用")?;
                if !status.success() {
                    return Err(match status.code() {
                        Some(11) => "连接超时，请检查网络或模型加载状态",
                        Some(12) => "连接失败，请检查服务地址、网络和证书",
                        Some(13) => "身份验证失败，请检查 API Key 与权限",
                        Some(14) => "找不到接口，请核对基础地址和模型名",
                        Some(15) => "请求受限，请检查额度或稍后重试",
                        _ => "模型没有返回兼容的回答，请核对接口和模型名",
                    }
                    .into());
                }
            }
            _ => return Err("未知配置操作".into()),
        }
        Ok(Value::Null)
    })
    .await
    .map_err(|_| "配置操作失败")?
}
