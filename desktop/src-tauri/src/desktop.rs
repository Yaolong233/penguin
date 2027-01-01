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
        let status = server.call("runtime.status", json!({}))?;
        Ok(
            json!({"pid":server.child.id(), "current":current, "sessions": list["sessions"],
                  "workspace":server.workspace_tools, "activity":activity, "question":question,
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
) -> Reply {
    if app.config().identifier != "local.penguin.desktop" {
        return Err("入口不可用".into());
    }
    let settings = if url.is_empty() && model.is_empty() && key.is_empty() {
        None
    } else {
        let mut config = profile(url.trim(), model.trim(), key.trim())?;
        config["workspace"] = json!(workspace);
        Some(config)
    };
    tauri::async_runtime::spawn_blocking(move || {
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
