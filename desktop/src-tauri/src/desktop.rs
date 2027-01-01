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
        let history = server.call("session.history", json!({"session":current, "limit":50}))?;
        let status = server.call("runtime.status", json!({}))?;
        Ok(
            json!({"pid":server.child.id(), "current":current, "sessions": list["sessions"],
                  "history":history, "snapshot":snapshot, "status":status}),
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
