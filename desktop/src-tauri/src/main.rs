use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    fs,
    io::{BufRead, BufReader, Read, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};
use tauri::{AppHandle, Emitter, Manager, RunEvent, WindowEvent};

type Reply = Result<Value, String>;
const MAX_LINE: u64 = 4 * 1024 * 1024 + 1;

struct Server {
    model: Option<String>,
    workspace_tools: bool,
    child: Child,
    input: ChildStdin,
    replies: mpsc::Receiver<Value>,
    events: Arc<Mutex<VecDeque<Value>>>,
    subscription: Option<String>,
    next: u64,
    disconnected: Arc<AtomicBool>,
}

impl Server {
    fn spawn(app: &AppHandle, profile: Option<Value>) -> Result<Self, String> {
        let runtime = app
            .path()
            .resource_dir()
            .map_err(|e| e.to_string())?
            .join("runtime");
        let data = app.path().app_data_dir().map_err(|e| e.to_string())?;
        let probe = app.config().identifier == "local.penguin.probe";
        let workspace = data.join(if probe { "sample" } else { "Workspace" });
        fs::create_dir_all(&workspace).map_err(|e| e.to_string())?;
        let sample = workspace.join("sample.md");
        if probe && !sample.exists() {
            fs::write(sample, "# Penguin\nPENGUIN-42\n").map_err(|e| e.to_string())?;
        }
        let mut python = Command::new(runtime.join("bin/python3.11"));
        python
            .args(["-I", "-S", "-B"])
            .arg(runtime.join(if probe { "probe.py" } else { "launch.py" }))
            .arg("--workspace")
            .arg(&workspace)
            .arg("--database")
            .arg(data.join(if probe {
                "probe.sqlite3"
            } else {
                "desktop.sqlite3"
            }));
        if probe {
            python.args(["--online", "--require-approval", "read_file"]);
        }
        if profile.is_some() {
            python.arg("--online");
        }
        let mut child = python
            .env_clear()
            .env("HOME", &data)
            .current_dir(&data)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("Python 启动失败 · {e}"))?;
        let pid = child.id();
        let input = child.stdin.take().unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let (tx, replies) = mpsc::sync_channel(2);
        let events = Arc::new(Mutex::new(VecDeque::new()));
        let history = Arc::clone(&events);
        let disconnected = Arc::new(AtomicBool::new(false));
        let lost = disconnected.clone();
        let handle = app.clone();
        thread::spawn(move || {
            loop {
                let mut line = Vec::new();
                if reader
                    .by_ref()
                    .take(MAX_LINE)
                    .read_until(b'\n', &mut line)
                    .is_err()
                    || !line.ends_with(b"\n")
                {
                    break;
                }
                let Ok(frame) = serde_json::from_slice::<Value>(&line) else {
                    break;
                };
                if frame["method"] == "events.item" {
                    let event = &frame["params"]["event"];
                    if probe {
                        let mut log = history.lock().unwrap();
                        if log.len() >= 64 {
                            log.pop_front();
                        }
                        log.push_back(event.clone());
                    }
                    let _ = handle.emit_to("main", "progress", json!({"pid":pid,"event":event}));
                } else if frame["method"] == "events.reset" {
                    if probe {
                        break;
                    }
                    let _ = handle.emit_to("main", "resync", pid);
                } else if tx.send(frame).is_err() {
                    break;
                }
            }
            if !lost.swap(true, Ordering::AcqRel) {
                let _ = handle.emit_to("main", "offline", pid);
            }
        });
        let mut server = Self {
            workspace_tools: profile.as_ref().is_some_and(|p| p["workspace"] == true),
            model: profile
                .as_ref()
                .and_then(|p| p["model"].as_str().map(str::to_owned)),
            child,
            input,
            replies,
            events,
            subscription: None,
            next: 0,
            disconnected,
        };
        if let Some(config) = profile {
            writeln!(server.input, "{}", config).map_err(|_| "无法配置模型")?;
        }
        let version = server.call("initialize", json!({"protocol_version":2}))?;
        if version["protocol_version"] != 2
            || !version["methods"].as_array().is_some_and(|methods| {
                [
                    "session.list",
                    "session.create",
                    "session.switch",
                    "session.history",
                    "session.thread",
                    "runtime.snapshot",
                    "events.subscribe",
                    "events.unsubscribe",
                    "input.queue",
                    "run.controls",
                    "run.decide",
                    "run.activity",
                    "activity.list",
                    "question.pending",
                    "question.answer",
                ]
                .iter()
                .all(|name| methods.iter().any(|method| method.as_str() == Some(*name)))
            })
        {
            return Err("协议版本不匹配".into());
        }
        if probe {
            server.observe("main")?;
        }
        Ok(server)
    }

    // The host serializes calls. The reader continues processing events during each wait.
    fn call(&mut self, method: &str, params: Value) -> Reply {
        self.next += 1;
        let request = json!({"jsonrpc":"2.0","method":method,"id":self.next,"params":params});
        writeln!(self.input, "{request}").map_err(|_| "运行时连接中断")?;
        let response = self
            .replies
            .recv_timeout(Duration::from_secs(7))
            .map_err(|_| {
                self.disconnected.store(true, Ordering::Release);
                "运行时未响应"
            })?;
        if response["id"] != self.next || response["jsonrpc"] != "2.0" {
            self.disconnected.store(true, Ordering::Release);
            return Err("响应序号或协议错误".into());
        }
        if let Some(error) = response.get("error") {
            return Err(format!("{} · {}", error["code"], error["message"]));
        }
        Ok(response["result"].clone())
    }

    fn observe(&mut self, session: &str) -> Reply {
        if let Some(id) = self.subscription.take() {
            self.call("events.unsubscribe", json!({"subscription_id":id}))?;
        }
        let snapshot = self.call("runtime.snapshot", json!({"session":session}))?;
        let reply = self.call(
            "events.subscribe",
            json!({"session":session,"cursor":snapshot["cursor"]}),
        )?;
        self.subscription = Some(
            reply["subscription_id"]
                .as_str()
                .ok_or("订阅失败")?
                .to_owned(),
        );
        Ok(snapshot)
    }

    fn inspect(&mut self) -> Reply {
        let snap = self.call("runtime.snapshot", json!({"session":"main"}))?;
        let messages = self.call("session.history", json!({"session":"main","limit":1}))?;
        Ok(
            json!({"pid":self.child.id(),"snapshot":snap,"messages":messages,
                  "events":&*self.events.lock().unwrap()}),
        )
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Intentional replacement (model change) is not a connection failure.
        self.disconnected.store(true, Ordering::Release);
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = writeln!(
                self.input,
                "{}",
                json!({"jsonrpc":"2.0","method":"shutdown","id":0})
            );
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if matches!(self.child.try_wait(), Ok(Some(_))) {
                    return;
                }
                thread::sleep(Duration::from_millis(25));
            }
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

#[derive(Default)]
struct Host {
    runtime: Mutex<Option<Server>>,
}

// No executable, filesystem path, arbitrary method or model configuration crosses this boundary.
fn request(action: &str, mut params: Value) -> Result<(&'static str, Value), String> {
    let method = match action {
        "submit" => "input.submit",
        "pause" => "run.pause",
        "resume" => "run.resume",
        "cancel" => "run.cancel",
        "decide" => "run.decide",
        "ack" => "delivery.ack",
        _ => return Err("不支持的操作".into()),
    };
    if !params.is_object() || params.to_string().len() > 2048 {
        return Err("参数无效".into());
    }
    params["session"] = json!("main");
    if action == "submit" {
        params["text"] = json!("读取 sample.md 并核对校验值");
        params["mode"] = json!("queue");
    }
    Ok((method, params))
}

#[tauri::command]
async fn probe(app: AppHandle, action: String, params: Value) -> Reply {
    tauri::async_runtime::spawn_blocking(move || {
        if app.config().identifier != "local.penguin.probe" {
            return Err("验证入口不可用".into());
        }
        let state = app.state::<Host>();
        let mut guard = state.runtime.lock().unwrap();
        let server = connected(&mut guard, &app, action == "connect")?;
        match action.as_str() {
            "connect" | "inspect" => server.inspect(),
            _ => {
                let (method, body) = request(&action, params)?;
                server.call(method, body)
            }
        }
    })
    .await
    .map_err(|_| "宿主调用失败")?
}

fn connected<'a>(
    slot: &'a mut Option<Server>,
    app: &AppHandle,
    reconnect: bool,
) -> Result<&'a mut Server, String> {
    if reconnect {
        if slot.as_mut().is_some_and(|s| {
            s.disconnected.load(Ordering::Acquire) || !matches!(s.child.try_wait(), Ok(None))
        }) {
            slot.take();
        }
        if slot.is_none() {
            *slot = Some(Server::spawn(app, None)?);
        }
    }
    slot.as_mut().ok_or("未连接".into())
}

mod desktop;

fn show_main(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, _, _| {
            show_main(app)
        }))
        .manage(Host::default())
        .invoke_handler(tauri::generate_handler![
            probe,
            desktop::session,
            desktop::configure,
            desktop::model_profile,
            desktop::open_workspace,
            desktop::chat
        ])
        .on_window_event(|win, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = win.hide();
            }
        })
        .build(tauri::generate_context!())
        .expect("Penguin")
        .run(|app, event| match event {
            #[cfg(target_os = "macos")]
            RunEvent::Reopen { .. } => {
                show_main(app);
            }
            RunEvent::Exit => {
                app.state::<Host>().runtime.lock().unwrap().take();
            }
            _ => {}
        });
}

#[test]
fn bridge_limits() {
    assert!(request("shutdown", json!({})).is_err());
    assert!(request("submit", Value::Null).is_err());
    let (_, body) = request("submit", json!({"session":"other","text":"replace"})).unwrap();
    assert_eq!(body["session"], "main");
    assert_eq!(body["mode"], "queue");
    assert_ne!(body["text"], "replace");
}
