use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
};

use crate::client::*;
use crate::port_forward_proto::{self as pf_proto, ChannelCommand};
use hbb_common::{
    allow_err, anyhow, bail,
    bytes::Bytes,
    config::READ_TIMEOUT,
    futures::{FutureExt, SinkExt, StreamExt},
    log,
    message_proto::*,
    protobuf::Message as _,
    rendezvous_proto::ConnType,
    tcp, timeout,
    tokio::{self, net::TcpStream, sync::mpsc, time::Duration},
    tokio_util::codec::{BytesCodec, Framed},
    ResultType, Stream,
};

/// 隧道当前状态，供界面展示（用户需要知道现在到底走直连还是中继）。
/// 用 Mutex 静态量而不是走配置，避免频繁写配置文件。
///
/// 按 peer id 分条目存放：同时开多条隧道、或者在多个会话之间切换时，
/// 界面只会看到自己那条隧道的状态。原来是单个全局槽，A 页面会显示 B 的
/// 本地端口/累计流量/最近失败原因（新会话首屏还会直接显示上一次的报错）。
#[derive(Clone, Default)]
struct TunnelStatus {
    /// 当前活跃的转发连接数（每来一个本地 TCP 连接算一条）。
    active: usize,
    /// 最近一次连接是否直连（false = 走中继）。
    direct: bool,
    /// 最近一次连接是否应用层加密。
    secure: bool,
    local_port: i32,
    remote_host: String,
    remote_port: i32,
    /// 累计转发字节。
    bytes: u64,
    /// 最近一次失败原因（空 = 没失败过）。
    last_error: String,
    /// 当前阶段（0=本地监听，1=连接被控端，2=登录验证，3=隧道就绪，4=转发中）。
    step: u8,
    /// 当前阶段的机器标识。
    stage: String,
    /// 当前阶段的详细描述，供界面显示实时进展。
    stage_text: String,
    /// 最近一次失败是否发生在当前阶段。
    failed: bool,
    /// 打洞/中继阶段上报（来自 Client::start）。
    punch_status: String,
    punch_info: String,
    /// 是否已有一条可复用的（多路复用）隧道会话。
    ready: bool,
}

// Vec 可以用 const 初始化（HashMap 不行），条目数等于"用过端口转发的 peer 数"，很小。
static TUNNEL_STATUS: Mutex<Vec<(String, TunnelStatus)>> = Mutex::new(Vec::new());

fn with_status(peer_id: &str, f: impl FnOnce(&mut TunnelStatus)) {
    let Ok(mut v) = TUNNEL_STATUS.lock() else {
        return;
    };
    let idx = match v.iter().position(|(id, _)| id == peer_id) {
        Some(i) => i,
        None => {
            v.push((peer_id.to_owned(), TunnelStatus::default()));
            v.len() - 1
        }
    };
    f(&mut v[idx].1);
}

fn status_set_stage(peer_id: &str, step: u8, stage: &str, text: &str) {
    with_status(peer_id, |s| {
        s.step = step;
        s.stage = stage.to_owned();
        s.stage_text = text.to_owned();
        s.failed = false;
    });
}

fn status_set_failed_text(peer_id: &str, text: &str) {
    with_status(peer_id, |s| {
        s.stage_text = text.to_owned();
        s.failed = true;
    });
}

fn status_set_listening(peer_id: &str, local_port: i32, remote_host: &str, remote_port: i32) {
    with_status(peer_id, |s| {
        s.local_port = local_port;
        s.remote_host = remote_host.to_owned();
        s.remote_port = remote_port;
        s.step = 0;
        s.stage = "listening".to_owned();
        s.stage_text = format!("本地 127.0.0.1:{} 等待本地客户端连接", local_port);
        s.failed = false;
        s.last_error.clear();
    });
}

fn status_begin_connection(peer_id: &str, text: &str) {
    with_status(peer_id, |s| {
        s.step = 4;
        s.stage = "local_connected".to_owned();
        s.stage_text = text.to_owned();
        s.failed = false;
        s.last_error.clear();
        s.punch_status.clear();
        s.punch_info.clear();
    });
}

/// 由 `Client::start` 的 `Interface::report_punch_status` 转发进来，
/// 让界面在「连接被控端」阶段能看到打洞/中继的子阶段进展。
pub(crate) fn status_set_punch(peer_id: &str, status: &str, info: &str) {
    with_status(peer_id, |s| {
        s.punch_status = status.to_owned();
        s.punch_info = info.to_owned();
    });
}

fn status_set_connected(
    peer_id: &str,
    direct: bool,
    secure: bool,
    local_port: i32,
    remote_host: &str,
    remote_port: i32,
) {
    with_status(peer_id, |s| {
        s.active = s.active.saturating_add(1);
        s.ready = false;
        s.direct = direct;
        s.secure = secure;
        s.local_port = local_port;
        s.remote_host = remote_host.to_owned();
        s.remote_port = remote_port;
        s.last_error.clear();
        s.step = 4;
        s.stage = "forwarding".to_owned();
        s.stage_text = format!(
            "隧道已建立（{}），正在转发数据",
            if direct { "直连" } else { "中继" }
        );
        s.failed = false;
    });
}

/// 预认证完成、等待本地客户端连接：持久隧道已就绪。
fn status_set_ready(
    peer_id: &str,
    direct: bool,
    secure: bool,
    local_port: i32,
    remote_host: &str,
    remote_port: i32,
) {
    with_status(peer_id, |s| {
        s.active = 0;
        s.ready = true;
        s.direct = direct;
        s.secure = secure;
        s.local_port = local_port;
        s.remote_host = remote_host.to_owned();
        s.remote_port = remote_port;
        s.step = 3;
        s.stage = "ready".to_owned();
        s.stage_text = format!(
            "隧道已就绪（{}），等待本地客户端连接",
            if direct { "直连" } else { "中继" }
        );
        s.failed = false;
        s.last_error.clear();
    });
}

fn status_set_forwarding(peer_id: &str, active: usize) {
    with_status(peer_id, |s| {
        s.active = active;
        s.step = 4;
        s.stage = "forwarding".to_owned();
        s.stage_text = format!("复用已建立的通道转发数据（当前 {} 条连接）", active);
        s.failed = false;
        s.last_error.clear();
    });
}

fn status_set_mux_closed(peer_id: &str, active: usize, nbytes: u64, error: Option<&str>) {
    with_status(peer_id, |s| {
        s.active = active;
        s.bytes = s.bytes.saturating_add(nbytes);
        if let Some(err) = error {
            s.last_error = err.to_owned();
            s.failed = true;
            s.stage_text = format!("复用通道转发失败：{err}");
        } else if active == 0 && !s.failed && s.last_error.is_empty() {
            if s.ready {
                s.step = 3;
                s.stage = "ready".to_owned();
                s.stage_text = if s.local_port > 0 {
                    format!(
                        "隧道已就绪（{}），本地 127.0.0.1:{} 等待本地客户端连接",
                        if s.direct { "直连" } else { "中继" },
                        s.local_port
                    )
                } else {
                    "隧道已就绪，等待本地客户端连接".to_owned()
                };
            } else {
                s.step = 0;
                s.stage = "listening".to_owned();
                s.stage_text = if s.local_port > 0 {
                    format!("本地 127.0.0.1:{} 等待本地客户端连接", s.local_port)
                } else {
                    "等待本地客户端连接".to_owned()
                };
            }
        }
    });
}

fn status_set_session_lost(peer_id: &str, err: &str) {
    with_status(peer_id, |s| {
        s.active = 0;
        s.ready = false;
        s.last_error = err.to_owned();
        s.failed = true;
        s.stage = "disconnected".to_owned();
        s.stage_text = format!("隧道连接已断开：{err}；下一个本地连接将重新建立通道");
    });
}

fn status_set_closed(peer_id: &str, nbytes: u64) {
    with_status(peer_id, |s| {
        s.active = s.active.saturating_sub(1);
        s.bytes = s.bytes.saturating_add(nbytes);
        if s.active == 0 && !s.failed && s.last_error.is_empty() {
            s.step = 0;
            s.stage = "listening".to_owned();
            s.stage_text = if s.local_port > 0 {
                format!("本地 127.0.0.1:{} 等待本地客户端连接", s.local_port)
            } else {
                "等待本地客户端连接".to_owned()
            };
        }
    });
}

fn status_set_error(peer_id: &str, err: &str) {
    with_status(peer_id, |s| {
        s.ready = false;
        s.last_error = err.to_owned();
        s.failed = true;
    });
}

/// 监听退出（用户关闭标签页/会话结束）时清零，避免下一次会话首屏带着旧数据。
fn status_reset(peer_id: &str) {
    if let Ok(mut v) = TUNNEL_STATUS.lock() {
        v.retain(|(id, _)| id != peer_id);
    }
}

/// 供界面读取的隧道状态（JSON）。
/// 通过已有的 `main_get_common("port-forward-status:<peer id>")` 通道下发，
/// 不需要新增 FFI 绑定；不带 peer id 时返回最近一次使用的那条（兼容旧调用）。
pub fn status_json(peer_id: Option<&str>) -> String {
    let s = match TUNNEL_STATUS.lock() {
        Ok(v) => {
            let found = match peer_id {
                Some(id) => v.iter().find(|(pid, _)| pid == id).map(|(_, s)| s.clone()),
                None => v.last().map(|(_, s)| s.clone()),
            };
            match found {
                Some(s) => s,
                None => return String::new(),
            }
        }
        Err(_) => return String::new(),
    };
    serde_json::json!({
        "active": s.active,
        "direct": s.direct,
        "secure": s.secure,
        "local_port": s.local_port,
        "remote_host": s.remote_host,
        "remote_port": s.remote_port,
        "bytes": s.bytes,
        "last_error": s.last_error,
        "step": s.step,
        "stage": s.stage,
        "stage_text": s.stage_text,
        "failed": s.failed,
        "punch_status": s.punch_status,
        "punch_info": s.punch_info,
    })
    .to_string()
}

fn run_rdp(port: u16) -> ResultType<()> {
    // mstsc 连接 RDP 时只认 TERMSRV/<host> 类型的凭据。旧实现有两个问题：
    //   1) 用 "cmdkey /generic:localhost" 保存——/generic: 本身是合法的，
    //      但它存的是「通用凭据」，mstsc 不读这个类型，所以配置里的账号密码
    //      从来没被 RDP 登录用上；
    //   2) 只用 "/delete:localhost" 删除——删的是通用凭据，删不掉残留的
    //      TERMSRV/localhost，导致 mstsc 一直自动用旧凭据登录、不弹输入框，
    //      用户无法选择或自行输入用户名密码。
    // 这里两种 target 都清理一遍，回到干净状态；有预存凭据时按 TERMSRV 的
    // 正确类型写入；没有预存凭据时保持清理结果，让 mstsc 正常弹框现场输入。
    // 这样「预存的自动带上」与「连接时现场输入」两种方式都可用。
    for target in ["localhost", "TERMSRV/localhost"] {
        // 删除失败是常态（本来就没有这条凭据），只记日志，不影响后续流程。
        if let Err(err) = std::process::Command::new("cmdkey")
            .arg(format!("/delete:{}", target))
            .output()
        {
            log::info!("run_rdp: delete credential {} failed: {err}", target);
        }
    }
    let username = std::env::var("rdp_username").unwrap_or_default();
    let password = std::env::var("rdp_password").unwrap_or_default();
    if !username.is_empty() || !password.is_empty() {
        let mut args = vec!["/add:TERMSRV/localhost".to_owned()];
        if !username.is_empty() {
            args.push(format!("/user:{}", username));
        }
        if !password.is_empty() {
            args.push(format!("/pass:{}", password));
        }
        // 不打印 args：里面含明文密码，避免泄露到日志/控制台。
        log::info!("run_rdp: saving RDP credentials for TERMSRV/localhost");
        if let Err(err) = std::process::Command::new("cmdkey").args(&args).output() {
            // 存凭据失败不致命：mstsc 仍然会弹框让用户现场输入。
            log::warn!("run_rdp: cmdkey add failed, mstsc will prompt instead: {err}");
        }
    } else {
        log::info!("run_rdp: no saved RDP credentials, mstsc will prompt for them");
    }
    // mstsc 拉起失败（被组策略禁用、精简系统没有 mstsc.exe 等）必须报出来：
    // 原来 `.spawn().ok()` 把错误丢掉，隧道照样显示"已连接"，用户看不到 RDP 窗口
    // 也没有任何提示。
    std::process::Command::new("mstsc")
        .arg(format!("/v:localhost:{}", port))
        .spawn()
        .map(|_| ())
        .map_err(|err| anyhow::anyhow!("无法启动 mstsc: {err}"))
}

/// 会话结束时清掉为 mstsc 写进本机凭据库的 RDP 密码。
///
/// 不清的话，审计过 A 机之后密码会一直留在本机：之后任何手工的
/// `mstsc localhost` 都会拿被审计机器的账号自动登录（凭据残留 + 用错账号）。
#[cfg(target_os = "windows")]
pub fn clear_rdp_credentials() {
    for target in ["localhost", "TERMSRV/localhost"] {
        std::process::Command::new("cmdkey")
            .arg(format!("/delete:{}", target))
            .output()
            .ok();
    }
}

#[cfg(not(target_os = "windows"))]
pub fn clear_rdp_credentials() {}

struct ConnectedTunnel {
    stream: Stream,
    direct: bool,
    secure: bool,
    keep_alive: Option<mpsc::UnboundedSender<()>>,
    mux: bool,
}

enum LoginOutcome {
    Connected(ConnectedTunnel),
    Aborted,
    Closed,
}

enum ListenerSession {
    Mux {
        open_tx: mpsc::UnboundedSender<TcpStream>,
        task: tokio::task::JoinHandle<()>,
    },
    Legacy(ConnectedTunnel),
}

enum AttachResult {
    Session(ListenerSession),
    Legacy,
    Failed,
    Closed,
}

struct MuxLocalChannel {
    tx: mpsc::UnboundedSender<ChannelCommand>,
    task: tokio::task::JoinHandle<()>,
}

struct MuxChannels {
    map: HashMap<u32, MuxLocalChannel>,
}

impl MuxChannels {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
        }
    }

    fn len(&self) -> usize {
        self.map.len()
    }

    fn contains(&self, id: u32) -> bool {
        self.map.contains_key(&id)
    }

    fn get(&self, id: &u32) -> Option<&MuxLocalChannel> {
        self.map.get(id)
    }

    fn insert(&mut self, id: u32, channel: MuxLocalChannel) {
        self.map.insert(id, channel);
    }

    fn remove(&mut self, id: &u32) {
        self.map.remove(id);
    }

    fn abort_all(&mut self) {
        for (_, channel) in self.map.drain() {
            channel.task.abort();
        }
    }
}

impl Drop for MuxChannels {
    fn drop(&mut self) {
        self.abort_all();
    }
}

enum MuxControl {
    ChannelClosed {
        id: u32,
        nbytes: u64,
        error: Option<String>,
    },
}

fn alloc_channel_id(next_id: &mut u32, channels: &MuxChannels) -> u32 {
    loop {
        let id = *next_id;
        *next_id = if id == u32::MAX { 1 } else { id + 1 };
        if !channels.contains(id) {
            return id;
        }
    }
}

pub async fn listen(
    id: String,
    password: String,
    port: i32,
    interface: impl Interface,
    ui_receiver: mpsc::UnboundedReceiver<Data>,
    key: &str,
    token: &str,
    lc: Arc<RwLock<LoginConfigHandler>>,
    remote_host: String,
    remote_port: i32,
) -> ResultType<()> {
    let listener = tcp::new_listener(format!("127.0.0.1:{}", port), true).await?;
    let addr = listener.local_addr()?;
    log::info!("listening on port {:?}", addr);
    let is_rdp = port == 0;
    // 用户可见反馈：原实现只有一行 log，界面上完全看不出隧道有没有起来。
    // RDP（port==0）会自己拉起 mstsc，不需要额外弹窗。
    if !is_rdp {
        interface.msgbox(
            "success",
            "Port Forward",
            &format!(
                "本地 {} 已开始监听\n{} -> {}:{}",
                addr, id, remote_host, remote_port
            ),
            "",
        );
    }
    lc.write().unwrap().port_forward = (remote_host.clone(), remote_port);
    if is_rdp {
        if let Err(err) = run_rdp(addr.port()) {
            status_set_error(&id, &err.to_string());
            interface.msgbox("error", "RDP", &err.to_string(), "");
            return Err(err);
        }
    }
    let mut ui_receiver = ui_receiver;
    // 注意：循环里的 `addr` 是被 accept 的连接方地址（临时端口），
    // 状态里要显示的是隧道自己的本地监听端口，所以先存下来。
    let listen_port = addr.port() as i32;
    if !is_rdp {
        status_set_listening(&id, listen_port, &remote_host, remote_port);
    }

    // 监听一开始就先建立并认证一条到被控端的通道。新版本客户端/被控端
    // 会基于这条通道做多路复用，本地有多个 SSH 等连接时只复用、不再
    // 逐个连接+登录（避免每次本地连接都在登录完成前被 SSH 断开）。
    // 旧版对端退化为一次性通道，等第一个本地连接到来后再转发。
    let mut session: Option<ListenerSession> = None;
    match connect_and_login(
        &id,
        &password,
        &mut ui_receiver,
        interface.clone(),
        key,
        token,
        is_rdp,
    )
    .await
    {
        Ok(LoginOutcome::Connected(conn)) => {
            if conn.mux {
                let direct = conn.direct;
                let secure = conn.secure;
                let (open_tx, task) = spawn_mux_session(
                    id.clone(),
                    listen_port,
                    conn.stream,
                    conn.keep_alive,
                    interface.clone(),
                );
                status_set_ready(&id, direct, secure, listen_port, &remote_host, remote_port);
                session = Some(ListenerSession::Mux { open_tx, task });
                log::info!("port forward: persistent mux session ready");
            } else {
                log::info!(
                    "port forward: peer does not support persistent mux, using legacy connection"
                );
                session = Some(ListenerSession::Legacy(conn));
            }
        }
        Ok(LoginOutcome::Aborted) => {
            status_set_error(&id, "登录验证失败");
            status_set_failed_text(&id, "登录验证失败，请查看提示");
            status_set_closed(&id, 0);
            log::info!("port forward: pre-connect aborted during login");
        }
        Ok(LoginOutcome::Closed) => {
            log::info!("port forward: closed by UI during pre-connect");
            status_reset(&id);
            if is_rdp {
                clear_rdp_credentials();
            }
            return Ok(());
        }
        Err(err) => {
            log::warn!("port forward: pre-connect failed: {err}");
            status_set_error(&id, &err.to_string());
            status_set_failed_text(&id, &format!("连接失败：{err}"));
            status_set_closed(&id, 0);
            interface.on_establish_connection_error(err.to_string());
        }
    }

    'listen: loop {
        tokio::select! {
            res = listener.accept() => {
                let Ok((forward, addr)) = res else {
                    continue;
                };
                log::info!("new connection from {:?}", addr);
                status_begin_connection(
                    &id,
                    &format!("本地客户端 {} 已接入，准备转发数据", addr),
                );
                let mut forward = Some(forward);
                match session.take() {
                    Some(ListenerSession::Mux { open_tx, task }) => {
                        if task.is_finished() {
                            task.abort();
                            log::warn!("port forward: mux session has finished, reconnecting");
                        } else if let Some(local) = forward.take() {
                            match open_tx.send(local) {
                                Ok(()) => {
                                    session = Some(ListenerSession::Mux { open_tx, task });
                                    continue;
                                }
                                Err(err) => {
                                    task.abort();
                                    forward = Some(err.0);
                                    log::warn!("port forward: mux session closed, reconnecting");
                                }
                            }
                        }
                    }
                    Some(ListenerSession::Legacy(conn)) => {
                        if let Some(local) = forward.take() {
                            start_legacy_forward(
                                local,
                                conn,
                                &id,
                                listen_port,
                                &remote_host,
                                remote_port,
                                interface.clone(),
                                addr,
                            );
                            continue;
                        }
                    }
                    None => {}
                }
                let Some(forward) = forward else {
                    continue;
                };
                match establish_and_attach(
                    forward,
                    addr,
                    &id,
                    &password,
                    &mut ui_receiver,
                    interface.clone(),
                    key,
                    token,
                    is_rdp,
                    &remote_host,
                    remote_port,
                    listen_port,
                )
                .await
                {
                    AttachResult::Session(new_session) => {
                        session = Some(new_session);
                    }
                    AttachResult::Legacy | AttachResult::Failed => {}
                    AttachResult::Closed => {
                        break 'listen;
                    }
                }
            }
            d = ui_receiver.recv() => {
                match d {
                    Some(Data::Close) | None => {
                        break 'listen;
                    }
                    Some(Data::NewRDP) => {
                        if let Err(err) = run_rdp(addr.port()) {
                            status_set_error(&id, &err.to_string());
                            interface.msgbox("error", "RDP", &err.to_string(), "");
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if let Some(ListenerSession::Mux { task, .. }) = session.take() {
        task.abort();
    }
    // 监听结束（关闭标签/会话结束）：清掉这条隧道的状态，下次会话从零开始。
    status_reset(&id);
    if is_rdp {
        clear_rdp_credentials();
    }
    Ok(())
}

async fn establish_and_attach(
    forward: TcpStream,
    addr: std::net::SocketAddr,
    id: &str,
    password: &str,
    ui_receiver: &mut mpsc::UnboundedReceiver<Data>,
    interface: impl Interface,
    key: &str,
    token: &str,
    is_rdp: bool,
    remote_host: &str,
    remote_port: i32,
    listen_port: i32,
) -> AttachResult {
    match connect_and_login(
        id,
        password,
        ui_receiver,
        interface.clone(),
        key,
        token,
        is_rdp,
    )
    .await
    {
        Ok(LoginOutcome::Connected(conn)) => {
            if conn.mux {
                let direct = conn.direct;
                let secure = conn.secure;
                let (open_tx, task) = spawn_mux_session(
                    id.to_owned(),
                    listen_port,
                    conn.stream,
                    conn.keep_alive,
                    interface.clone(),
                );
                status_set_ready(id, direct, secure, listen_port, remote_host, remote_port);
                match open_tx.send(forward) {
                    Ok(()) => AttachResult::Session(ListenerSession::Mux { open_tx, task }),
                    Err(err) => {
                        task.abort();
                        drop(err);
                        status_set_error(id, "端口转发会话启动失败");
                        status_set_failed_text(id, "端口转发会话启动失败");
                        status_set_closed(id, 0);
                        interface.on_establish_connection_error("端口转发会话启动失败".to_owned());
                        AttachResult::Failed
                    }
                }
            } else {
                start_legacy_forward(
                    forward,
                    conn,
                    id,
                    listen_port,
                    remote_host,
                    remote_port,
                    interface,
                    addr,
                );
                AttachResult::Legacy
            }
        }
        Ok(LoginOutcome::Aborted) => {
            status_set_error(id, "登录验证失败");
            status_set_failed_text(id, "登录验证失败，请查看提示");
            status_set_closed(id, 0);
            log::info!(
                "port forward: connection aborted during login from {:?}",
                addr
            );
            AttachResult::Failed
        }
        Ok(LoginOutcome::Closed) => AttachResult::Closed,
        Err(err) => {
            log::warn!("port forward: login failed from {:?}: {err}", addr);
            status_set_error(id, &err.to_string());
            status_set_failed_text(id, &format!("连接失败：{err}"));
            status_set_closed(id, 0);
            interface.on_establish_connection_error(err.to_string());
            AttachResult::Failed
        }
    }
}

fn start_legacy_forward(
    forward: TcpStream,
    conn: ConnectedTunnel,
    id: &str,
    listen_port: i32,
    remote_host: &str,
    remote_port: i32,
    interface: impl Interface,
    addr: std::net::SocketAddr,
) {
    status_set_connected(
        id,
        conn.direct,
        conn.secure,
        listen_port,
        remote_host,
        remote_port,
    );
    let id = id.to_owned();
    let target = format!("{}:{}", remote_host, remote_port);
    let forward = Framed::new(forward, BytesCodec::new());
    let ConnectedTunnel {
        stream,
        secure,
        keep_alive,
        ..
    } = conn;
    tokio::spawn(async move {
        let began = std::time::Instant::now();
        match run_forward(forward, stream, secure, keep_alive).await {
            Ok(nbytes) => {
                let elapsed = began.elapsed();
                log::info!(
                    "connection from {:?} closed ({} bytes, {:?})",
                    addr,
                    nbytes,
                    elapsed
                );
                // 秒断且零字节：几乎一定是目标端口没开/被拒绝。
                // 原实现这里只写 log，界面上毫无反馈，用户以为隧道没生效。
                if nbytes == 0 && elapsed.as_secs() < 2 {
                    status_set_error(&id, "目标端口没有服务在监听，或被防火墙/对端拒绝");
                    status_set_failed_text(&id, "目标端口没有服务在监听，或被防火墙/对端拒绝");
                    status_set_closed(&id, nbytes);
                    interface.msgbox(
                        "error",
                        "Port Forward",
                        &format!(
                            "{} 立即断开了连接（0 字节）。\n目标端口可能没有服务在监听，或被防火墙/对端拒绝。",
                            target
                        ),
                        "",
                    );
                } else {
                    status_set_closed(&id, nbytes);
                }
            }
            Err(err) => {
                status_set_error(&id, &err.to_string());
                status_set_failed_text(&id, &format!("转发失败：{err}"));
                status_set_closed(&id, 0);
                interface.msgbox("error", "Error", &err.to_string(), "");
                log::info!("connection from {:?} closed with error", addr);
            }
        }
    });
}

async fn connect_and_login(
    id: &str,
    password: &str,
    ui_receiver: &mut mpsc::UnboundedReceiver<Data>,
    interface: impl Interface,
    key: &str,
    token: &str,
    is_rdp: bool,
) -> ResultType<LoginOutcome> {
    let conn_type = if is_rdp {
        ConnType::RDP
    } else {
        ConnType::PORT_FORWARD
    };
    // 中继抖动 / 对端刚上线时建立连接偶发失败，重试几次再报错，避免隧道一用就断。
    let mut started = None;
    let mut last_err = None;
    for attempt in 0..3u32 {
        status_set_stage(
            id,
            1,
            "connecting_peer",
            &format!("正在连接被控端（第 {}/3 次尝试）", attempt + 1),
        );
        match Client::start(id, key, token, conn_type, interface.clone()).await {
            Ok(v) => {
                started = Some(v);
                break;
            }
            Err(err) => {
                log::warn!(
                    "port forward: connect attempt {} failed: {err}",
                    attempt + 1
                );
                last_err = Some(err);
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(600 * (1u64 << attempt)))
                        .await;
                }
            }
        }
    }
    let ((mut stream, direct, _pk, _kcp, _stream_type), (feedback, rendezvous_server, ..)) =
        match started {
            Some(v) => v,
            None => {
                return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("无法连接被控端")));
            }
        };
    interface.update_direct(Some(direct));
    let mut received = false;
    status_set_stage(id, 2, "authenticating", "被控端已连接，正在进行登录验证");

    // 这个 sender 一旦被 drop，健康检查连接就会关闭（hc_connection_ 里 rx.recv() 返回 None）。
    // 必须一直持有到转发/复用期间，否则转发期间没有心跳，中继/对端可能把会话判死。
    let keep_alive = hc_connection(feedback, rendezvous_server, token).await;

    // 被控端版本，登录成功后从 PeerInfo 里取；用它来决定隧道是否加密及能否多路复用。
    let mut peer_version = String::new();

    loop {
        tokio::select! {
            res = timeout(READ_TIMEOUT, stream.next()) => match res {
                Err(_) => {
                    bail!("Timeout");
                }
                Ok(Some(Ok(bytes))) => {
                    if !received {
                        received = true;
                        interface.update_received(true);
                    }
                    let msg_in = Message::parse_from_bytes(&bytes)?;
                    match msg_in.union {
                        Some(message::Union::Hash(hash)) => {
                            interface.handle_hash(password, hash, &mut stream).await;
                        }
                        Some(message::Union::LoginResponse(lr)) => match lr.union {
                            Some(login_response::Union::Error(err)) => {
                                if !interface.handle_login_error(&err) {
                                    return Ok(LoginOutcome::Aborted);
                                }
                            }
                            Some(login_response::Union::PeerInfo(pi)) => {
                                peer_version = pi.version.clone();
                                interface.handle_peer_info(pi);
                                status_set_stage(
                                    id,
                                    2,
                                    "authenticated",
                                    "登录验证通过，正在建立转发通道",
                                );
                                break;
                            }
                            _ => {}
                        },
                        Some(message::Union::TestDelay(t)) => {
                            interface.handle_test_delay(t, &mut stream).await;
                        }
                        _ => {}
                    }
                }
                Ok(Some(Err(err))) => {
                    bail!("Connection closed: {}", err);
                }
                _ => {
                    bail!("Reset by the peer");
                }
            },
            d = ui_receiver.recv() => {
                match d {
                    Some(Data::Login((os_username, os_password, password, remember))) => {
                        interface.handle_login_from_ui(os_username, os_password, password, remember, &mut stream).await;
                    }
                    Some(Data::Message(msg)) => {
                        allow_err!(stream.send(&msg).await);
                    }
                    Some(Data::Close) | None => {
                        log::info!("port forward: closed by UI during login");
                        return Ok(LoginOutcome::Closed);
                    }
                    _ => {}
                }
            },
        }
    }
    // 两端都支持时保留会话密钥（加密帧传输）；否则退回裸流（兼容旧版）。
    // 注意：set_raw() 会顺带清掉 secretbox 密钥，所以加密模式下不能调用它。
    let encrypted = crate::is_support_tunnel_encryption(&peer_version);
    if encrypted {
        log::info!("port forward: 端到端加密已启用 (peer {peer_version})");
    } else {
        log::info!("port forward: 对端 {peer_version} 不支持加密，退回裸流");
        stream.set_raw();
    }
    let mux = encrypted && pf_proto::is_support_port_forward_mux(&peer_version);
    if mux {
        log::info!("port forward: 启用持久复用隧道 (peer {peer_version})");
    } else {
        log::info!("port forward: 对端 {peer_version} 不支持持久复用，使用单连接模式");
    }
    Ok(LoginOutcome::Connected(ConnectedTunnel {
        stream,
        direct,
        secure: encrypted,
        keep_alive,
        mux,
    }))
}

fn spawn_mux_session(
    id: String,
    listen_port: i32,
    stream: Stream,
    keep_alive: Option<mpsc::UnboundedSender<()>>,
    interface: impl Interface,
) -> (
    mpsc::UnboundedSender<TcpStream>,
    tokio::task::JoinHandle<()>,
) {
    let (open_tx, open_rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(run_mux_session(
        id,
        listen_port,
        stream,
        keep_alive,
        open_rx,
        interface,
    ));
    (open_tx, task)
}

async fn run_mux_session(
    id: String,
    _listen_port: i32,
    mut stream: Stream,
    _keep_alive: Option<mpsc::UnboundedSender<()>>,
    mut open_rx: mpsc::UnboundedReceiver<TcpStream>,
    interface: impl Interface,
) {
    let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(128);
    let (ctl_tx, mut ctl_rx) = mpsc::unbounded_channel::<MuxControl>();
    let (ui_err_tx, mut ui_err_rx) = mpsc::unbounded_channel::<String>();
    let ui_interface = interface.clone();
    tokio::spawn(async move {
        while let Some(text) = ui_err_rx.recv().await {
            ui_interface.msgbox("error", "Port Forward", &text, "");
        }
    });
    let mut channels = MuxChannels::new();
    let result = run_mux_loop(
        id.clone(),
        &mut stream,
        &mut open_rx,
        &mut channels,
        out_tx,
        &mut out_rx,
        ctl_tx,
        &mut ctl_rx,
        ui_err_tx,
    )
    .await;
    let open_channels = channels.len();
    channels.abort_all();
    if let Err(err) = result {
        let err = err.to_string();
        status_set_session_lost(&id, &err);
        if open_channels > 0 {
            interface.msgbox(
                "error",
                "Port Forward",
                &format!("端口转发隧道已断开：{err}"),
                "",
            );
        }
    }
}

async fn run_mux_loop(
    id: String,
    stream: &mut Stream,
    open_rx: &mut mpsc::UnboundedReceiver<TcpStream>,
    channels: &mut MuxChannels,
    out_tx: mpsc::Sender<Vec<u8>>,
    out_rx: &mut mpsc::Receiver<Vec<u8>>,
    ctl_tx: mpsc::UnboundedSender<MuxControl>,
    ctl_rx: &mut mpsc::UnboundedReceiver<MuxControl>,
    ui_err_tx: mpsc::UnboundedSender<String>,
) -> ResultType<()> {
    let mut next_channel_id: u32 = 1;
    loop {
        tokio::select! {
            Some(local) = open_rx.recv() => {
                if channels.len() >= pf_proto::MAX_CHANNELS {
                    drop(local);
                    let _ = ui_err_tx.send(format!(
                        "同时转发连接数已达上限（{}），已拒绝新的本地连接",
                        pf_proto::MAX_CHANNELS
                    ));
                    continue;
                }
                let channel_id = alloc_channel_id(&mut next_channel_id, channels);
                let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<ChannelCommand>();
                let task = tokio::spawn(run_local_mux_channel(
                    channel_id,
                    local,
                    cmd_rx,
                    out_tx.clone(),
                    ctl_tx.clone(),
                ));
                channels.insert(channel_id, MuxLocalChannel { tx: cmd_tx, task });
                status_set_forwarding(&id, channels.len());
            }
            Some(frame) = out_rx.recv() => {
                match timeout(10_000, stream.send_raw(frame)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => bail!("端口转发写通道失败：{err}"),
                    Err(_) => bail!("端口转发写通道超时"),
                }
            }
            res = stream.next() => {
                match res {
                    Some(Ok(bytes)) => {
                        let (frame_type, channel_id, payload) = pf_proto::decode_frame(&bytes)?;
                        match frame_type {
                            pf_proto::FRAME_DATA => {
                                if let Some(channel) = channels.get(&channel_id) {
                                    let _ = channel
                                        .tx
                                        .send(ChannelCommand::Data(payload.as_ref().to_vec()));
                                }
                            }
                            pf_proto::FRAME_CLOSE => {
                                if let Some(channel) = channels.get(&channel_id) {
                                    let _ = channel.tx.send(ChannelCommand::Close);
                                }
                            }
                            pf_proto::FRAME_ERROR => {
                                let msg = String::from_utf8_lossy(payload.as_ref()).to_string();
                                if let Some(channel) = channels.get(&channel_id) {
                                    let _ = ui_err_tx.send(msg.clone());
                                    let _ = channel.tx.send(ChannelCommand::Error(msg));
                                }
                            }
                            _ => bail!("端口转发收到非法帧类型：{}", frame_type),
                        }
                    }
                    Some(Err(err)) => bail!("端口转发读通道失败：{err}"),
                    None => bail!("端口转发通道已被对端关闭"),
                }
            }
            Some(control) = ctl_rx.recv() => {
                match control {
                    MuxControl::ChannelClosed { id: channel_id, nbytes, error } => {
                        channels.remove(&channel_id);
                        status_set_mux_closed(&id, channels.len(), nbytes, error.as_deref());
                    }
                }
            }
        }
    }
}

async fn run_local_mux_channel(
    channel_id: u32,
    local: TcpStream,
    mut cmd_rx: mpsc::UnboundedReceiver<ChannelCommand>,
    out_tx: mpsc::Sender<Vec<u8>>,
    ctl_tx: mpsc::UnboundedSender<MuxControl>,
) {
    let mut local = Framed::new(local, BytesCodec::new());
    let mut nbytes: u64 = 0;
    let mut error: Option<String> = None;
    let mut send_close = true;
    // 先发 OPEN 帧让被控端按需建立到目标端口的连接，再转发本地数据。
    let open = match pf_proto::encode_frame(pf_proto::FRAME_OPEN, channel_id, &[]) {
        Ok(frame) => frame,
        Err(err) => {
            error = Some(err.to_string());
            send_close = false;
            let _ = ctl_tx.send(MuxControl::ChannelClosed {
                id: channel_id,
                nbytes,
                error,
            });
            return;
        }
    };
    if out_tx.send(open).await.is_err() {
        send_close = false;
        let _ = ctl_tx.send(MuxControl::ChannelClosed {
            id: channel_id,
            nbytes,
            error,
        });
        return;
    }
    loop {
        tokio::select! {
            res = local.next() => {
                match res {
                    Some(Ok(bytes)) => {
                        nbytes = nbytes.saturating_add(bytes.len() as u64);
                        let mut failed = false;
                        for chunk in bytes.chunks(pf_proto::MAX_PAYLOAD) {
                            let frame = match pf_proto::encode_frame(
                                pf_proto::FRAME_DATA,
                                channel_id,
                                chunk,
                            ) {
                                Ok(frame) => frame,
                                Err(err) => {
                                    error = Some(err.to_string());
                                    send_close = false;
                                    failed = true;
                                    break;
                                }
                            };
                            if out_tx.send(frame).await.is_err() {
                                send_close = false;
                                failed = true;
                                break;
                            }
                        }
                        if failed {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            command = cmd_rx.recv() => {
                match command {
                    Some(ChannelCommand::Data(data)) => {
                        nbytes = nbytes.saturating_add(data.len() as u64);
                        let sent = timeout(10_000, local.send(Bytes::from(data))).await;
                        match sent {
                            Ok(Ok(())) => {}
                            Ok(Err(err)) => {
                                log::debug!("port forward mux: local write failed: {err}");
                                break;
                            }
                            Err(_) => {
                                log::debug!("port forward mux: local write timeout");
                                break;
                            }
                        }
                    }
                    Some(ChannelCommand::Error(msg)) => {
                        error = Some(msg);
                        send_close = false;
                        break;
                    }
                    Some(ChannelCommand::Close) | None => {
                        send_close = false;
                        break;
                    }
                }
            }
        }
    }
    if send_close {
        if let Ok(frame) = pf_proto::encode_frame(pf_proto::FRAME_CLOSE, channel_id, &[]) {
            let _ = out_tx.send(frame).await;
        }
    }
    let _ = ctl_tx.send(MuxControl::ChannelClosed {
        id: channel_id,
        nbytes,
        error,
    });
}

/// 攒批上限：单次转发最多合并这么大的数据，避免大流量时占用过多内存。
/// 达到上限就立刻发出，不等待。
pub(crate) const FORWARD_BATCH_MAX: usize = 64 * 1024;

/// 隧道数据转发循环（控制端）。
///
/// 原来每个 TCP 分片都立刻 `send` 一次：网页/SQL 这类一问一答的协议会产生
/// 大量小包，每个小包都要单独走一遍「加密 + 写套接字 + 对端解密」，在
/// 中继链路上尤其吃亏。这里改为**攒批**：一次最多合并到 [`FORWARD_BATCH_MAX`]。
///
/// 关键点：攒批只在「数据已经就绪」时进行（`now_or_never` 非阻塞地再取一块），
/// **不引入任何人为延迟**，所以交互式协议的往返时延不会变差。
async fn run_forward(
    forward: Framed<TcpStream, BytesCodec>,
    stream: Stream,
    encrypted: bool,
    // 持有健康检查连接的 sender，保证转发期间心跳不断（drop 即断）。
    _keep_alive: Option<mpsc::UnboundedSender<()>>,
) -> ResultType<u64> {
    log::info!("new port forwarding connection started");
    let mut forward = forward;
    let mut stream = stream;
    let mut nbytes: u64 = 0;
    loop {
        tokio::select! {
            res = forward.next() => {
                match res {
                    Some(Ok(bytes)) => {
                        let mut batch = bytes;
                        // 非阻塞地把已就绪的后续分片一并取走。
                        loop {
                            if batch.len() >= FORWARD_BATCH_MAX {
                                break;
                            }
                            match forward.next().now_or_never() {
                                Some(Some(Ok(more))) => batch.extend_from_slice(&more),
                                _ => break,
                            }
                        }
                        nbytes += batch.len() as u64;
                        let sent = if encrypted {
                            // 加密帧：走 send_raw（secretbox 加密后再发）
                            stream.send_raw(batch.to_vec()).await
                        } else {
                            stream.send_bytes(batch.freeze()).await
                        };
                        if let Err(err) = sent {
                            log::debug!("forward -> stream failed: {err}");
                            break;
                        }
                    }
                    _ => break,
                }
            },
            res = stream.next() => {
                match res {
                    Some(Ok(bytes)) => {
                        let mut batch = bytes;
                        loop {
                            if batch.len() >= FORWARD_BATCH_MAX {
                                break;
                            }
                            match stream.next().now_or_never() {
                                Some(Some(Ok(more))) => batch.extend_from_slice(&more),
                                _ => break,
                            }
                        }
                        nbytes += batch.len() as u64;
                        if let Err(err) = forward.send(batch.freeze()).await {
                            log::debug!("stream -> forward failed: {err}");
                            break;
                        }
                    }
                    _ => break,
                }
            },
        }
    }
    Ok(nbytes)
}
