use std::sync::{Arc, Mutex, RwLock};

use crate::client::*;
use hbb_common::{
    allow_err, anyhow, bail,
    config::READ_TIMEOUT,
    futures::{FutureExt, SinkExt, StreamExt},
    log,
    message_proto::*,
    protobuf::Message as _,
    rendezvous_proto::ConnType,
    tcp, timeout,
    tokio::{self, net::TcpStream, sync::mpsc},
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
        s.direct = direct;
        s.secure = secure;
        s.local_port = local_port;
        s.remote_host = remote_host.to_owned();
        s.remote_port = remote_port;
        s.last_error.clear();
    });
}

fn status_set_closed(peer_id: &str, nbytes: u64) {
    with_status(peer_id, |s| {
        s.active = s.active.saturating_sub(1);
        s.bytes = s.bytes.saturating_add(nbytes);
    });
}

fn status_set_error(peer_id: &str, err: &str) {
    with_status(peer_id, |s| {
        s.last_error = err.to_owned();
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
    loop {
        tokio::select! {
            Ok((forward, addr)) = listener.accept() => {
                log::info!("new connection from {:?}", addr);
                lc.write().unwrap().port_forward = (remote_host.clone(), remote_port);
                let id = id.clone();
                let password = password.clone();
                let mut forward = Framed::new(forward, BytesCodec::new());
                match connect_and_login(&id, &password, &mut ui_receiver, interface.clone(), &mut forward, key, token, is_rdp).await {
                    Ok(Some((stream, direct, secure, keep_alive))) => {
                        let interface = interface.clone();
                        let target = format!("{}:{}", remote_host, remote_port);
                        status_set_connected(
                            &id,
                            direct,
                            secure,
                            listen_port,
                            &remote_host,
                            remote_port,
                        );
                        let status_id = id.clone();
                        tokio::spawn(async move {
                            let began = std::time::Instant::now();
                            match run_forward(forward, stream, secure, keep_alive).await {
                                Ok(nbytes) => {
                                    status_set_closed(&status_id, nbytes);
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
                                        status_set_error(&status_id, "目标端口没有服务在监听，或被防火墙/对端拒绝");
                                        interface.msgbox(
                                            "error",
                                            "Port Forward",
                                            &format!(
                                                "{} 立即断开了连接（0 字节）。\n目标端口可能没有服务在监听，或被防火墙/对端拒绝。",
                                                target
                                            ),
                                            "",
                                        );
                                    }
                                }
                                Err(err) => {
                                    status_set_closed(&status_id, 0);
                                    status_set_error(&status_id, &err.to_string());
                                    interface.msgbox("error", "Error", &err.to_string(), "");
                                    log::info!("connection from {:?} closed with error", addr);
                                }
                            }
                        });
                    }
                    Err(err) => {
                        status_set_error(&id, &err.to_string());
                        interface.on_establish_connection_error(err.to_string());
                    }
                    // 登录阶段被 UI 中断（例如用户取消了密码输入）：错误已经由
                    // handle_login_error 反馈给界面了，这里只记日志。
                    Ok(None) => {
                        log::info!("port forward: connection aborted during login from {:?}", addr);
                    }
                }
            }
            d = ui_receiver.recv() => {
                match d {
                    Some(Data::Close) => {
                        break;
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
    // 监听结束（关闭标签/会话结束）：清掉这条隧道的状态，下次会话从零开始。
    status_reset(&id);
    if is_rdp {
        clear_rdp_credentials();
    }
    Ok(())
}

async fn connect_and_login(
    id: &str,
    password: &str,
    ui_receiver: &mut mpsc::UnboundedReceiver<Data>,
    interface: impl Interface,
    forward: &mut Framed<TcpStream, BytesCodec>,
    key: &str,
    token: &str,
    is_rdp: bool,
) -> ResultType<Option<(Stream, bool, bool, Option<mpsc::UnboundedSender<()>>)>> {
    let conn_type = if is_rdp {
        ConnType::RDP
    } else {
        ConnType::PORT_FORWARD
    };
    // 中继抖动 / 对端刚上线时建立连接偶发失败，重试几次再报错，避免隧道一用就断。
    let mut started = None;
    let mut last_err = None;
    for attempt in 0..3u32 {
        match Client::start(id, key, token, conn_type, interface.clone()).await {
            Ok(v) => {
                started = Some(v);
                break;
            }
            Err(err) => {
                log::warn!("port forward: connect attempt {} failed: {err}", attempt + 1);
                last_err = Some(err);
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(
                        600 * (1u64 << attempt),
                    ))
                    .await;
                }
            }
        }
    }
    let ((mut stream, direct, _pk, _kcp, _stream_type), (feedback, rendezvous_server, ..)) =
        match started {
            Some(v) => v,
            None => return Err(last_err.unwrap()),
        };
    interface.update_direct(Some(direct));
    let mut buffer = Vec::new();
    let mut received = false;

    // 这个 sender 一旦被 drop，健康检查连接就会关闭（hc_connection_ 里 rx.recv() 返回 None）。
    // 必须一直持有到转发结束，否则转发期间没有心跳，中继/对端可能把会话判死——表现为隧道
    // 用一会儿就断。所以作为返回值传出去，由 run_forward 持有。
    let keep_alive = hc_connection(feedback, rendezvous_server, token).await;

    // 被控端版本，登录成功后从 PeerInfo 里取；用它来决定隧道是否加密。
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
                                    return Ok(None);
                                }
                            }
                            Some(login_response::Union::PeerInfo(pi)) => {
                                peer_version = pi.version.clone();
                                interface.handle_peer_info(pi);
                                break;
                            }
                            _ => {}
                        }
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
                    _ => {}
                }
            },
            res = forward.next() => {
                if let Some(Ok(bytes)) = res {
                    buffer.extend(bytes);
                } else {
                    // 本地客户端在登录完成前就断开了（例如用户关掉 mstsc、
                    // 或密码输到一半取消）。旧实现返回 Ok(None)，被 listen 的
                    // `_ => {}` 静默吞掉，界面永远停在"连接中"。这里当成错误抛出，
                    // 让上层给界面一个明确的结果。
                    bail!("本地客户端在登录完成前断开连接");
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
    // 状态条（直连/中继、是否加密）由 status_set_connected 经
    // main_get_common("port-forward-status:<peer id>") 下发，不需要再单独推事件。
    if !buffer.is_empty() {
        if encrypted {
            allow_err!(stream.send_raw(buffer).await);
        } else {
            allow_err!(stream.send_bytes(buffer.into()).await);
        }
    }
    Ok(Some((stream, direct, encrypted, keep_alive)))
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
