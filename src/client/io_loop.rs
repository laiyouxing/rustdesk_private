#[cfg(not(any(target_os = "android", target_os = "ios")))]
use crate::clipboard::{update_clipboard, ClipboardSide};
#[cfg(not(any(target_os = "ios")))]
use crate::{audio_service, clipboard::CLIPBOARD_INTERVAL, ConnInner, CLIENT_SERVER};
use crate::{
    client::{
        self, new_voice_call_request, Client, Data, Interface, MediaData, MediaSender,
        QualityStatus, MILLI1, SEC30,
    },
    common::{get_default_sound_input, relay_upgrade_task},
    ui_session_interface::{InvokeUiSession, Session},
};
#[cfg(feature = "unix-file-copy-paste")]
use crate::{clipboard::try_empty_clipboard_files, clipboard_file::unix_file_clip};
#[cfg(any(
    target_os = "windows",
    all(target_os = "macos", feature = "unix-file-copy-paste")
))]
use clipboard::ContextSend;
use crossbeam_queue::ArrayQueue;
#[cfg(not(target_os = "ios"))]
use hbb_common::tokio::sync::mpsc::error::TryRecvError;
use hbb_common::{
    allow_err,
    config::{self, LocalConfig, PeerConfig, TransferSerde},
    fs::{
        self, can_enable_overwrite_detection, get_job, get_string, new_send_confirm,
        DigestCheckResult, RemoveJobMeta,
    },
    get_time, log,
    message_proto::{permission_info::Permission, *},
    protobuf::Message as _,
    rendezvous_proto::ConnType,
    timeout,
    tokio::{
        self,
        sync::mpsc,
        time::{self, Duration, Instant},
    },
    Stream,
};
use hbb_common::tokio::sync::Notify;
#[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
use hbb_common::{tokio::sync::Mutex as TokioMutex, ResultType};
use scrap::CodecFormat;
use std::{
    collections::HashMap,
    ffi::c_void,
    num::NonZeroI64,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, RwLock,
    },
};

/// 控制端连接流的发送超时（毫秒）。
///
/// 中继/对端任一侧不再读取时，RustDesk 的收发会互相卡死：本端写不出去、
/// 也不再读 socket（接收窗口缩到几百字节），表现为 GUI 一直转圈、
/// 连接永远处于 ESTABLISHED，只有杀掉客户端才恢复
/// （2026-11-04 故障 id=234485258 就是这个现象）。
/// 加上发送超时后，写不进去会在 20 秒内报错、退出本轮 io_loop，
/// 走正常的断开→自动重连流程，不会留下"连上了但一个字节都不动"的会话。
///
/// 取 20 秒：被控端的发送超时是 12 秒（`server/connection.rs` 的
/// `SEND_TIMEOUT_VIDEO`），控制端上传量小（输入/剪贴板），20 秒足够宽松。
const CLIENT_SEND_TIMEOUT_MS: u64 = 20_000;

pub struct Remote<T: InvokeUiSession> {
    handler: Session<T>,
    audio_sender: MediaSender,
    receiver: mpsc::UnboundedReceiver<Data>,
    sender: mpsc::UnboundedSender<Data>,
    // Stop sending local audio to remote client.
    stop_voice_call_sender: Option<std::sync::mpsc::Sender<()>>,
    voice_call_request_timestamp: Option<NonZeroI64>,
    read_jobs: Vec<fs::TransferJob>,
    write_jobs: Vec<fs::TransferJob>,
    remove_jobs: HashMap<i32, RemoveJob>,
    timer: crate::RustDeskInterval,
    last_update_jobs_status: (Instant, HashMap<i32, u64>),
    is_connected: bool,
    first_frame: bool,
    #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
    client_conn_id: i32, // used for file clipboard
    data_count: Arc<AtomicUsize>,
    video_format: CodecFormat,
    elevation_requested: bool,
    peer_info: ParsedPeerInfo,
    video_threads: HashMap<usize, VideoThread>,
    chroma: Arc<RwLock<Option<Chroma>>>,
    last_record_state: bool,
    pub sent_close_reason: bool,
    /// 会话是否"彻底结束"（用户主动关闭 / 对端发来 CloseReason）。
    /// 只有这种情况才终止自动重连环；其余退出（看门狗超时、直连流出错、
    /// 网络波动）都应当继续自动重连。
    ///
    /// 注意不能继续用 `sent_close_reason` 判断：它只表示"已向对端发送过
    /// 关闭原因"，而 KCP 会话退出时我们仍会给对端发一次关闭原因（KCP 没有
    /// FIN，对端只能这样知道我们走了）——用它的结果就是看门狗/网络波动后
    /// 自动重连被静默终止，用户只能手动重连。
    pub no_reconnect: bool,
    // Relay upgrade
    punch_stream: Option<Arc<hbb_common::tokio::sync::Mutex<Option<Stream>>>>,
    punch_notify: Option<Arc<Notify>>,
    // Phase 3: shared vec for relay_upgrade_task to pick up peer addresses (+同步信号)
    punch_peer_addrs: Option<Arc<std::sync::Mutex<Vec<crate::common::PunchAddrInfo>>>>,
    // Phase 3 TCP: separate vec for peer TCP listener addresses (TCP simultaneous open)
    punch_tcp_addrs: Option<Arc<std::sync::Mutex<Vec<std::net::SocketAddr>>>>,
    // Phase3 取消令牌：重连/断连时取消旧打洞线程，避免线程累积泄漏
    phase3_cancel: Option<hbb_common::tokio_util::sync::CancellationToken>,
    // Phase3 穿透阶段流水线接收端：relay_upgrade_task 各阶段发描述，
    // status_timer 轮询转发到 UI 磁贴（全流程穿透过程可见）
    phase3_stage_rx: Option<std::sync::mpsc::Receiver<String>>,
    // Phase 3: keep the punched KCP stream alive for the whole session.
    // relay_upgrade_task stores the KcpStream here; without this the stream
    // would be dropped (and its kcp_io pump stopped) when the task exits.
    phase3_kcp: Option<Arc<std::sync::Mutex<Option<crate::kcp_stream::KcpStream>>>>,
    // Phase3 临时运行时的"保活"信号：打洞成功后该线程的 tokio 运行时必须
    // 继续存活（kcp_io 与 KCP 更新循环都 spawn 在它上面），直到本会话结束，
    // 否则 rt 一 drop，这些任务被立即取消，表现为"换流后直连秒断、无法操作"。
    // 打洞失败时不保活（线程立即退出，不泄漏）。
    phase3_rt_stop: Option<hbb_common::tokio::sync::oneshot::Sender<()>>,
    // Phase3 换流确认：换到直连流后置位，用于"新流是否真的双向可用"看门狗。
    // 直连 KCP 配对错误时两端会各用各的流（KCP 层面不通），表现为换流后
    // 无法操作远程主机。收到对端在直连上的任何数据即清除；超时未确认则
    // 主动断开让自动重连重建中继，而不是僵死在一条不通的流上。
    punch_verify_deadline: Option<Instant>,
    /// 武装换流确认看门狗时，进程级 KCP 收包计数的快照。
    /// 看门狗超时后用差值判断：rx 没增长 → 对端根本没发（或包到不了）；
    /// rx 有增长但没应用数据 → 收到了但上层没用上（解密/配对问题）。
    punch_verify_rx_base: usize,
    // Inactivity timeout: track last user input for auto-disconnect
    last_input_time: Instant,
    inactivity_warning_remaining: Option<u32>,
}

#[derive(Default)]
struct ParsedPeerInfo {
    platform: String,
    is_installed: bool,
    idd_impl: String,
    support_view_camera: bool,
    support_terminal: bool,
}

impl ParsedPeerInfo {
    fn is_support_virtual_display(&self) -> bool {
        self.is_installed
            && self.platform == "Windows"
            && (self.idd_impl == "rustdesk_idd" || self.idd_impl == "amyuni_idd")
    }
}

impl<T: InvokeUiSession> Remote<T> {
    pub fn new(
        handler: Session<T>,
        receiver: mpsc::UnboundedReceiver<Data>,
        sender: mpsc::UnboundedSender<Data>,
    ) -> Self {
        Self {
            handler,
            audio_sender: crate::client::start_audio_thread(),
            receiver,
            sender,
            read_jobs: Vec::new(),
            write_jobs: Vec::new(),
            remove_jobs: Default::default(),
            timer: crate::rustdesk_interval(time::interval(SEC30)),
            last_update_jobs_status: (Instant::now(), Default::default()),
            is_connected: false,
            first_frame: false,
            #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
            client_conn_id: 0,
            data_count: Arc::new(AtomicUsize::new(0)),
            video_format: CodecFormat::Unknown,
            stop_voice_call_sender: None,
            voice_call_request_timestamp: None,
            elevation_requested: false,
            peer_info: Default::default(),
            video_threads: Default::default(),
            chroma: Default::default(),
            last_record_state: false,
            sent_close_reason: false,
            no_reconnect: false,
            punch_stream: None,
            punch_notify: None,
            punch_peer_addrs: None,
            punch_tcp_addrs: None,
            phase3_cancel: None,
            phase3_kcp: None,
            phase3_rt_stop: None,
            punch_verify_deadline: None,
            punch_verify_rx_base: 0,
            last_input_time: Instant::now(),
            inactivity_warning_remaining: None,
            phase3_stage_rx: None,
        }
    }

    /// 标记本次连接为重连：Session::handle_login_error 据此区分"网络波动误报密码错误"，
    /// 保留已保存的密码自动重试，避免反复弹"重新输入密码"；
    /// 无密码/手动接收场景重连时跳过"输入密码"弹框，直接发空密码由对端接受。
    pub fn mark_reconnecting(&self) {
        self.handler.reconnect_count.fetch_add(1, Ordering::SeqCst);
        self.handler.lc.write().unwrap().reconnecting = true;
    }

    /// 本次 `io_loop` 调用期间是否真正建连成功（已完成登录）。
    /// 外层重连环用它判断"这次掉线是成功之后的掉线"，从而复位重连预算。
    pub fn established(&self) -> bool {
        self.is_connected
    }

    /// 建连成功后复位重连计数：既让"自动重连预算"重新给满，
    /// 也让 Session::handle_login_error 不再把后续的密码错误当成网络波动。
    pub fn reset_reconnect_state(&self) {
        self.handler.reset_reconnect_state();
    }

    /// 自动重连次数耗尽后的明确提示：会话已断开，不再自动重连。
    ///
    /// 之前重连耗尽后是静默退出，界面停在最后一帧，看起来像"卡死"。
    pub fn notify_reconnect_exhausted(&self) {
        self.handler
            .msgbox("error", "Connection Error", "Connection lost", "");
    }

    /// 通知 UI 当前自动重连进度；attempt/max 为 0 表示隐藏进度框。
    pub fn set_reconnect_progress(&self, attempt: u32, max: u32) {
        self.handler.ui_handler.set_reconnect_progress(attempt, max);
    }

    pub async fn io_loop(&mut self, key: &str, token: &str, round: u32) {
        // Reset per-connection state for auto-reconnect path.
        // User-initiated reconnect() clears peer_info via LoginConfigHandler,
        // but the auto-reconnect loop reuses the same Remote struct, so we
        // must clear it here to avoid stale feature-detection flags during
        // the brief window before LoginResponse arrives on the new connection.
        self.peer_info = Default::default();
        // 每个新连接轮次递增代数，使上一轮可能存在的"空显示器兜底定时器"失效
        self.handler
            .displays_empty_retries
            .fetch_add(1, Ordering::SeqCst);
        #[cfg(target_os = "windows")]
        let _file_clip_context_holder = {
            // `is_port_forward()` will not reach here, but we still check it for clarity.
            if self.handler.is_default() {
                // It is ok to call this function multiple times.
                ContextSend::enable(true);
                Some(crate::SimpleCallOnReturn {
                    b: true,
                    f: Box::new(|| {
                        // No need to call `enable(false)` for sciter version, because each client of sciter version is a new process.
                        // It's better to check if the peers are windows(support file copy&paste), but it's not necessary.
                        #[cfg(feature = "flutter")]
                        if !crate::flutter::sessions::has_sessions_running(ConnType::DEFAULT_CONN) {
                            ContextSend::enable(false);
                        };
                    }),
                })
            } else {
                None
            }
        };

        let mut last_recv_time = Instant::now();
        let mut received = false;
        let conn_type = if self.handler.is_file_transfer() {
            ConnType::FILE_TRANSFER
        } else if self.handler.is_view_camera() {
            ConnType::VIEW_CAMERA
        } else if self.handler.is_terminal() {
            ConnType::TERMINAL
        } else {
            ConnType::default()
        };

        // Phase3 打洞通道：后台打洞任务（relay_upgrade_task / LAN 测试）把直连流
        // 推进 punch_stream 并通知 punch_notify，由下面的 select 循环换流。
        // 注意：io_loop 直接使用这两个本地 Arc，不再向 handler 镜像一份
        // （旧的 set_upgrade_channels/get_upgrade_channels 机制无任何读取方，
        // 属于僵尸功能，已移除）。
        let punch_notify = Arc::new(Notify::new());
        let punch_stream: Arc<hbb_common::tokio::sync::Mutex<Option<Stream>>> =
            Arc::new(hbb_common::tokio::sync::Mutex::new(None));
        self.punch_notify = Some(punch_notify.clone());
        self.punch_stream = Some(punch_stream.clone());
        // 重连时丢弃上一会话的 KcpStream（其 kcp_io 泵随 drop 停止）
        self.phase3_kcp = None;
        // 丢弃上一轮的穿透阶段接收端：旧打洞线程的 send 会失败（被忽略），
        // 新一轮在启动 Phase3 时会创建新 channel
        self.phase3_stage_rx = None;
        // 重置上一会话遗留的换流确认状态
        self.punch_verify_deadline = None;
        // 这些是"每轮会话"级状态，必须按轮复位：Remote 跨轮存活，
        // 不复位会导致第 2 轮起行为异常：
        //   - sent_close_reason：是"已向对端发过关闭原因"的去重标志，
        //     不复位则第 2 轮起 send_close_reason 直接 return，对端收不到
        //     关闭原因、只能等 KCP 约 60s 超时才察觉我们走了；
        //   - no_reconnect：上一轮用户/对端结束会话会置 true，不复位则
        //     新一轮首次退出就会错误地终止自动重连。
        self.sent_close_reason = false;
        self.no_reconnect = false;
        // is_connected 也是每轮会话级状态，必须复位：登录成功后它跨轮存活，
        // 会让下一轮在"还没登录"时就呈已连接状态（影响空闲判定等逻辑）。
        self.is_connected = false;
        // 空闲计时也要按轮复位：否则上一轮遗留的倒计时/旧时间戳会让
        // 新一轮刚连上就立刻判定空闲。
        self.inactivity_warning_remaining = None;
        self.last_input_time = Instant::now();

        match Client::start(
            &self.handler.get_id(),
            key,
            token,
            conn_type,
            self.handler.clone(),
        )
        .await
        {
            Ok(((mut peer, direct, pk, mut kcp, stream_type), (feedback, rendezvous_server, relay_server, peer_addr, peer_addrs, udp_nat_port, peer_nat_type))) => {
                // 兜底：这条流一旦写不进去就不能永久挂起（见 CLIENT_SEND_TIMEOUT_MS 的说明）。
                peer.set_send_timeout(CLIENT_SEND_TIMEOUT_MS);
                self.handler
                    .connection_round_state
                    .lock()
                    .unwrap()
                    .set_connected();
                self.handler
                    .set_connection_type(peer.is_secured(), direct, stream_type, &relay_server); // flutter -> connection_ready
                self.handler.update_direct(Some(direct));
                self.handler.update_lan(stream_type == "LAN");
                // 注意：预打洞直连路径**不**在这里武装连通性看门狗。
                // 那条路径的 Client::start 内部已经在直连流上做完 secure_connection
                // （应用层双向密钥交换），失败会自己回退中继流程——等价于一次
                // 真实的应用层连通性验证，不存在"僵死无提示"。
                // 而在这里武装会带来两个问题：① 它早于登录成功（is_connected），
                // 主机等用户"接受/2FA"超过 5s 就会被误判为直连通；② 误判后
                // direct==true 的轮次不会进入 Phase3，没有任何路径记账，熔断器
                // 永不跳闸，会变成"5s 掐断→重连→再掐断"的死循环。
                // 断流（网络波动）由主循环的 30s 无数据超时兜底。
                // Phase3-specific channels (punch_stream/punch_notify already initialized before Client::start)
                let punch_done = Arc::new(Notify::new());
                let punch_success = Arc::new(std::sync::atomic::AtomicBool::new(false));
                // Channel for relay_upgrade_task to send our STUN address → io_loop → peer
                // Buffer 16 — relay_upgrade_task may send multiple candidates (IPv6, TCP,
                // main STUN addr, symmetric predicted addr, TCP timing).  Capacity 1 caused
                // try_send to silently drop later candidates, losing TCP/symmetric fallback.
                let (phase3_out_tx, mut phase3_out_rx) = mpsc::channel::<crate::common::PunchAddrInfo>(16);
                // Shared state for handle_msg_from_peer to push peer Phase 3 addresses
                // into relay_upgrade_task's target list (same socket, no duplicate)
                let phase3_peer_rx: Arc<std::sync::Mutex<Vec<crate::common::PunchAddrInfo>>> =
                    Arc::new(std::sync::Mutex::new(Vec::new()));
                // Separate channel for peer TCP listener addresses (TCP simultaneous open).
                // Identified by port: after KCP+IPv6 are received, the next different-port
                // address from the same peer IP is the TCP listener address.
                let phase3_tcp_rx: Arc<std::sync::Mutex<Vec<std::net::SocketAddr>>> =
                    Arc::new(std::sync::Mutex::new(Vec::new()));
                // Store Phase3-specific channels (punch_stream/punch_notify already stored on self before Client::start)
                self.punch_peer_addrs = Some(phase3_peer_rx.clone());
                self.punch_tcp_addrs = Some(phase3_tcp_rx.clone());
                // 只有桌面控制/摄像头查看的 Relay/WebSocket 连接才做 Phase3 升级
                if !direct && (stream_type == "Relay" || stream_type == "WebSocket")
                    && (conn_type == ConnType::DEFAULT_CONN || conn_type == ConnType::VIEW_CAMERA)
                {
                    // Skip Phase3 if it failed on a previous attempt (reconnection path).
                    // Only app restart or a successful Phase3 will reset this.
                    // 服务端强制走中继时一律跳过 Phase3：否则 force-always-relay 只挡住
                    // 中继前打洞，Phase3 换流仍会把会话升级成直连，等于开关失效。
                    if self.handler.is_force_relay() {
                        log::info!("Phase3: skipped (force relay by server policy)");
                        self.handler.set_punch_status("failed", "force-relay");
                    } else if crate::common::should_skip_phase3() {
                        log::info!("Phase3: skipped (previously failed in this session)");
                        // 跳过时也要给终态，否则 UI 的穿透状态会停留在上次的
                        // "正在穿透"（trying）不消失
                        self.handler.set_punch_status("failed", "skipped");
                    } else {
                        let n = punch_notify.clone();
                        let d = punch_done.clone();
                        let s = punch_stream.clone();
                        let succ = punch_success.clone();
                        // 对端 id：Phase3 换流成功后要做直连合规上报
                        let phase3_peer_id = self.handler.get_id();
                        // 过滤无效地址（0.0.0.0 / 端口 0 不可打洞）
                        let mut p2p_addrs: Vec<std::net::SocketAddr> = peer_addrs
                            .iter()
                            .filter(|a| !a.ip().is_unspecified() && a.port() != 0)
                            .cloned()
                            .collect();
                        if !peer_addr.ip().is_unspecified() && peer_addr.port() != 0
                            && !p2p_addrs.contains(&peer_addr)
                        {
                            p2p_addrs.push(peer_addr);
                        }
                        let phase3_peer = phase3_peer_rx.clone();
                        let phase3_tcp = phase3_tcp_rx.clone();
                        let kcp_handle: Arc<std::sync::Mutex<Option<crate::kcp_stream::KcpStream>>> =
                            Arc::new(std::sync::Mutex::new(None));
                        // KcpStream 随 Remote 存活，避免打洞线程结束后被 drop 停掉 kcp_io
                        self.phase3_kcp = Some(kcp_handle.clone());
                        self.handler.set_punch_status("trying", "");
                        // Prefer UPnP local port so UDP socket uses the mapped port
                        let punch_port = {
                            let upnp_local = crate::common::get_upnp_local_port();
                            if upnp_local > 0 {
                                crate::common::release_upnp_reservation();
                                upnp_local
                            } else {
                                udp_nat_port
                            }
                        };
                        // Phase3 在独立线程的 tokio 运行时中运行，避免与 io_loop 抢资源
                        // （主 tokio 运行时 flavor=current_thread，不能共用以防卡顿）
                        // 重连时先取消上一轮打洞线程，避免线程累积（每个 180s 预算）
                        if let Some(t) = &self.phase3_cancel {
                            t.cancel();
                        }
                        let cancel = hbb_common::tokio_util::sync::CancellationToken::new();
                        self.phase3_cancel = Some(cancel.clone());
                        // 打洞成功时：临时运行时必须继续存活。
                        // kcp_io 泵和 KcpEndpoint::run() 内部的更新循环都是
                        // tokio::spawn 到这个运行时上的；relay_upgrade_task 一旦
                        // return，block_on 结束、rt 被 drop，这些任务会**立即被
                        // 取消**——换流后新流随即 "stream closed"，表现为打洞
                        // 成功却瞬间无法操作远程主机。因此成功后在这里阻塞等待
                        // 会话结束信号，io_loop 退出时再发送（见本函数末尾）。
                        let (rt_stop_tx, rt_stop_rx) = hbb_common::tokio::sync::oneshot::channel::<()>();
                        self.phase3_rt_stop = Some(rt_stop_tx);
                        // 穿透阶段流水线：relay_upgrade_task 各阶段发一行描述，
                        // status_timer 轮询转发到 UI 磁贴（全流程可见，便于定位卡点）
                        let (stage_tx, stage_rx) = std::sync::mpsc::channel::<String>();
                        self.phase3_stage_rx = Some(stage_rx);
                        std::thread::spawn(move || {
                            let rt = hbb_common::tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .expect("Phase3 runtime");
                            rt.block_on(async move {
                                let ok = relay_upgrade_task(
                                    p2p_addrs, n, s, kcp_handle, punch_port,
                                    phase3_out_tx, phase3_peer, phase3_tcp, cancel, peer_nat_type,
                                    stage_tx, phase3_peer_id,
                                ).await;
                                succ.store(ok, std::sync::atomic::Ordering::SeqCst);
                                d.notify_one();
                                if ok {
                                    // 打洞成功：保住运行时，直到会话结束/重连。
                                    // 发送端被 drop（io_loop 退出）同样会唤醒。
                                    let _ = rt_stop_rx.await;
                                }
                            });
                        });
                    } // end else
                } // end if !direct
                if conn_type == ConnType::DEFAULT_CONN || conn_type == ConnType::VIEW_CAMERA {
                    self.handler
                        .set_fingerprint(crate::common::pk_to_fingerprint(pk.unwrap_or_default()));
                }

                // just build for now
                #[cfg(not(any(target_os = "windows", feature = "unix-file-copy-paste")))]
                let (_tx_holder, mut rx_clip_client) = mpsc::unbounded_channel::<i32>();

                #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
                let (_tx_holder, rx) = mpsc::unbounded_channel();
                #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
                let mut rx_clip_client_holder = (Arc::new(TokioMutex::new(rx)), None);
                #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
                {
                    if self.handler.is_default() {
                        (self.client_conn_id, rx_clip_client_holder.0) =
                            clipboard::get_rx_cliprdr_client(&self.handler.get_id());
                        log::debug!("get cliprdr client for conn_id {}", self.client_conn_id);
                        let client_conn_id = self.client_conn_id;
                        rx_clip_client_holder.1 = Some(crate::SimpleCallOnReturn {
                            b: true,
                            f: Box::new(move || {
                                clipboard::remove_channel_by_conn_id(client_conn_id);
                            }),
                        });
                    };
                }
                #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
                let mut rx_clip_client = rx_clip_client_holder.0.lock().await;

                // 中继保活定时器：每 20 秒检查，如果通过中继且无数据超过 15 秒则发空包，
                // 防止 hbbr 30 秒空闲超时导致中继连接被断开。
                let mut keepalive_timer =
                    crate::rustdesk_interval(time::interval(Duration::new(20, 0)));

                let mut status_timer =
                    crate::rustdesk_interval(time::interval(Duration::new(1, 0)));
                let mut fps_instant = Instant::now();

                let _keep_it = client::hc_connection(feedback, rendezvous_server, token).await;

                loop {
                    tokio::select! {
                        res = peer.next() => {
                            if let Some(res) = res {
                                match res {
                                    Err(err) => {
                                        // 换流竞态防护：打洞流已就绪时优先完成换流——
                                        // 对端可能刚换流并 drop 了中继，导致这里读到错误，
                                        // 但直连流已经打好，不能重连（否则"升级成功却断线"）。
                                        if self
                                            .try_apply_punch_upgrade(
                                                &mut peer, &mut kcp, &punch_stream, &relay_server,
                                            )
                                            .await
                                        {
                                            continue;
                                        }
                                        if received {
                                            log::info!("Connection lost, reconnecting...");
                                        } else {
                                            log::info!("Connection lost during establishment: {}, reconnecting...", err);
                                        }
                                        self.handler.set_punch_status("reconnecting", "");
                                        break;
                                    }
                                    Ok(ref bytes) => {
                                        last_recv_time = Instant::now();
                                        // 直连换流确认：对端能在刚建立的直连流上发来数据，
                                        // 即证明这条流双向可用（配对正确、NAT 洞已开）。
                                        // 到这里才记 phase3 success——换流那一刻只代表
                                        // KCP 握手完成，对称 NAT 下常有"假成功"。
                                        if self.punch_verify_deadline.take().is_some() {
                                            log::info!("Phase3: direct stream verified (peer data received)");
                                            crate::common::record_phase3_success();
                                        }
                                        if !received {
                                            received = true;
                                            self.handler.update_received(true);
                                            // 本会话首次收到对端数据：若本就是直连会话
                                            // （预打洞成功，没有换流动作、也就没有
                                            // punch_verify_deadline），这里同样证明直连
                                            // 可用，应重置熔断器——否则之前累计的失败
                                            // 次数会一直挂着，把可用的直连也熔断掉。
                                            if direct {
                                                crate::common::record_phase3_success();
                                            }
                                        }
                                        self.data_count.fetch_add(bytes.len(), Ordering::Relaxed);
                                        if !self.handle_msg_from_peer(bytes, &mut peer).await {
                                            break
                                        }
                                    }
                                }
                            } else {
                                // 换流竞态防护：中继被对端换流打断（EOF）时，
                                // 若直连流已就绪则换流而不是重连。
                                if self
                                    .try_apply_punch_upgrade(
                                        &mut peer, &mut kcp, &punch_stream, &relay_server,
                                    )
                                    .await
                                {
                                    continue;
                                }
                                if self.handler.is_restarting_remote_device() {
                                    log::info!("Restart remote device");
                                    self.handler.msgbox("restarting", "Restarting remote device", "remote_restarting_tip", "");
                                } else if self.handler.is_shutting_down_remote_device() {
                                    log::info!("Shutdown remote device");
                                    self.handler.msgbox("shutting_down", "Shutting down remote device", "remote_shutting_down_tip", "");
                                } else if received {
                                    log::info!("Reset by the peer, reconnecting...");
                                    self.handler.set_punch_status("reconnecting", "");
                                } else {
                                    log::info!("Reset by the peer during establishment, reconnecting...");
                                    self.handler.set_punch_status("reconnecting", "");
                                }
                                break;
                            }
                        }
                        d = self.receiver.recv() => {
                            if let Some(d) = d {
                                if !self.handle_msg_from_ui(d, &mut peer).await {
                                    break;
                                }
                            }
                        }
                        _msg = rx_clip_client.recv() => {
                            #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
                            self.handle_local_clipboard_msg(&mut peer, _msg).await;
                        }
                        _ = punch_notify.notified() => {
                            // 换流逻辑与中继读失败分支共用（换流竞态防护）：
                            // 无就绪流时静默返回（通知已消费但流已被取走属正常）
                            self.try_apply_punch_upgrade(
                                &mut peer, &mut kcp, &punch_stream, &relay_server,
                            )
                            .await;
                        }
                        _ = punch_done.notified() => {
                            // 单一换流路径在 punch_notify 分支；这里只处理打洞任务结束
                            if punch_success.load(std::sync::atomic::Ordering::SeqCst) {
                                // 流已由 punch_notify 分支换上（guard.take() 为 None 属正常）
                                log::info!("RelayUpgrade: punch task finished with success");
                            } else {
                                crate::common::record_phase3_failure();
                                log::info!("RelayUpgrade: punch failed, staying on relay");
                                self.handler.set_punch_status("failed", "");
                            }
                        }
                        Some(phase3_my_info) = phase3_out_rx.recv() => {
                            // Phase 3: Forward our STUN-discovered address (+同步信号) to peer via relay
                            let mut misc = Misc::new();
                            let mut ppa = PunchPeerAddr::new();
                            ppa.addr = phase3_my_info.addr.to_string().into();
                            ppa.ready = phase3_my_info.ready;
                            ppa.delta = phase3_my_info.delta;
                            ppa.sync_at_ms = phase3_my_info.sync_at_ms;
                            ppa.addr_type = phase3_my_info.addr_type;
                            misc.set_punch_peer_addr(ppa);
                            let mut msg = Message::new();
                            msg.set_misc(misc);
                            allow_err!(peer.send(&msg).await);
                            log::info!("Phase3: sent our address {} (ready={}, delta={}, sync_at={}, type={}) to peer",
                                phase3_my_info.addr, phase3_my_info.ready,
                                phase3_my_info.delta, phase3_my_info.sync_at_ms,
                                phase3_my_info.addr_type);
                        }
                        _ = self.timer.tick() => {
                            if last_recv_time.elapsed() >= SEC30 {
                                self.handler.msgbox("error", "Connection Error", "Timeout", "");
                                break;
                            }
                            if !self.read_jobs.is_empty() {
                                if let Err(err) = fs::handle_read_jobs(&mut self.read_jobs, &mut peer).await {
                                    self.handler.msgbox("error", "Connection Error", &err.to_string(), "");
                                    break;
                                }
                                self.update_jobs_status();
                            } else {
                                self.timer = crate::rustdesk_interval(time::interval_at(Instant::now() + SEC30, SEC30));
                            }
                        }
                        _ = status_timer.tick() => {
                            // 直连换流确认看门狗：换流后 5s 内没收到对端在直连上的
                            // 任何数据，说明这条直连流实际不通（KCP 配对错误或
                            // 单向 NAT）。此时主动断开，让自动重连重建中继会话，
                            // 避免僵死在不通的流上——否则用户完全无法操作远程主机。
                            if let Some(deadline) = self.punch_verify_deadline {
                                if Instant::now() >= deadline {
                                    // rx 增量是关键证据：
                                    //   0   → 对端换流后一个包都没发过来（或到不了）
                                    //   >0  → 包收到了，但没形成应用层数据（解密/配对/上层）
                                    let rx_now = crate::kcp_stream::kcp_rx_total();
                                    let rx_delta = rx_now.saturating_sub(self.punch_verify_rx_base);
                                    log::warn!(
                                        "Phase3: direct stream not verified within 5s (no peer data), kcp_rx delta={} (base={} now={}), reconnecting to fall back to relay",
                                        rx_delta,
                                        self.punch_verify_rx_base,
                                        rx_now
                                    );
                                    self.punch_verify_deadline = None;
                                    // 必须记失败：换流时不再记 success，这里不记的话
                                    // 熔断器永远不跳闸，每次重连都重新打洞→假成功
                                    // →5s stall→重连，无限循环，用户每次连接都白等。
                                    // 此处必然发生在登录成功之后（看门狗只在 Phase3
                                    // 换流时武装，而 Phase3 需要先登录），所以这次
                                    // 判定是可信的：已登录却 5s 收不到任何对端数据，
                                    // 等于直连流不通。
                                    crate::common::record_phase3_failure();
                                    self.handler.set_punch_status("reconnecting", "");
                                    break;
                                }
                            }
                            // Phase3 穿透阶段流水：把最新阶段描述转发到 UI 磁贴，
                            // 让用户看到"开始→等地址→等同步→阶段A→B→C→结果"全流程。
                            // try_recv 非阻塞；channel 断开（打洞线程退出）时清空。
                            // 关键：仅未直连时转发——换流成功后 channel 里可能还有
                            // 残留的"阶段A"消息，若继续转发会把 try_apply_punch_upgrade
                            // 置的 succeeded 覆盖回 trying（盾牌已绿、文字还在穿透中）。
                            if !direct {
                                if let Some(rx) = &self.phase3_stage_rx {
                                    loop {
                                        match rx.try_recv() {
                                            Ok(stage) => {
                                                log::info!("Phase3 stage: {}", stage);
                                                self.handler.set_punch_status("trying", &stage);
                                            }
                                            Err(std::sync::mpsc::TryRecvError::Empty) => break,
                                            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                                                self.phase3_stage_rx = None;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            let elapsed = fps_instant.elapsed().as_millis();
                            if elapsed < 1000 {
                                continue;
                            }
                            fps_instant = Instant::now();
                            let mut speed = self.data_count.swap(0, Ordering::Relaxed);
                            speed = speed * 1000 / elapsed as usize;
                            let speed = format!("{:.2}kB/s", speed as f32 / 1024 as f32);

                            let fps = self.video_threads.iter().map(|(k, v)| {
                                // Correcting the inaccuracy of status_timer
                                (k.clone(), (*v.frame_count.read().unwrap() as i32) * 1000 / elapsed as i32)
                            }).collect::<HashMap<usize, i32>>();
                            self.video_threads.iter().for_each(|(_, v)| {
                                *v.frame_count.write().unwrap() = 0;
                            });
                            self.fps_control(direct, fps.clone());
                            let chroma = self.chroma.read().unwrap().clone();
                            let chroma = match chroma {
                                Some(Chroma::I444) => "4:4:4",
                                Some(Chroma::I420) => "4:2:0",
                                None => "-",
                            };
                            let chroma = Some(chroma.to_string());
                            let codec_format = if self.video_format == CodecFormat::Unknown {
                                None
                            } else {
                                Some(self.video_format.clone())
                            };
                            self.handler.update_quality_status(QualityStatus {
                                speed: Some(speed),
                                fps,
                                chroma,
                                codec_format,
                                ..Default::default()
                            });
                            // Inactivity timeout check: 30 min idle → 30s countdown → disconnect
                            const IDLE_TIMEOUT_MIN: u64 = 30;
                            const COUNTDOWN_SEC: u32 = 30;
                            let idle_secs = self.last_input_time.elapsed().as_secs();
                            if idle_secs >= IDLE_TIMEOUT_MIN * 60 {
                                if let Some(remaining) = self.inactivity_warning_remaining {
                                    if remaining == 0 {
                                        log::info!("Inactivity timeout: closing connection");
                                        self.handler.msgbox("error", "Connection Error",
                                            "Disconnected due to inactivity", "");
                                        // 空闲自动断开是"会话结束"语义：不能自动重连，
                                        // 否则重连后又空闲 30min、再断、再连，空转 30 轮。
                                        self.no_reconnect = true;
                                        break;
                                    }
                                    let remain = remaining - 1;
                                    self.inactivity_warning_remaining = Some(remain);
                                    self.handler.set_punch_status(
                                        "inactive",
                                        &format!("{}s后自动断开", remain));
                                } else {
                                    self.inactivity_warning_remaining = Some(COUNTDOWN_SEC);
                                    log::info!("Inactivity timeout warning: {}s countdown", COUNTDOWN_SEC);
                                }
                            }
                        }
                        _ = keepalive_timer.tick() => {
                            // 中继保活：20s 检测一次，当通过中继且 15s 内无数据时，
                            // 发一个空 protobuf Message 保持中继连接活跃，
                            // 防止 hbbr 30 秒空闲超时中断会话。
                            if !direct && last_recv_time.elapsed().as_secs() > 15 {
                                log::info!("keepalive: sending keep-alive on relay (idle {}s)", last_recv_time.elapsed().as_secs());
                                if let Err(e) = peer.send(&Message::new()).await {
                                    log::info!("keepalive send failed: {}", e);
                                }
                            }
                        }
                    }
                }
                log::debug!("Exit io_loop of id={}", self.handler.get_id());
                // io_loop 退出（重连/断连）时取消仍在运行的 Phase3 打洞线程
                if let Some(t) = &self.phase3_cancel {
                    t.cancel();
                }
                // Stop client audio server.
                if let Some(s) = self.stop_voice_call_sender.take() {
                    s.send(()).ok();
                }
                if kcp.is_some() {
                    // Send the close reason if it hasn't been sent yet, as KCP cannot detect the socket close event.
                    self.send_close_reason(&mut peer, "kcp").await;
                    // KCP does not send messages immediately, so wait to ensure the last message is sent.
                    // 1ms works in my test, but 30ms is more reliable.
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                // 最后才释放 Phase3 临时运行时（打洞成功时它一直保活到现在）。
                // 必须放在 send_close_reason 之后——后者要靠该运行时上的
                // kcp_io 把报文发出去。发信号让线程退出，运行时不泄漏。
                if let Some(t) = self.phase3_rt_stop.take() {
                    let _ = t.send(());
                }
            }
            Err(err) => {
                self.handler.on_establish_connection_error(err.to_string());
            }
        }
        // set_disconnected_ok is used to check if new connection round is started.
        let _set_disconnected_ok = self
            .handler
            .connection_round_state
            .lock()
            .unwrap()
            .set_disconnected(round);

        #[cfg(not(target_os = "ios"))]
        if self.handler.is_default() && _set_disconnected_ok {
            Client::try_stop_clipboard();
        }

        #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
        if self.handler.is_default() && _set_disconnected_ok {
            crate::clipboard::try_empty_clipboard_files(ClipboardSide::Client, self.client_conn_id);
        }
    }

    #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
    async fn handle_local_clipboard_msg(
        &self,
        peer: &mut Stream,
        msg: Option<clipboard::ClipboardFile>,
    ) {
        match msg {
            Some(clip) => match clip {
                clipboard::ClipboardFile::NotifyCallback {
                    r#type,
                    title,
                    text,
                } => {
                    self.handler.msgbox(&r#type, &title, &text, "");
                }
                _ => {
                    let is_stopping_allowed = clip.is_stopping_allowed();
                    let server_file_transfer_enabled =
                        *self.handler.server_file_transfer_enabled.read().unwrap();
                    let file_transfer_enabled =
                        self.handler.lc.read().unwrap().enable_file_copy_paste.v;
                    let view_only = self.handler.lc.read().unwrap().view_only.v;
                    // Bugfix: 在连接未建立(is_connected=false)时不触发 set_is_stopped()，
                    // 否则 CM 握手阶段发送的 MonitorReady 会被 stop 拦截并永久停止 CM，
                    // 导致文件剪贴板永远无法工作（文字剪贴板走 arboard 不受影响）。
                    // 详见 https://github.com/rustdesk/rustdesk/issues/9977
                    let stop = self.is_connected
                        && is_stopping_allowed
                        && (view_only
                            || !(server_file_transfer_enabled && file_transfer_enabled));
                    log::debug!(
                        "Process clipboard message from system, stop: {}, is_stopping_allowed: {}, view_only: {}, server_file_transfer_enabled: {}, file_transfer_enabled: {}",
                        stop, is_stopping_allowed, view_only, server_file_transfer_enabled, file_transfer_enabled
                    );
                    if stop {
                        #[cfg(target_os = "windows")]
                        {
                            ContextSend::set_is_stopped();
                        }
                    } else {
                        #[cfg(target_os = "windows")]
                        if let Err(e) = ContextSend::make_sure_enabled() {
                            log::error!("failed to restart clipboard context: {}", e);
                            // to-do: Show msgbox with "Don't show again" option
                        };
                        log::debug!("Send system clipboard message to remote");
                        let msg = crate::clipboard_file::clip_2_msg(clip);
                        allow_err!(peer.send(&msg).await);
                    }
                }
            },
            None => {
                // unreachable!()
            }
        }
    }

    fn handle_job_status(&mut self, id: i32, file_num: i32, err: Option<String>) {
        if let Some(job) = self.remove_jobs.get_mut(&id) {
            if job.no_confirm {
                let file_num = (file_num + 1) as usize;
                if file_num < job.files.len() {
                    let path = format!("{}{}{}", job.path, job.sep, job.files[file_num].name);
                    self.sender
                        .send(Data::RemoveFile((id, path, file_num as i32, job.is_remote)))
                        .ok();
                    let elapsed = job.last_update_job_status.elapsed().as_millis() as i32;
                    if elapsed >= 1000 {
                        job.last_update_job_status = Instant::now();
                    } else {
                        return;
                    }
                } else {
                    self.remove_jobs.remove(&id);
                }
            }
        }
        if let Some(err) = err {
            self.handler.job_error(id, err, file_num);
        } else {
            self.handler.job_done(id, file_num);
        }
    }

    fn stop_voice_call(&mut self) {
        let voice_call_sender = std::mem::replace(&mut self.stop_voice_call_sender, None);
        if let Some(stopper) = voice_call_sender {
            let _ = stopper.send(());
        }
    }

    // Start a voice call recorder, records audio and send to remote
    fn start_voice_call(&mut self) -> Option<std::sync::mpsc::Sender<()>> {
        if self.handler.is_file_transfer()
            || self.handler.is_port_forward()
            || self.handler.is_terminal()
        {
            return None;
        }
        // iOS does not have this server.
        #[cfg(not(any(target_os = "ios")))]
        {
            // NOTE:
            // The client server and --server both use the same sound input device.
            // It's better to distinguish the server side and client side.
            // But it' not necessary for now, because it's not a common case.
            // And it is immediately known when the input device is changed.
            crate::audio_service::set_voice_call_input_device(get_default_sound_input(), false);
            // Create a channel to receive error or closed message
            let (tx, rx) = std::sync::mpsc::channel();
            let (tx_audio_data, mut rx_audio_data) =
                hbb_common::tokio::sync::mpsc::unbounded_channel();
            // Create a stand-alone inner, add subscribe to audio service
            let conn_id = CLIENT_SERVER.write().unwrap().get_new_id();
            let client_conn_inner = ConnInner::new(conn_id.clone(), Some(tx_audio_data), None);
            // now we subscribe
            CLIENT_SERVER.write().unwrap().subscribe(
                audio_service::NAME,
                client_conn_inner.clone(),
                true,
            );
            let tx_audio = self.sender.clone();
            std::thread::spawn(move || {
                loop {
                    // check if client is closed
                    match rx.try_recv() {
                        Ok(_) | Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                            log::debug!("Exit voice call audio service of client");
                            // unsubscribe
                            CLIENT_SERVER.write().unwrap().subscribe(
                                audio_service::NAME,
                                client_conn_inner,
                                false,
                            );
                            crate::audio_service::set_voice_call_input_device(None, true);
                            break;
                        }
                        _ => {}
                    }
                    match rx_audio_data.try_recv() {
                        Ok((_instant, msg)) => match &msg.union {
                            Some(message::Union::AudioFrame(frame)) => {
                                let mut msg = Message::new();
                                msg.set_audio_frame(frame.clone());
                                tx_audio.send(Data::Message(msg)).ok();
                            }
                            Some(message::Union::Misc(misc)) => {
                                let mut msg = Message::new();
                                msg.set_misc(misc.clone());
                                tx_audio.send(Data::Message(msg)).ok();
                            }
                            _ => {}
                        },
                        Err(err) => {
                            if err == TryRecvError::Empty {
                                // ignore
                            } else {
                                log::debug!("Failed to record local audio channel: {}", err);
                            }
                        }
                    }
                }
            });
            return Some(tx);
        }
        #[cfg(target_os = "ios")]
        {
            None
        }
    }

    async fn send_close_reason(&mut self, peer: &mut Stream, reason: &str) {
        if self.sent_close_reason {
            return;
        }
        // 注意：这里**不**重置 Phase3 熔断器。reset_phase3_state 只在用户
        // 主动断开时调用（见 Data::Close 分支）——自动重连（看门狗超时/网络
        // 波动/对端关闭）也会走到这里，一旦在这里重置，熔断器永远不跳闸：
        // 假成功→看门狗 5s→重连→重置→再打洞，无限循环，用户每次连接都白等。
        let mut misc = Misc::new();
        misc.set_close_reason(reason.to_owned());
        let mut msg = Message::new();
        msg.set_misc(misc);
        allow_err!(peer.send(&msg).await);
        self.sent_close_reason = true;
    }

    /// 换流竞态防护：若打洞流已就绪，把会话切换到直连流并返回 true。
    ///
    /// 对端可能先换流并 drop 了中继，导致本端在旧中继流上读到错误/EOF；
    /// 此时直连流已经打好，不能重连（否则"升级成功却断线"）。
    /// punch_notify 分支与中继读失败分支都走这里。无就绪流时返回 false。
    async fn try_apply_punch_upgrade(
        &mut self,
        peer: &mut Stream,
        kcp: &mut Option<crate::kcp_stream::KcpStream>,
        punch_stream: &Arc<hbb_common::tokio::sync::Mutex<Option<Stream>>>,
        relay_server: &str,
    ) -> bool {
        let new_peer = match punch_stream.lock().await.take() {
            Some(s) => s,
            None => return false,
        };
        log::info!("Relay upgraded to direct connection!");
        // 先让 relay 刷新挂起的消息，减少切流丢包
        allow_err!(peer.send(&Message::new()).await);
        let saved_key = peer.take_key();
        *peer = new_peer;
        if let Some(enc) = saved_key {
            // 用相同 key 重建 Encrypt（序号归零）：换流瞬间丢弃的在途报文若保留
            // 旧序号会使新流收发序号永久错位、解密失败；两侧都在换流时刻归零，
            // 新流上序号自洽
            peer.set_key(enc.0);
            log::info!("Phase3: encryption key transferred to new stream (seq reset)");
        } else {
            log::warn!("Phase3: no encryption key from old stream!");
        }
        // 给新流 50ms 稳定时间
        hbb_common::tokio::time::sleep(Duration::from_millis(50)).await;
        // 注意：这里**不**记 phase3 success。换流只说明 KCP 握手完成，不代表
        // 这条流真的通（对称 NAT 下常见"假成功"）。成功记账改在真正收到对端
        // 数据时做（见主循环 peer.next() 的 Ok 分支），否则一次假成功就把
        // 熔断器计数清零，看门狗超时又不记失败，导致无限重试打洞。
        self.handler.update_direct(Some(true));
        self.handler.update_lan(false);
        self.handler
            .set_connection_type(peer.is_secured(), true, "UDP", relay_server);
        self.handler.set_punch_status("succeeded", "UDP");
        // 丢弃穿透阶段 channel：relay_upgrade_task 返回前会再发几条阶段描述
        // （阶段A/阶段B），若留着，主循环的 status_timer 会把它们当成新事件
        // 转发，把刚置的 succeeded 覆盖回 trying——表现为"盾牌已绿、文字还在
        // 穿透中"。
        //
        // 为什么不改成在主循环里判断：主循环的 `direct` 是 Client::start 解构
        // 出来的只读副本，换流后不会更新，`if !direct` 永远为真、守不住。只有
        // 在这里（换流真正发生的地方）清空才可靠。
        self.phase3_stage_rx = None;
        // 换流确认（看门狗）：直连流可能因 KCP 配对错误或单向 NAT 实际不通，
        // 而两端都认为"打洞成功"。这里主动发一个 from_client 的 TestDelay
        // （主机收到必原样回传），5s 内在新流上收到对端任何数据即确认双向
        // 可用；超时未确认则由主循环断开，让自动重连回退到中继，而不是
        // 僵死在一条不通的流上（表现为换流后无法操作远程主机）。
        let mut probe = Message::new();
        // 注意：TestDelay 在 message_proto 顶层（message_proto::TestDelay），
        // 不在 message 子模块下；本文件已 glob 导入 message_proto::*。
        probe.set_test_delay(TestDelay {
            from_client: true,
            ..Default::default()
        });
        if let Err(e) = peer.send(&probe).await {
            log::warn!("Phase3: failed to send direct-stream probe: {}", e);
        }
        self.punch_verify_deadline = Some(Instant::now() + Duration::from_secs(5));
        // 记录此刻的收包计数，超时时用它判断收方向到底有没有包
        self.punch_verify_rx_base = crate::kcp_stream::kcp_rx_total();
        log::info!(
            "Phase3: armed 5s verify watchdog (kcp_rx_total={})",
            self.punch_verify_rx_base
        );
        // 升级为 KCP 直连后接管 KcpStream：relay 路径下 Client::start 返回的
        // kcp 恒为 None，不更新的话断连时不会发 close_reason，对端要等 60s
        // KCP 超时才发现（KcpStream 仍存活至 io_loop 结束）
        *kcp = self
            .phase3_kcp
            .as_ref()
            .and_then(|h| h.lock().ok().and_then(|mut g| g.take()));
        true
    }

    async fn handle_msg_from_ui(&mut self, data: Data, peer: &mut Stream) -> bool {
        match data {
            Data::Close => {
                // 用户主动断开：重置 Phase3 熔断器，下次连接重新尝试打洞。
                // 自动重连不走这里（见 send_close_reason 的说明）。
                crate::common::reset_phase3_state();
                // 会话彻底结束：终止自动重连环。
                self.no_reconnect = true;
                self.send_close_reason(peer, "").await;
                return false;
            }
            Data::Login((os_username, os_password, password, remember)) => {
                self.handler
                    .handle_login_from_ui(os_username, os_password, password, remember, peer)
                    .await;
            }
            #[cfg(all(target_os = "windows", not(feature = "flutter")))]
            Data::ToggleClipboardFile => {
                self.check_clipboard_file_context();
            }
            Data::Message(msg) => {
                // Track user input for inactivity timeout
                let is_input = matches!(&msg.union, 
                    Some(message::Union::KeyEvent(_)) | 
                    Some(message::Union::MouseEvent(_)));
                if is_input {
                    self.last_input_time = Instant::now();
                    // Dismiss inactivity warning on any input
                    if self.inactivity_warning_remaining.is_some() {
                        self.inactivity_warning_remaining = None;
                        self.handler.set_punch_status("connected", "");
                    }
                }
                match &msg.union {
                    Some(message::Union::Misc(misc)) => match misc.union {
                        Some(misc::Union::RefreshVideo(_)) => {
                            self.video_threads.iter().for_each(|(_, v)| {
                                *v.discard_queue.write().unwrap() = true;
                            });
                        }
                        Some(misc::Union::RefreshVideoDisplay(display)) => {
                            if let Some(v) = self.video_threads.get_mut(&(display as usize)) {
                                *v.discard_queue.write().unwrap() = true;
                            }
                        }
                        _ => {}
                    },
                    _ => {}
                }
                allow_err!(peer.send(&msg).await);
            }
            Data::SendFiles((id, r#type, path, to, file_num, include_hidden, is_remote)) => {
                log::info!("send files, is remote {}", is_remote);
                let od = can_enable_overwrite_detection(self.handler.lc.read().unwrap().version);
                if is_remote {
                    log::debug!("New job {}, write to {} from remote {}", id, to, path);
                    let to = match r#type {
                        fs::JobType::Generic => fs::DataSource::FilePath(PathBuf::from(&to)),
                        fs::JobType::Printer => {
                            fs::DataSource::MemoryCursor(std::io::Cursor::new(Vec::new()))
                        }
                    };
                    self.write_jobs.push(fs::TransferJob::new_write(
                        id,
                        r#type,
                        path.clone(),
                        to,
                        file_num,
                        include_hidden,
                        is_remote,
                        od,
                    ));
                    allow_err!(
                        peer.send(&fs::new_send(id, r#type, path, file_num, include_hidden))
                            .await
                    );
                } else {
                    match fs::TransferJob::new_read(
                        id,
                        r#type,
                        to.clone(),
                        fs::DataSource::FilePath(PathBuf::from(&path)),
                        file_num,
                        include_hidden,
                        is_remote,
                        od,
                    ) {
                        Err(err) => {
                            self.handle_job_status(id, -1, Some(err.to_string()));
                        }
                        Ok(job) => {
                            log::debug!(
                                "New job {}, read {} to remote {}, {} files",
                                id,
                                path,
                                to,
                                job.files().len()
                            );
                            self.handler.update_folder_files(
                                job.id(),
                                job.files(),
                                path,
                                !is_remote,
                                true,
                            );
                            #[cfg(not(windows))]
                            let files = job.files().clone();
                            #[cfg(windows)]
                            let mut files = job.files().clone();
                            #[cfg(windows)]
                            if self.handler.peer_platform() != "Windows" {
                                // peer is not windows, need transform \ to /
                                fs::transform_windows_path(&mut files);
                            }
                            let total_size = job.total_size();
                            self.read_jobs.push(job);
                            self.timer = crate::rustdesk_interval(time::interval(MILLI1));
                            allow_err!(
                                peer.send(&fs::new_receive(id, to, file_num, files, total_size))
                                    .await
                            );
                        }
                    }
                }
            }
            Data::AddJob((id, r#type, path, to, file_num, include_hidden, is_remote)) => {
                let od = can_enable_overwrite_detection(self.handler.lc.read().unwrap().version);
                if is_remote {
                    log::debug!(
                        "new write waiting job {}, write to {} from remote {}",
                        id,
                        to,
                        path
                    );
                    let mut job = fs::TransferJob::new_write(
                        id,
                        r#type,
                        path.clone(),
                        fs::DataSource::FilePath(PathBuf::from(&to)),
                        file_num,
                        include_hidden,
                        is_remote,
                        od,
                    );
                    job.is_last_job = true;
                    self.write_jobs.push(job);
                } else {
                    match fs::TransferJob::new_read(
                        id,
                        r#type,
                        to.clone(),
                        fs::DataSource::FilePath(PathBuf::from(&path)),
                        file_num,
                        include_hidden,
                        is_remote,
                        od,
                    ) {
                        Err(err) => {
                            self.handle_job_status(id, -1, Some(err.to_string()));
                        }
                        Ok(mut job) => {
                            log::debug!(
                                "new read waiting job {}, read {} to remote {}, {} files",
                                id,
                                path,
                                to,
                                job.files().len()
                            );
                            self.handler.update_folder_files(
                                job.id(),
                                job.files(),
                                path,
                                !is_remote,
                                true,
                            );
                            job.is_last_job = true;
                            self.read_jobs.push(job);
                            self.timer = crate::rustdesk_interval(time::interval(MILLI1));
                        }
                    }
                }
            }
            Data::ResumeJob((id, is_remote)) => {
                if is_remote {
                    if let Some(job) = get_job(id, &mut self.write_jobs) {
                        job.is_last_job = false;
                        job.is_resume = true;
                        allow_err!(
                            peer.send(&fs::new_send(
                                id,
                                fs::JobType::Generic,
                                job.remote.clone(),
                                job.file_num,
                                job.show_hidden
                            ))
                            .await
                        );
                    }
                } else {
                    if let Some(job) = get_job(id, &mut self.read_jobs) {
                        match &job.data_source {
                            fs::DataSource::FilePath(_p) => {
                                job.is_last_job = false;
                                job.is_resume = true;
                                job.set_finished_size_on_resume();
                                #[cfg(not(windows))]
                                let files = job.files().clone();
                                #[cfg(windows)]
                                let mut files = job.files().clone();
                                #[cfg(windows)]
                                if self.handler.peer_platform() != "Windows" {
                                    // peer is not windows, need transform \ to /
                                    fs::transform_windows_path(&mut files);
                                }
                                allow_err!(
                                    peer.send(&fs::new_receive(
                                        id,
                                        job.remote.clone(),
                                        job.file_num,
                                        files,
                                        job.total_size(),
                                    ))
                                    .await
                                );
                            }
                            fs::DataSource::MemoryCursor(_) => {
                                // unreachable!()
                                log::error!("Resume job with memory cursor");
                            }
                        }
                    }
                }
            }
            Data::SetNoConfirm(id) => {
                if let Some(job) = self.remove_jobs.get_mut(&id) {
                    job.no_confirm = true;
                }
            }
            Data::ConfirmDeleteFiles((id, file_num)) => {
                if let Some(job) = self.remove_jobs.get_mut(&id) {
                    let i = file_num as usize;
                    if i < job.files.len() {
                        self.handler.ui_handler.confirm_delete_files(
                            id,
                            file_num,
                            job.files[i].name.clone(),
                        );
                    }
                }
            }
            Data::SetConfirmOverrideFile((id, file_num, need_override, remember, is_upload)) => {
                if is_upload {
                    if let Some(job) = fs::get_job(id, &mut self.read_jobs) {
                        if remember {
                            job.set_overwrite_strategy(Some(need_override));
                        }
                        job.confirm(&FileTransferSendConfirmRequest {
                            id,
                            file_num,
                            union: if need_override {
                                Some(file_transfer_send_confirm_request::Union::OffsetBlk(0))
                            } else {
                                Some(file_transfer_send_confirm_request::Union::Skip(true))
                            },
                            ..Default::default()
                        })
                        .await;
                    }
                } else {
                    if let Some(job) = fs::get_job(id, &mut self.write_jobs) {
                        if remember {
                            job.set_overwrite_strategy(Some(need_override));
                        }
                        let mut msg = Message::new();
                        let mut file_action = FileAction::new();
                        let req = FileTransferSendConfirmRequest {
                            id,
                            file_num,
                            union: if need_override {
                                Some(file_transfer_send_confirm_request::Union::OffsetBlk(0))
                            } else {
                                Some(file_transfer_send_confirm_request::Union::Skip(true))
                            },
                            ..Default::default()
                        };
                        job.confirm(&req).await;
                        file_action.set_send_confirm(req);
                        msg.set_file_action(file_action);
                        allow_err!(peer.send(&msg).await);
                    }
                }
            }
            Data::RemoveDirAll((id, path, is_remote, include_hidden)) => {
                let sep = self.handler.get_path_sep(is_remote);
                if is_remote {
                    let mut msg_out = Message::new();
                    let mut file_action = FileAction::new();
                    file_action.set_all_files(ReadAllFiles {
                        id,
                        path: path.clone(),
                        include_hidden,
                        ..Default::default()
                    });
                    msg_out.set_file_action(file_action);
                    allow_err!(peer.send(&msg_out).await);
                    self.remove_jobs
                        .insert(id, RemoveJob::new(Vec::new(), path, sep, is_remote));
                } else {
                    match fs::get_recursive_files(&path, include_hidden) {
                        Ok(entries) => {
                            self.handler.update_folder_files(
                                id,
                                &entries,
                                path.clone(),
                                !is_remote,
                                false,
                            );
                            self.remove_jobs
                                .insert(id, RemoveJob::new(entries, path, sep, is_remote));
                        }
                        Err(err) => {
                            self.handle_job_status(id, -1, Some(err.to_string()));
                        }
                    }
                }
            }
            Data::CancelJob(id) => {
                self.cancel_transfer_job(id, peer).await;
            }
            Data::RemoveDir((id, path)) => {
                let mut msg_out = Message::new();
                let mut file_action = FileAction::new();
                file_action.set_remove_dir(FileRemoveDir {
                    id,
                    path,
                    recursive: true,
                    ..Default::default()
                });
                msg_out.set_file_action(file_action);
                allow_err!(peer.send(&msg_out).await);
            }
            Data::RemoveFile((id, path, file_num, is_remote)) => {
                if is_remote {
                    let mut msg_out = Message::new();
                    let mut file_action = FileAction::new();
                    file_action.set_remove_file(FileRemoveFile {
                        id,
                        path,
                        file_num,
                        ..Default::default()
                    });
                    msg_out.set_file_action(file_action);
                    allow_err!(peer.send(&msg_out).await);
                } else {
                    match fs::remove_file(&path) {
                        Err(err) => {
                            self.handle_job_status(id, file_num, Some(err.to_string()));
                        }
                        Ok(()) => {
                            self.handle_job_status(id, file_num, None);
                        }
                    }
                }
            }
            Data::CreateDir((id, path, is_remote)) => {
                if is_remote {
                    let mut msg_out = Message::new();
                    let mut file_action = FileAction::new();
                    file_action.set_create(FileDirCreate {
                        id,
                        path,
                        ..Default::default()
                    });
                    msg_out.set_file_action(file_action);
                    allow_err!(peer.send(&msg_out).await);
                } else {
                    match fs::create_dir(&path) {
                        Err(err) => {
                            self.handle_job_status(id, -1, Some(err.to_string()));
                        }
                        Ok(()) => {
                            self.handle_job_status(id, -1, None);
                        }
                    }
                }
            }
            Data::RenameFile((id, path, new_name, is_remote)) => {
                if is_remote {
                    let mut msg_out = Message::new();
                    let mut file_action = FileAction::new();
                    file_action.set_rename(FileRename {
                        id,
                        path,
                        new_name,
                        ..Default::default()
                    });
                    msg_out.set_file_action(file_action);
                    allow_err!(peer.send(&msg_out).await);
                } else {
                    let err = fs::rename_file(&path, &new_name)
                        .err()
                        .map(|e| e.to_string());
                    self.handle_job_status(id, -1, err);
                }
            }
            Data::RecordScreen(start) => {
                self.handler.lc.write().unwrap().record_state = start;
                self.update_record_state();
            }
            Data::ElevateDirect => {
                let mut request = ElevationRequest::new();
                request.set_direct(true);
                let mut misc = Misc::new();
                misc.set_elevation_request(request);
                let mut msg = Message::new();
                msg.set_misc(misc);
                allow_err!(peer.send(&msg).await);
                self.elevation_requested = true;
            }
            Data::ElevateWithLogon(username, password) => {
                let mut request = ElevationRequest::new();
                request.set_logon(ElevationRequestWithLogon {
                    username,
                    password,
                    ..Default::default()
                });
                let mut misc = Misc::new();
                misc.set_elevation_request(request);
                let mut msg = Message::new();
                msg.set_misc(misc);
                allow_err!(peer.send(&msg).await);
                self.elevation_requested = true;
            }
            Data::NewVoiceCall => {
                let msg = new_voice_call_request(true);
                // Save the voice call request timestamp for the further validation.
                self.voice_call_request_timestamp = Some(
                    NonZeroI64::new(msg.voice_call_request().req_timestamp)
                        .unwrap_or(NonZeroI64::new(get_time()).unwrap()),
                );
                allow_err!(peer.send(&msg).await);
                self.handler.on_voice_call_waiting();
            }
            Data::CloseVoiceCall => {
                self.stop_voice_call();
                let msg = new_voice_call_request(false);
                self.handler
                    .on_voice_call_closed("Closed manually by the peer");
                allow_err!(peer.send(&msg).await);
            }
            Data::ResetDecoder(display) => match display {
                Some(display) => {
                    if let Some(v) = self.video_threads.get_mut(&display) {
                        v.video_sender.send(MediaData::Reset).ok();
                    }
                }
                None => {
                    for (_, v) in self.video_threads.iter_mut() {
                        v.video_sender.send(MediaData::Reset).ok();
                    }
                }
            },
            Data::TakeScreenshot((display, sid)) => {
                let mut msg = Message::new();
                msg.set_screenshot_request(ScreenshotRequest {
                    display,
                    sid,
                    ..Default::default()
                });
                allow_err!(peer.send(&msg).await);
            }
            _ => {}
        }
        true
    }

    #[inline]
    fn update_job_status(
        job: &fs::TransferJob,
        elapsed: i32,
        last_update_jobs_status: &mut (Instant, HashMap<i32, u64>),
        handler: &Session<T>,
    ) {
        if elapsed <= 0 {
            return;
        }
        let transferred = job.transferred();
        let last_transferred = {
            if let Some(v) = last_update_jobs_status.1.get(&job.id()) {
                v.to_owned()
            } else {
                0
            }
        };
        last_update_jobs_status.1.insert(job.id(), transferred);
        let speed = (transferred - last_transferred) as f64 / (elapsed as f64 / 1000.);
        let file_num = job.file_num() - 1;
        handler.job_progress(job.id(), file_num, speed, job.finished_size() as f64);
    }

    fn update_jobs_status(&mut self) {
        let elapsed = self.last_update_jobs_status.0.elapsed().as_millis() as i32;
        if elapsed >= 1000 {
            for job in self.read_jobs.iter() {
                Self::update_job_status(
                    job,
                    elapsed,
                    &mut self.last_update_jobs_status,
                    &self.handler,
                );
            }
            for job in self.write_jobs.iter() {
                Self::update_job_status(
                    job,
                    elapsed,
                    &mut self.last_update_jobs_status,
                    &mut self.handler,
                );
            }
            self.last_update_jobs_status.0 = Instant::now();
        }
    }

    async fn cancel_transfer_job(&mut self, id: i32, peer: &mut Stream) {
        let mut msg_out = Message::new();
        let mut file_action = FileAction::new();
        file_action.set_cancel(FileTransferCancel {
            id,
            ..Default::default()
        });
        msg_out.set_file_action(file_action);
        allow_err!(peer.send(&msg_out).await);
        if let Some(job) = fs::remove_job(id, &mut self.write_jobs) {
            job.remove_download_file();
        }
        let _ = fs::remove_job(id, &mut self.read_jobs);
        self.remove_jobs.remove(&id);
    }

    pub async fn sync_jobs_status_to_local(&mut self) -> bool {
        if !self.is_connected {
            return false;
        }
        let mut config: PeerConfig = self.handler.load_config();
        let mut transfer_metas = TransferSerde::default();
        for job in self.read_jobs.iter() {
            let json_str = serde_json::to_string(&job.gen_meta()).unwrap_or_default();
            transfer_metas.read_jobs.push(json_str);
        }
        for job in self.write_jobs.iter() {
            let json_str = serde_json::to_string(&job.gen_meta()).unwrap_or_default();
            transfer_metas.write_jobs.push(json_str);
        }
        log::info!("meta: {:?}", transfer_metas);
        if config.transfer != transfer_metas {
            config.transfer = transfer_metas;
            self.handler.save_config(config);
        }
        true
    }

    /// 文件传输会话在自动重连前的准备工作。
    ///
    /// 背景：自动重连循环复用同一个 `Remote`，其内存中的 `read_jobs`/`write_jobs`
    /// 会跨重连保留。但重连后被控端是一个全新的连接，并不知道旧连接上的传输任务，
    /// 若继续用残留的内存任务发送数据块，被控端因没有对应任务而丢弃，导致
    /// "重连后无法传输文件"。同时 `sync_jobs_status_to_local` 原本只在整个重连
    /// 循环结束后才落盘一次，重连时 `load_last_jobs` 读到的是过期/为空的续传信息。
    ///
    /// 处理：重连前先把当前进度（`file_num`）落盘、标记为重连（使 `load_last_jobs`
    /// 恢复的任务带 `auto_start` 自动续传），再清空内存任务，避免与重连后由
    /// `load_last_jobs` → `AddJob`/`ResumeJob` 重新下发的任务重复/错位。
    /// `ResumeJob` 会按落盘的 `file_num` 重新向被控端发起 `new_send`/`new_receive`
    /// 握手，从而在新连接上正确续传。
    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    pub async fn prepare_file_jobs_for_reconnect(&mut self) {
        if !self.handler.is_file_transfer() {
            return;
        }
        // 1. 落盘当前传输进度，供重连后按 file_num 续传
        let _ = self.sync_jobs_status_to_local().await;
        // 2. 标记为重连，使 load_last_jobs 恢复的任务 auto_start 自动续传
        self.handler
            .reconnect_count
            .fetch_add(1, Ordering::SeqCst);
        // 3. 清空内存中的残留任务，避免与重连后重新下发的任务重复/错位
        self.read_jobs.clear();
        self.write_jobs.clear();
        self.remove_jobs.clear();
        // 4. 重置定时器，避免残留 read 任务的 1ms 定时器空转
        self.timer = crate::rustdesk_interval(time::interval(SEC30));
    }

    async fn send_toggle_virtual_display_msg(&self, peer: &mut Stream) {
        if !self.peer_info.is_support_virtual_display() {
            return;
        }
        let lc = self.handler.lc.read().unwrap();
        let displays = lc.get_option("virtual-display");
        for d in displays.split(',') {
            if let Ok(index) = d.parse::<i32>() {
                let mut misc = Misc::new();
                misc.set_toggle_virtual_display(ToggleVirtualDisplay {
                    display: index,
                    on: true,
                    ..Default::default()
                });
                let mut msg_out = Message::new();
                msg_out.set_misc(misc);
                allow_err!(peer.send(&msg_out).await);
            }
        }
    }

    async fn send_toggle_privacy_mode_msg(&self, peer: &mut Stream) {
        let lc = self.handler.lc.read().unwrap();
        if lc.version >= hbb_common::get_version_number("1.2.4")
            && lc.get_toggle_option("privacy-mode")
        {
            let impl_key = lc.get_option("privacy-mode-impl-key");
            if impl_key == crate::privacy_mode::PRIVACY_MODE_IMPL_WIN_VIRTUAL_DISPLAY
                && !self.peer_info.is_support_virtual_display()
            {
                return;
            }
            let mut misc = Misc::new();
            misc.set_toggle_privacy_mode(TogglePrivacyMode {
                impl_key,
                on: true,
                ..Default::default()
            });
            let mut msg_out = Message::new();
            msg_out.set_misc(misc);
            allow_err!(peer.send(&msg_out).await);
        }
    }

    fn contains_key_frame(vf: &VideoFrame) -> bool {
        use video_frame::Union::*;
        match &vf.union {
            Some(vf) => match vf {
                Vp8s(f) | Vp9s(f) | Av1s(f) | H264s(f) | H265s(f) => f.frames.iter().any(|e| e.key),
                _ => false,
            },
            None => false,
        }
    }

    // Currently, this function only considers decoding speed and queue length, not network delay.
    // The controlled end can consider auto fps as the maximum decoding fps.
    #[inline]
    fn fps_control(&mut self, direct: bool, real_fps_map: HashMap<usize, i32>) {
        self.video_threads.iter_mut().for_each(|(k, v)| {
            let real_fps = real_fps_map.get(k).cloned().unwrap_or_default();
            if real_fps == 0 {
                v.fps_control.inactive_counter += 1;
            } else {
                v.fps_control.inactive_counter = 0;
            }
        });
        let custom_fps = self.handler.lc.read().unwrap().custom_fps.clone();
        let custom_fps = custom_fps.lock().unwrap().clone();
        let mut custom_fps = custom_fps.unwrap_or(30);
        if custom_fps < 5 || custom_fps > 120 {
            custom_fps = 30;
        }
        let inactive_threshold = 15;
        let max_queue_len = self
            .video_threads
            .iter()
            .map(|v| v.1.video_queue.read().unwrap().len())
            .max()
            .unwrap_or_default();
        let min_decode_fps = self
            .video_threads
            .iter()
            .filter(|v| v.1.fps_control.inactive_counter < inactive_threshold)
            .map(|v| *v.1.decode_fps.read().unwrap())
            .min()
            .flatten();
        let Some(min_decode_fps) = min_decode_fps else {
            return;
        };
        let mut limited_fps = if direct {
            min_decode_fps * 9 / 10 // 30 got 27
        } else {
            min_decode_fps * 4 / 5 // 30 got 24
        };
        if limited_fps > custom_fps {
            limited_fps = custom_fps;
        }
        let last_auto_fps = self.handler.lc.read().unwrap().last_auto_fps.clone();
        let displays = self.video_threads.keys().cloned().collect::<Vec<_>>();
        let mut fps_trending = |display: usize| {
            let thread = self.video_threads.get_mut(&display)?;
            let ctl = &mut thread.fps_control;
            let len = thread.video_queue.read().unwrap().len();
            let decode_fps = thread.decode_fps.read().unwrap().clone()?;
            let last_auto_fps = last_auto_fps.clone().unwrap_or(custom_fps as _);
            if ctl.inactive_counter > inactive_threshold {
                return None;
            }
            if len > 1 && last_auto_fps > limited_fps || len > std::cmp::max(1, decode_fps / 2) {
                ctl.idle_counter = 0;
                return Some(false);
            }
            if len <= 1 {
                ctl.idle_counter += 1;
                if ctl.idle_counter > 3 && last_auto_fps + 3 <= limited_fps {
                    return Some(true);
                }
            }
            if len > 1 {
                ctl.idle_counter = 0;
            }
            None
        };
        let trendings: Vec<_> = displays.iter().map(|k| fps_trending(*k)).collect();
        let should_decrease = trendings.iter().any(|v| *v == Some(false));
        let should_increase = !should_decrease && trendings.iter().any(|v| *v == Some(true));
        if last_auto_fps.is_none() || should_decrease || should_increase {
            // limited_fps to ensure decoding is faster than encoding
            let mut auto_fps = limited_fps;
            if should_decrease && limited_fps < max_queue_len {
                auto_fps = limited_fps / 2;
            }
            if auto_fps < 1 {
                auto_fps = 1;
            }
            if Some(auto_fps) != last_auto_fps {
                let mut misc = Misc::new();
                misc.set_option(OptionMessage {
                    custom_fps: auto_fps as _,
                    ..Default::default()
                });
                let mut msg = Message::new();
                msg.set_misc(misc);
                self.sender.send(Data::Message(msg)).ok();
                log::info!("Set fps to {}", auto_fps);
                self.handler.lc.write().unwrap().last_auto_fps = Some(auto_fps);
            }
        }
        // send refresh
        for (display, thread) in self.video_threads.iter_mut() {
            let ctl = &mut thread.fps_control;
            let video_queue = thread.video_queue.read().unwrap();
            let tolerable = std::cmp::min(min_decode_fps, video_queue.capacity() / 2);
            if ctl.refresh_times < 20 // enough
                    && (video_queue.len() > tolerable
                            && (ctl.refresh_times == 0 || ctl.last_refresh_instant.map(|t|t.elapsed().as_secs() > 10).unwrap_or(false)))
            {
                // Refresh causes client set_display, left frames cause flickering.
                drop(video_queue);
                self.handler.refresh_video(*display as _);
                log::info!("Refresh display {} to reduce delay", display);
                ctl.refresh_times += 1;
                ctl.last_refresh_instant = Some(Instant::now());
            }
        }
    }

    fn check_view_camera_support(&self, peer_version: &str, peer_platform: &str) -> bool {
        if self.peer_info.support_view_camera {
            return true;
        }
        if hbb_common::get_version_number(&peer_version) < hbb_common::get_version_number("1.3.9")
            && (peer_platform == "Windows" || peer_platform == "Linux")
        {
            self.handler.msgbox(
                "error",
                "Download new version",
                "upgrade_remote_rustdesk_client_to_{1.3.9}_tip",
                "",
            );
        } else {
            self.handler.on_error("view_camera_unsupported_tip");
        }
        return false;
    }

    fn check_terminal_support(&self, peer_version: &str) -> bool {
        if self.peer_info.support_terminal {
            return true;
        }
        if hbb_common::get_version_number(&peer_version) < hbb_common::get_version_number("1.4.1") {
            self.handler.msgbox(
                "error",
                "Remote terminal not supported",
                "Remote terminal is not supported by the remote side. Please upgrade to version 1.4.1 or higher.",
                "",
            );
        } else {
            self.handler
                .on_error("Remote terminal is not supported by the remote side");
        }
        return false;
    }

    async fn handle_msg_from_peer(&mut self, data: &[u8], peer: &mut Stream) -> bool {
        if let Ok(msg_in) = Message::parse_from_bytes(&data) {
            match msg_in.union {
                Some(message::Union::VideoFrame(vf)) => {
                    if !self.first_frame {
                        self.first_frame = true;
                        self.handler.close_success();
                        self.handler.adapt_size();
                        self.send_toggle_virtual_display_msg(peer).await;
                        self.send_toggle_privacy_mode_msg(peer).await;
                    }
                    self.video_format = CodecFormat::from(&vf);

                    let display = vf.display as usize;
                    if !self.video_threads.contains_key(&display) {
                        self.new_video_thread(display);
                    }
                    let Some(thread) = self.video_threads.get_mut(&display) else {
                        return true;
                    };
                    if Self::contains_key_frame(&vf) {
                        thread
                            .video_sender
                            .send(MediaData::VideoFrame(Box::new(vf)))
                            .ok();
                    } else {
                        let video_queue = thread.video_queue.read().unwrap();
                        if video_queue.force_push(vf).is_some() {
                            drop(video_queue);
                            self.handler.refresh_video(display as _);
                        } else {
                            thread.video_sender.send(MediaData::VideoQueue).ok();
                        }
                    }
                }
                Some(message::Union::Hash(hash)) => {
                    self.handler
                        .handle_hash(&self.handler.password.clone(), hash, peer)
                        .await;
                }
                Some(message::Union::LoginResponse(lr)) => match lr.union {
                    Some(login_response::Union::Error(err)) => {
                        if err == client::REQUIRE_2FA {
                            self.handler.lc.write().unwrap().enable_trusted_devices =
                                lr.enable_trusted_devices;
                        }
                        if !self.handler.handle_login_error(&err) {
                            return false;
                        }
                    }
                    Some(login_response::Union::PeerInfo(pi)) => {
                        let peer_version = pi.version.clone();
                        let peer_platform = pi.platform.clone();
                        self.set_peer_info(&pi);
                        if self.handler.is_view_camera() {
                            if !self.check_view_camera_support(&peer_version, &peer_platform) {
                                self.handler.lc.write().unwrap().handle_peer_info(&pi);
                                // 对端版本过低/不支持摄像头：重连也只是再弹一次同样的
                                // 对话框，属"会话结束"语义。
                                self.no_reconnect = true;
                                return false;
                            }
                        }
                        if self.handler.is_terminal() {
                            if !self.check_terminal_support(&peer_version) {
                                self.handler.lc.write().unwrap().handle_peer_info(&pi);
                                // 同上：终端不受支持，不自动重连以免无限弹窗。
                                self.no_reconnect = true;
                                return false;
                            }
                        }
                        self.handler.handle_peer_info(pi);
                        #[cfg(all(target_os = "windows", not(feature = "flutter")))]
                        self.check_clipboard_file_context();
                        if self.handler.is_default() {
                            #[cfg(feature = "flutter")]
                            #[cfg(not(target_os = "ios"))]
                            let rx = Client::try_start_clipboard(None);
                            #[cfg(not(feature = "flutter"))]
                            #[cfg(not(any(target_os = "android", target_os = "ios")))]
                            let rx = Client::try_start_clipboard(Some(
                                crate::client::ClientClipboardContext {
                                    cfg: self.handler.get_permission_config(),
                                    tx: self.sender.clone(),
                                    #[cfg(feature = "unix-file-copy-paste")]
                                    is_file_supported: crate::is_support_file_copy_paste(
                                        &peer_version,
                                    ),
                                },
                            ));
                            // To make sure current text clipboard data is updated.
                            #[cfg(not(target_os = "ios"))]
                            if let Some(mut rx) = rx {
                                timeout(CLIPBOARD_INTERVAL, rx.recv()).await.ok();
                            }

                            #[cfg(not(any(target_os = "android", target_os = "ios")))]
                            if self.handler.lc.read().unwrap().sync_init_clipboard.v {
                                if let Some(msg_out) = crate::clipboard::get_current_clipboard_msg(
                                    &peer_version,
                                    &peer_platform,
                                    crate::clipboard::ClipboardSide::Client,
                                ) {
                                    let sender = self.sender.clone();
                                    let permission_config = self.handler.get_permission_config();
                                    tokio::spawn(async move {
                                        if permission_config.is_text_clipboard_required() {
                                            sender.send(Data::Message(msg_out)).ok();
                                        }
                                    });
                                }
                            }
                            // to-do: Android, is `sync_init_clipboard` really needed?
                            // https://github.com/rustdesk/rustdesk/discussions/9010

                            #[cfg(feature = "flutter")]
                            #[cfg(not(target_os = "ios"))]
                            crate::flutter::update_text_clipboard_required();

                            #[cfg(all(feature = "flutter", feature = "unix-file-copy-paste"))]
                            crate::flutter::update_file_clipboard_required();

                            // on connection established client
                            #[cfg(all(feature = "flutter", feature = "plugin_framework"))]
                            #[cfg(not(any(target_os = "android", target_os = "ios")))]
                            crate::plugin::handle_listen_event(
                                crate::plugin::EVENT_ON_CONN_CLIENT.to_owned(),
                                self.handler.get_id(),
                            );
                        }

                        if self.handler.is_file_transfer() {
                            self.handler.load_last_jobs();
                        }

                        self.is_connected = true;
                    }
                    _ => {}
                },
                Some(message::Union::CursorData(cd)) => {
                    self.handler.set_cursor_data(cd);
                }
                Some(message::Union::CursorId(id)) => {
                    self.handler.set_cursor_id(id.to_string());
                }
                Some(message::Union::CursorPosition(cp)) => {
                    self.handler.set_cursor_position(cp);
                }
                Some(message::Union::Clipboard(cb)) => {
                    if !self.handler.lc.read().unwrap().disable_clipboard.v {
                        #[cfg(not(any(target_os = "android", target_os = "ios")))]
                        update_clipboard(vec![cb], ClipboardSide::Client);
                        #[cfg(target_os = "ios")]
                        {
                            let content = if cb.compress {
                                hbb_common::compress::decompress(&cb.content)
                            } else {
                                cb.content.into()
                            };
                            if let Ok(content) = String::from_utf8(content) {
                                self.handler.clipboard(content);
                            }
                        }
                        #[cfg(target_os = "android")]
                        crate::clipboard::handle_msg_clipboard(cb);
                    }
                }
                Some(message::Union::MultiClipboards(_mcb)) => {
                    if !self.handler.lc.read().unwrap().disable_clipboard.v {
                        #[cfg(not(any(target_os = "android", target_os = "ios")))]
                        update_clipboard(_mcb.clipboards, ClipboardSide::Client);
                        #[cfg(target_os = "ios")]
                        {
                            if let Some(cb) = _mcb
                                .clipboards
                                .iter()
                                .find(|c| c.format.enum_value() == Ok(ClipboardFormat::Text))
                            {
                                let content = if cb.compress {
                                    hbb_common::compress::decompress(&cb.content)
                                } else {
                                    cb.content.to_vec()
                                };
                                if let Ok(content) = String::from_utf8(content) {
                                    self.handler.clipboard(content);
                                }
                            }
                        }
                        #[cfg(target_os = "android")]
                        crate::clipboard::handle_msg_multi_clipboards(_mcb);
                    }
                }
                #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
                Some(message::Union::Cliprdr(clip)) => {
                    self.handle_cliprdr_msg(clip, peer).await;
                }
                Some(message::Union::FileResponse(fr)) => {
                    match fr.union {
                        Some(file_response::Union::EmptyDirs(res)) => {
                            self.handler.update_empty_dirs(res);
                        }
                        Some(file_response::Union::Dir(fd)) => {
                            #[cfg(windows)]
                            let entries = fd.entries.to_vec();
                            #[cfg(not(windows))]
                            let mut entries = fd.entries.to_vec();
                            #[cfg(not(windows))]
                            {
                                if self.handler.peer_platform() == "Windows" {
                                    fs::transform_windows_path(&mut entries);
                                }
                            }
                            // We cannot call cancel_transfer_job/handle_job_status while holding
                            // a mutable borrow from fs::get_job(&mut self.write_jobs), so defer
                            // the error handling until after the borrow scope ends.
                            let mut set_files_err = None;
                            if let Some(job) = fs::get_job(fd.id, &mut self.write_jobs) {
                                log::info!("job set_files: {:?}", entries);
                                if let Err(err) = job.set_files(entries) {
                                    set_files_err = Some(err.to_string());
                                } else {
                                    job.set_finished_size_on_resume();
                                    self.handler.update_folder_files(
                                        fd.id,
                                        job.files(),
                                        fd.path,
                                        false,
                                        false,
                                    );
                                }
                            } else if let Some(job) = self.remove_jobs.get_mut(&fd.id) {
                                // Intentionally keep raw entries here:
                                // - remote remove flow executes deletions on peer side;
                                // - local remove flow is populated from local get_recursive_files().
                                job.files = entries;
                                self.handler
                                    .update_folder_files(fd.id, &job.files, fd.path, false, false);
                            } else {
                                self.handler
                                    .update_folder_files(fd.id, &entries, fd.path, false, false);
                            }
                            if let Some(err) = set_files_err {
                                log::warn!(
                                    "Rejected unsafe file list from remote peer for job {}: {}",
                                    fd.id,
                                    err
                                );
                                self.cancel_transfer_job(fd.id, peer).await;
                                self.handle_job_status(fd.id, -1, Some(err));
                            }
                        }
                        Some(file_response::Union::Digest(digest)) => {
                            if digest.is_upload {
                                if let Some(job) = fs::get_job(digest.id, &mut self.read_jobs) {
                                    if let Some(file) = job.files().get(digest.file_num as usize) {
                                        if let fs::DataSource::FilePath(p) = &job.data_source {
                                            let read_path =
                                                get_string(&fs::TransferJob::join(p, &file.name));
                                            let mut overwrite_strategy =
                                                job.default_overwrite_strategy();
                                            let mut offset = 0;
                                            if digest.is_identical && job.is_resume {
                                                if digest.transferred_size > 0 {
                                                    overwrite_strategy = Some(true);
                                                    offset = digest.transferred_size as _;
                                                }
                                            }
                                            if let Some(overwrite) = overwrite_strategy {
                                                let req = FileTransferSendConfirmRequest {
                                                    id: digest.id,
                                                    file_num: digest.file_num,
                                                    union: Some(if overwrite {
                                                        file_transfer_send_confirm_request::Union::OffsetBlk(offset)
                                                    } else {
                                                        file_transfer_send_confirm_request::Union::Skip(
                                                            true,
                                                        )
                                                    }),
                                                    ..Default::default()
                                                };
                                                job.confirm(&req).await;
                                                let msg = new_send_confirm(req);
                                                allow_err!(peer.send(&msg).await);
                                            } else {
                                                self.handler.override_file_confirm(
                                                    digest.id,
                                                    digest.file_num,
                                                    read_path,
                                                    true,
                                                    digest.is_identical,
                                                );
                                            }
                                        }
                                    }
                                }
                            } else {
                                if let Some(job) = fs::get_job(digest.id, &mut self.write_jobs) {
                                    if let Some(file) = job.files().get(digest.file_num as usize) {
                                        if let fs::DataSource::FilePath(p) = &job.data_source {
                                            let write_path =
                                                get_string(&fs::TransferJob::join(p, &file.name));
                                            job.set_digest(digest.file_size, digest.last_modified);
                                            let peer_ver = self.handler.lc.read().unwrap().version;
                                            let is_support_resume =
                                                crate::is_support_file_transfer_resume_num(
                                                    peer_ver,
                                                );
                                            match fs::is_write_need_confirmation(
                                                is_support_resume && job.is_resume,
                                                &write_path,
                                                &digest,
                                            ) {
                                                Ok(res) => match res {
                                                    DigestCheckResult::IsSame => {
                                                        let req = FileTransferSendConfirmRequest {
                                                            id: digest.id,
                                                            file_num: digest.file_num,
                                                            union: Some(file_transfer_send_confirm_request::Union::Skip(true)),
                                                            ..Default::default()
                                                        };
                                                        job.confirm(&req).await;
                                                        let msg = new_send_confirm(req);
                                                        allow_err!(peer.send(&msg).await);
                                                    }
                                                    DigestCheckResult::NeedConfirm(digest) => {
                                                        let mut overwrite_strategy =
                                                            job.default_overwrite_strategy();
                                                        let mut offset = 0;
                                                        if digest.is_identical
                                                            && job.is_resume
                                                            && digest.transferred_size > 0
                                                        {
                                                            overwrite_strategy = Some(true);
                                                            offset = digest.transferred_size as _;
                                                        }
                                                        if let Some(overwrite) = overwrite_strategy
                                                        {
                                                            let req =
                                                                FileTransferSendConfirmRequest {
                                                                    id: digest.id,
                                                                    file_num: digest.file_num,
                                                                    union: Some(if overwrite {
                                                                        file_transfer_send_confirm_request::Union::OffsetBlk(offset)
                                                                    } else {
                                                                        file_transfer_send_confirm_request::Union::Skip(true)
                                                                    }),
                                                                    ..Default::default()
                                                                };
                                                            job.confirm(&req).await;
                                                            let msg = new_send_confirm(req);
                                                            allow_err!(peer.send(&msg).await);
                                                        } else {
                                                            self.handler.override_file_confirm(
                                                                digest.id,
                                                                digest.file_num,
                                                                write_path,
                                                                false,
                                                                digest.is_identical,
                                                            );
                                                        }
                                                    }
                                                    DigestCheckResult::NoSuchFile => {
                                                        let req = FileTransferSendConfirmRequest {
                                                        id: digest.id,
                                                        file_num: digest.file_num,
                                                        union: Some(file_transfer_send_confirm_request::Union::OffsetBlk(0)),
                                                        ..Default::default()
                                                    };
                                                        job.confirm(&req).await;
                                                        let msg = new_send_confirm(req);
                                                        allow_err!(peer.send(&msg).await);
                                                    }
                                                },
                                                Err(err) => {
                                                    println!("error receiving digest: {}", err);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Some(file_response::Union::Block(block)) => {
                            if let Some(job) = fs::get_job(block.id, &mut self.write_jobs) {
                                if let Err(_err) = job.write(block).await {
                                    // to-do: add "skip" for writing job
                                }
                                if job.r#type == fs::JobType::Generic {
                                    self.update_jobs_status();
                                }
                            }
                        }
                        Some(file_response::Union::Done(d)) => {
                            let mut err: Option<String> = None;
                            let mut job_type = fs::JobType::Generic;
                            let mut printer_data = None;
                            if let Some(job) = fs::remove_job(d.id, &mut self.write_jobs) {
                                job.modify_time();
                                err = job.job_error();
                                job_type = job.r#type;
                                printer_data = match job.get_buf_data().await {
                                    Ok(d) => d,
                                    Err(e) => {
                                        log::error!("Failed to get the printer data: {}", e);
                                        None
                                    }
                                };
                            }
                            match job_type {
                                fs::JobType::Generic => {
                                    self.handle_job_status(d.id, d.file_num, err);
                                }
                                fs::JobType::Printer => {
                                    if let Some(err) = err {
                                        log::error!("Receive print job failed, error {err}");
                                    } else {
                                        log::info!(
                                            "Receive print job done, data len: {:?}",
                                            printer_data.as_ref().map(|d| d.len()).unwrap_or(0)
                                        );
                                        #[cfg(target_os = "windows")]
                                        if let Some(data) = printer_data {
                                            let printer_name = self
                                                .handler
                                                .printer_names
                                                .write()
                                                .unwrap()
                                                .remove(&d.id);
                                            // Spawn a new thread to handle the print job.
                                            // Or print job will block the ui thread.
                                            std::thread::spawn(move || {
                                                if let Err(e) =
                                                    crate::platform::send_raw_data_to_printer(
                                                        printer_name,
                                                        data,
                                                    )
                                                {
                                                    log::error!("Print job error: {}", e);
                                                }
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        Some(file_response::Union::Error(e)) => {
                            let job_type = fs::remove_job(e.id, &mut self.write_jobs)
                                .or_else(|| fs::remove_job(e.id, &mut self.read_jobs))
                                .map(|j| j.r#type)
                                .unwrap_or(fs::JobType::Generic);
                            match job_type {
                                fs::JobType::Generic => {
                                    self.handle_job_status(e.id, e.file_num, Some(e.error));
                                }
                                fs::JobType::Printer => {
                                    log::error!("Printer job error: {}", e.error);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                Some(message::Union::Misc(misc)) => match misc.union {
                    Some(misc::Union::AudioFormat(f)) => {
                        self.audio_sender.send(MediaData::AudioFormat(f)).ok();
                    }
                    Some(misc::Union::ChatMessage(c)) => {
                        self.handler.new_message(c.text);
                    }
                    Some(misc::Union::PermissionInfo(p)) => {
                        log::info!("Change permission {:?} -> {}", p.permission, p.enabled);
                        // https://github.com/rustdesk/rustdesk/issues/3703#issuecomment-1474734754
                        match p.permission.enum_value() {
                            Ok(Permission::Keyboard) => {
                                *self.handler.server_keyboard_enabled.write().unwrap() = p.enabled;
                                #[cfg(feature = "flutter")]
                                #[cfg(not(target_os = "ios"))]
                                crate::flutter::update_text_clipboard_required();
                                #[cfg(all(feature = "flutter", feature = "unix-file-copy-paste"))]
                                crate::flutter::update_file_clipboard_required();
                                self.handler.set_permission("keyboard", p.enabled);
                            }
                            Ok(Permission::Clipboard) => {
                                *self.handler.server_clipboard_enabled.write().unwrap() = p.enabled;
                                #[cfg(feature = "flutter")]
                                #[cfg(not(target_os = "ios"))]
                                crate::flutter::update_text_clipboard_required();
                                self.handler.set_permission("clipboard", p.enabled);
                            }
                            Ok(Permission::Audio) => {
                                self.handler.set_permission("audio", p.enabled);
                            }
                            Ok(Permission::File) => {
                                *self.handler.server_file_transfer_enabled.write().unwrap() =
                                    p.enabled;
                                if !p.enabled && self.handler.is_file_transfer() {
                                    return true;
                                }
                                #[cfg(all(feature = "flutter", feature = "unix-file-copy-paste"))]
                                crate::flutter::update_file_clipboard_required();
                                self.handler.set_permission("file", p.enabled);
                                #[cfg(feature = "unix-file-copy-paste")]
                                if !p.enabled {
                                    try_empty_clipboard_files(
                                        ClipboardSide::Client,
                                        self.client_conn_id,
                                    );
                                }
                            }
                            Ok(Permission::Restart) => {
                                self.handler.set_permission("restart", p.enabled);
                            }
                            Ok(Permission::Shutdown) => {
                                self.handler.set_permission("shutdown", p.enabled);
                            }
                            Ok(Permission::Recording) => {
                                self.handler.lc.write().unwrap().record_permission = p.enabled;
                                self.update_record_state();
                                self.handler.set_permission("recording", p.enabled);
                            }
                            Ok(Permission::BlockInput) => {
                                self.handler.set_permission("block_input", p.enabled);
                            }
                            Ok(Permission::PrivacyMode) => {
                                self.handler.set_permission("privacy_mode", p.enabled);
                            }
                            _ => {}
                        }
                    }
                    Some(misc::Union::SwitchDisplay(s)) => {
                        self.handler.handle_peer_switch_display(&s);
                        if let Some(thread) = self.video_threads.get_mut(&(s.display as usize)) {
                            thread.video_sender.send(MediaData::Reset).ok();
                        }

                        let mut scale = 1.0;
                        if let Some(pi) = &self.handler.lc.read().unwrap().peer_info {
                            if let Some(d) = pi.displays.get(s.display as usize) {
                                scale = d.scale;
                            }
                        }

                        if s.width > 0 && s.height > 0 {
                            self.handler.set_display(
                                s.x,
                                s.y,
                                s.width,
                                s.height,
                                s.cursor_embedded,
                                scale,
                            );
                        }
                    }
                    Some(misc::Union::CloseReason(c)) => {
                        // 对端主动关闭：会话结束，不再自动重连（也不需要回发关闭原因）
                        self.sent_close_reason = true;
                        self.no_reconnect = true;
                        self.handler.msgbox("error", "Connection Error", &c, "");
                        return false;
                    }
                    Some(misc::Union::BackNotification(notification)) => {
                        if !self.handle_back_notification(notification).await {
                            return false;
                        }
                    }
                    Some(misc::Union::Uac(uac)) => {
                        let keyboard = self.handler.server_keyboard_enabled.read().unwrap().clone();
                        #[cfg(feature = "flutter")]
                        {
                            if uac && keyboard {
                                self.handler.msgbox(
                                    "on-uac",
                                    "Prompt",
                                    "Please wait for confirmation of UAC...",
                                    "",
                                );
                            } else {
                                self.handler.cancel_msgbox("on-uac");
                                self.handler.cancel_msgbox("wait-uac");
                                self.handler.cancel_msgbox("elevation-error");
                            }
                        }
                        #[cfg(not(feature = "flutter"))]
                        {
                            let msgtype = "custom-uac-nocancel";
                            let title = "Prompt";
                            let text = "Please wait for confirmation of UAC...";
                            let link = "";
                            if uac && keyboard {
                                self.handler.msgbox(msgtype, title, text, link);
                            } else {
                                self.handler.cancel_msgbox(&format!(
                                    "{}-{}-{}-{}",
                                    msgtype, title, text, link,
                                ));
                            }
                        }
                    }
                    Some(misc::Union::ForegroundWindowElevated(elevated)) => {
                        let keyboard = self.handler.server_keyboard_enabled.read().unwrap().clone();
                        #[cfg(feature = "flutter")]
                        {
                            if elevated && keyboard {
                                self.handler.msgbox(
                                    "on-foreground-elevated",
                                    "Prompt",
                                    "elevated_foreground_window_tip",
                                    "",
                                );
                            } else {
                                self.handler.cancel_msgbox("on-foreground-elevated");
                                self.handler.cancel_msgbox("wait-uac");
                                self.handler.cancel_msgbox("elevation-error");
                            }
                        }
                        #[cfg(not(feature = "flutter"))]
                        {
                            let msgtype = "custom-elevated-foreground-nocancel";
                            let title = "Prompt";
                            let text = "elevated_foreground_window_tip";
                            let link = "";
                            if elevated && keyboard {
                                self.handler.msgbox(msgtype, title, text, link);
                            } else {
                                self.handler.cancel_msgbox(&format!(
                                    "{}-{}-{}-{}",
                                    msgtype, title, text, link,
                                ));
                            }
                        }
                    }
                    Some(misc::Union::ElevationResponse(err)) => {
                        if err.is_empty() {
                            self.handler.msgbox("wait-uac", "", "", "");
                        } else {
                            self.handler.cancel_msgbox("wait-uac");
                            self.handler
                                .msgbox("elevation-error", "Elevation Error", &err, "");
                        }
                    }
                    Some(misc::Union::PortableServiceRunning(b)) => {
                        self.handler.portable_service_running(b);
                        if self.elevation_requested && b {
                            self.handler.msgbox(
                                "custom-nocancel-success",
                                "Successful",
                                "Elevate successfully",
                                "",
                            );
                        }
                    }
                    #[cfg(feature = "flutter")]
                    #[cfg(not(any(target_os = "android", target_os = "ios")))]
                    Some(misc::Union::SwitchBack(_)) => {
                        let allow_switch_back = self
                            .handler
                            .lc
                            .write()
                            .unwrap()
                            .consume_switch_back_permission();
                        if allow_switch_back {
                            self.handler.switch_back(&self.handler.get_id());
                        } else {
                            log::warn!(
                                "Ignored unsolicited SwitchBack from {}",
                                self.handler.get_id()
                            );
                        }
                    }
                    #[cfg(all(feature = "flutter", feature = "plugin_framework"))]
                    #[cfg(not(any(target_os = "android", target_os = "ios")))]
                    Some(misc::Union::PluginRequest(p)) => {
                        allow_err!(crate::plugin::handle_server_event(
                            &p.id,
                            &self.handler.get_id(),
                            &p.content
                        ));
                        // to-do: show message box on UI when error occurs?
                    }
                    #[cfg(all(feature = "flutter", feature = "plugin_framework"))]
                    #[cfg(not(any(target_os = "android", target_os = "ios")))]
                    Some(misc::Union::PluginFailure(p)) => {
                        let name = if p.name.is_empty() {
                            "plugin".to_string()
                        } else {
                            p.name
                        };
                        self.handler.msgbox("custom-nocancel", &name, &p.msg, "");
                    }
                    Some(misc::Union::SupportedEncoding(e)) => {
                        log::info!("update supported encoding:{:?}", e);
                        self.handler.lc.write().unwrap().supported_encoding = e;
                    }
                    Some(misc::Union::FollowCurrentDisplay(d_idx)) => {
                        self.handler.set_current_display(d_idx);
                    }
                    Some(misc::Union::PunchPeerAddr(ppa)) => {
                        // Phase 3: Received peer's public address (+同步信号) through relay.
                        // 用显式 addr_type 分类（取代"同 IP 不同端口=TCP"启发式，
                        // 启发式在地址发送顺序变化时会把 UDP 地址误判为 TCP）。
                        if let Ok(peer_addr) = ppa.addr.parse::<std::net::SocketAddr>() {
                            // 忽略无效地址（0.0.0.0 不可打洞；早前的时间戳同步机制已移除）
                            if peer_addr.ip().is_unspecified() || peer_addr.is_ipv6() {
                                log::info!("Phase3: ignore unusable peer address: {}", peer_addr);
                            } else {
                                let addr_type = ppa.addr_type;
                                log::info!("Phase3: received peer address: {} (ready={}, delta={}, sync_at={}, type={})",
                                    peer_addr, ppa.ready, ppa.delta,
                                    ppa.sync_at_ms, addr_type);
                                let info = crate::common::PunchAddrInfo {
                                    addr: peer_addr,
                                    ready: ppa.ready,
                                    delta: ppa.delta,
                                    sync_at_ms: ppa.sync_at_ms,
                                    addr_type,
                                };
                                if addr_type == crate::common::PUNCH_ADDR_TYPE_TCP {
                                    // TCP listener 地址 → TCP simultaneous open 目标
                                    if let Some(ref punch_tcp) = self.punch_tcp_addrs {
                                        if let Ok(mut addrs) = punch_tcp.lock() {
                                            if !addrs.contains(&peer_addr) {
                                                addrs.push(peer_addr);
                                                log::info!("Phase3: added TCP peer address: {}", peer_addr);
                                            }
                                        }
                                    }
                                } else if let Some(ref punch_peer) = self.punch_peer_addrs {
                                    // UDP / IPv6 地址 → KCP 打洞目标（打洞任务自行忽略 IPv6）
                                    if let Ok(mut addrs) = punch_peer.lock() {
                                        if !addrs.iter().any(|a| a.addr == peer_addr) {
                                            addrs.push(info);
                                            log::info!("Phase3: added KCP peer address (ready={}, type={}): {}",
                                                info.ready, addr_type, peer_addr);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    _ => {}
                },
                Some(message::Union::TestDelay(t)) => {
                    self.handler.handle_test_delay(t, peer).await;
                }
                Some(message::Union::AudioFrame(frame)) => {
                    if !self.handler.lc.read().unwrap().disable_audio.v {
                        self.audio_sender
                            .send(MediaData::AudioFrame(Box::new(frame)))
                            .ok();
                    }
                }
                Some(message::Union::FileAction(action)) => match action.union {
                    Some(file_action::Union::Send(_s)) => match _s.file_type.enum_value() {
                        #[cfg(target_os = "windows")]
                        Ok(file_transfer_send_request::FileType::Printer) => {
                            #[cfg(feature = "flutter")]
                            let action = LocalConfig::get_option(
                                config::keys::OPTION_PRINTER_INCOMING_JOB_ACTION,
                            );
                            #[cfg(not(feature = "flutter"))]
                            let action = "";
                            if action == "dismiss" {
                                // Just ignore the incoming print job.
                            } else {
                                let id = fs::get_next_job_id();
                                #[cfg(feature = "flutter")]
                                let allow_auto_print = LocalConfig::get_bool_option(
                                    config::keys::OPTION_PRINTER_ALLOW_AUTO_PRINT,
                                );
                                #[cfg(not(feature = "flutter"))]
                                let allow_auto_print = false;
                                if allow_auto_print {
                                    let printer_name = if action == "" {
                                        "".to_string()
                                    } else {
                                        LocalConfig::get_option(
                                            config::keys::OPTION_PRINTER_SELECTED_NAME,
                                        )
                                    };
                                    self.handler.printer_response(id, _s.path, printer_name);
                                } else {
                                    self.handler.printer_request(id, _s.path);
                                }
                            }
                        }
                        _ => {}
                    },
                    Some(file_action::Union::SendConfirm(c)) => {
                        if let Some(job) = fs::get_job(c.id, &mut self.read_jobs) {
                            job.confirm(&c).await;
                        }
                    }
                    _ => {}
                },
                Some(message::Union::MessageBox(msgbox)) => {
                    let mut link = msgbox.link;
                    if let Some(v) = config::HELPER_URL.get(&link as &str) {
                        link = v.to_string();
                    } else {
                        log::warn!("Message box ignore link {} for security", &link);
                        link = "".to_string();
                    }
                    self.handler
                        .msgbox(&msgbox.msgtype, &msgbox.title, &msgbox.text, &link);
                }
                Some(message::Union::VoiceCallRequest(request)) => {
                    if request.is_connect {
                        // TODO: maybe we will do a voice call from the peer in the future.
                    } else {
                        log::debug!("The remote has requested to close the voice call");
                        if let Some(sender) = self.stop_voice_call_sender.take() {
                            allow_err!(sender.send(()));
                            self.handler.on_voice_call_closed("");
                        }
                    }
                }
                Some(message::Union::VoiceCallResponse(response)) => {
                    let ts = std::mem::replace(&mut self.voice_call_request_timestamp, None);
                    if let Some(ts) = ts {
                        if response.req_timestamp != ts.get() {
                            log::debug!("Possible encountering a voice call attack.");
                        } else {
                            if response.accepted {
                                // The peer accepted the voice call.
                                self.handler.on_voice_call_started();
                                self.stop_voice_call_sender = self.start_voice_call();
                            } else {
                                // The peer refused the voice call.
                                self.handler.on_voice_call_closed("");
                            }
                        }
                    }
                }
                Some(message::Union::PeerInfo(pi)) => {
                    // 登录时 B 端显示器为空（如 RDP 会话切换）会使 handle_peer_info
                    // 进入等待分支，flutter 一直停在"正在连接"。B 端显示器恢复后
                    // 通过该同步消息补发 displays：此时用登录时保存的完整 peer_info
                    // 合并新 displays 补跑 handle_peer_info，完成连接建立。
                    let need_resume = !pi.displays.is_empty()
                        && self
                            .handler
                            .lc
                            .read()
                            .unwrap()
                            .peer_info
                            .as_ref()
                            .map_or(false, |p| p.displays.is_empty());
                    if need_resume {
                        let mut merged =
                            self.handler.lc.read().unwrap().peer_info.clone().unwrap();
                        merged.displays = pi.displays.clone();
                        if !pi.platform_additions.is_empty() {
                            merged.platform_additions = pi.platform_additions.clone();
                        }
                        log::info!(
                            "Peer displays recovered ({}), resuming deferred peer info",
                            merged.displays.len()
                        );
                        self.handler.handle_peer_info(merged);
                    } else {
                        self.handler.set_displays(&pi.displays);
                        self.handler.set_platform_additions(&pi.platform_additions);
                    }
                }
                Some(message::Union::ScreenshotResponse(response)) => {
                    crate::client::screenshot::set_screenshot(response.data);
                    self.handler
                        .handle_screenshot_resp(response.sid, response.msg);
                }
                Some(message::Union::TerminalResponse(response)) => {
                    use hbb_common::message_proto::terminal_response::Union;
                    if let Some(Union::Opened(opened)) = &response.union {
                        if opened.success && !opened.service_id.is_empty() {
                            let mut lc = self.handler.lc.write().unwrap();
                            let key = lc.get_key_terminal_service_id().to_owned();
                            lc.set_option(key, opened.service_id.clone());
                        }
                    }
                    self.handler.handle_terminal_response(response);
                }
                _ => {}
            }
        }
        true
    }

    fn set_peer_info(&mut self, pi: &PeerInfo) {
        self.peer_info.platform = pi.platform.clone();

        // Check features field for terminal support
        if let Some(features) = pi.features.as_ref() {
            self.peer_info.support_terminal = features.terminal;
        }

        if let Ok(platform_additions) =
            serde_json::from_str::<HashMap<String, serde_json::Value>>(&pi.platform_additions)
        {
            self.peer_info.is_installed = platform_additions
                .get("is_installed")
                .map(|v| v.as_bool())
                .flatten()
                .unwrap_or(false);
            self.peer_info.idd_impl = platform_additions
                .get("idd_impl")
                .map(|v| v.as_str())
                .flatten()
                .unwrap_or_default()
                .to_string();
            self.peer_info.support_view_camera = platform_additions
                .get("support_view_camera")
                .map(|v| v.as_bool())
                .flatten()
                .unwrap_or(false);
        }
    }

    async fn handle_back_notification(&mut self, notification: BackNotification) -> bool {
        match notification.union {
            Some(back_notification::Union::BlockInputState(state)) => {
                self.handle_back_msg_block_input(
                    state.enum_value_or(back_notification::BlockInputState::BlkStateUnknown),
                    notification.details,
                )
                .await;
            }
            Some(back_notification::Union::PrivacyModeState(state)) => {
                if !self
                    .handle_back_msg_privacy_mode(
                        state.enum_value_or(back_notification::PrivacyModeState::PrvStateUnknown),
                        notification.details,
                        notification.impl_key,
                    )
                    .await
                {
                    return false;
                }
            }
            _ => {}
        }
        true
    }

    #[inline(always)]
    fn update_block_input_state(&mut self, on: bool) {
        self.handler.update_block_input_state(on);
    }

    async fn handle_back_msg_block_input(
        &mut self,
        state: back_notification::BlockInputState,
        details: String,
    ) {
        match state {
            back_notification::BlockInputState::BlkOnSucceeded => {
                self.update_block_input_state(true);
            }
            back_notification::BlockInputState::BlkOnFailed => {
                self.handler.msgbox(
                    "custom-error",
                    "Block user input",
                    if details.is_empty() {
                        "Failed"
                    } else {
                        &details
                    },
                    "",
                );
                self.update_block_input_state(false);
            }
            back_notification::BlockInputState::BlkOffSucceeded => {
                self.update_block_input_state(false);
            }
            back_notification::BlockInputState::BlkOffFailed => {
                self.handler.msgbox(
                    "custom-error",
                    "Unblock user input",
                    if details.is_empty() {
                        "Failed"
                    } else {
                        &details
                    },
                    "",
                );
            }
            _ => {}
        }
    }

    #[inline(always)]
    fn update_privacy_mode(&mut self, impl_key: String, on: bool) {
        let mut config = self.handler.load_config();
        config.privacy_mode.v = on;
        if on {
            // For compatibility, version < 1.2.4, the default value is 'privacy_mode_impl_mag'.
            let impl_key = if impl_key.is_empty() {
                "privacy_mode_impl_mag".to_string()
            } else {
                impl_key
            };
            config
                .options
                .insert("privacy-mode-impl-key".to_string(), impl_key);
        }
        self.handler.save_config(config);

        self.handler.update_privacy_mode();
    }

    async fn handle_back_msg_privacy_mode(
        &mut self,
        state: back_notification::PrivacyModeState,
        details: String,
        impl_key: String,
    ) -> bool {
        match state {
            back_notification::PrivacyModeState::PrvOnByOther => {
                self.handler.msgbox(
                    "error",
                    "Connecting...",
                    "Someone turns on privacy mode, exit",
                    "",
                );
                // 他人已开隐私模式：本会话必须结束，自动重连只会与对方互相抢占
                self.no_reconnect = true;
                return false;
            }
            back_notification::PrivacyModeState::PrvNotSupported => {
                self.handler
                    .msgbox("custom-error", "Privacy mode", "Unsupported", "");
                self.update_privacy_mode(impl_key, false);
            }
            back_notification::PrivacyModeState::PrvOnSucceeded => {
                self.handler
                    .msgbox("custom-nocancel", "Privacy mode", "Enter privacy mode", "");
                self.update_privacy_mode(impl_key, true);
            }
            back_notification::PrivacyModeState::PrvOnFailedDenied => {
                self.handler
                    .msgbox("custom-error", "Privacy mode", "Peer denied", "");
                self.update_privacy_mode(impl_key, false);
            }
            back_notification::PrivacyModeState::PrvOnFailedPlugin => {
                self.handler
                    .msgbox("custom-error", "Privacy mode", "Please install plugins", "");
                self.update_privacy_mode(impl_key, false);
            }
            back_notification::PrivacyModeState::PrvOnFailed => {
                self.handler.msgbox(
                    "custom-error",
                    "Privacy mode",
                    if details.is_empty() {
                        "Failed"
                    } else {
                        &details
                    },
                    "",
                );
                self.update_privacy_mode(impl_key, false);
            }
            back_notification::PrivacyModeState::PrvOffSucceeded => {
                self.handler
                    .msgbox("custom-nocancel", "Privacy mode", "Exit privacy mode", "");
                self.update_privacy_mode(impl_key, false);
            }
            back_notification::PrivacyModeState::PrvOffByPeer => {
                self.handler
                    .msgbox("custom-error", "Privacy mode", "Peer exit", "");
                self.update_privacy_mode(impl_key, false);
            }
            back_notification::PrivacyModeState::PrvOffFailed => {
                self.handler.msgbox(
                    "custom-error",
                    "Privacy mode",
                    if details.is_empty() {
                        "Failed to turn off"
                    } else {
                        &details
                    },
                    "",
                );
            }
            back_notification::PrivacyModeState::PrvOffUnknown => {
                self.handler
                    .msgbox("custom-error", "Privacy mode", "Turned off", "");
                // log::error!("Privacy mode is turned off with unknown reason");
                self.update_privacy_mode(impl_key, false);
            }
            _ => {}
        }
        true
    }

    #[cfg(all(target_os = "windows", not(feature = "flutter")))]
    fn check_clipboard_file_context(&self) {
        let enabled = *self.handler.server_file_transfer_enabled.read().unwrap()
            && self.handler.lc.read().unwrap().enable_file_copy_paste.v;
        ContextSend::enable(enabled);
    }

    #[cfg(any(target_os = "windows", feature = "unix-file-copy-paste"))]
    async fn handle_cliprdr_msg(
        &mut self,
        clip: hbb_common::message_proto::Cliprdr,
        _peer: &mut Stream,
    ) {
        log::debug!("handling cliprdr msg from server peer");
        #[cfg(feature = "flutter")]
        if let Some(hbb_common::message_proto::cliprdr::Union::FormatList(_)) = &clip.union {
            if self.client_conn_id
                != clipboard::get_client_conn_id(&crate::flutter::get_cur_peer_id()).unwrap_or(0)
            {
                return;
            }
        }

        let Some(clip) = crate::clipboard_file::msg_2_clip(clip) else {
            log::warn!("failed to decode cliprdr msg from server peer");
            return;
        };

        let is_stopping_allowed = clip.is_beginning_message();
        let file_transfer_enabled = self.handler.is_file_clipboard_required();
        let stop = is_stopping_allowed && !file_transfer_enabled;
        log::debug!(
                "Process clipboard message from server peer, stop: {}, is_stopping_allowed: {}, file_transfer_enabled: {}",
                stop, is_stopping_allowed, file_transfer_enabled);
        if !stop {
            #[cfg(any(
                target_os = "windows",
                all(target_os = "macos", feature = "unix-file-copy-paste")
            ))]
            if let Err(e) = ContextSend::make_sure_enabled() {
                log::error!("failed to restart clipboard context: {}", e);
            };
            #[cfg(target_os = "windows")]
            {
                let _ = ContextSend::proc(|context| -> ResultType<()> {
                    context
                        .server_clip_file(self.client_conn_id, clip)
                        .map_err(|e| e.into())
                });
            }
            #[cfg(feature = "unix-file-copy-paste")]
            if crate::is_support_file_copy_paste_num(self.handler.lc.read().unwrap().version) {
                let mut out_msgs = vec![];

                #[cfg(target_os = "macos")]
                if clipboard::platform::unix::macos::should_handle_msg(&clip) {
                    if let Err(e) = ContextSend::proc(|context| -> ResultType<()> {
                        context
                            .server_clip_file(self.client_conn_id, clip)
                            .map_err(|e| e.into())
                    }) {
                        log::error!("failed to handle cliprdr msg: {}", e);
                    }
                } else {
                    out_msgs = unix_file_clip::serve_clip_messages(
                        ClipboardSide::Client,
                        clip,
                        self.client_conn_id,
                    );
                }

                #[cfg(not(target_os = "macos"))]
                {
                    out_msgs = unix_file_clip::serve_clip_messages(
                        ClipboardSide::Client,
                        clip,
                        self.client_conn_id,
                    );
                }

                for msg in out_msgs.into_iter() {
                    allow_err!(_peer.send(&msg).await);
                }
            }
        }
    }

    fn new_video_thread(&mut self, display: usize) {
        let video_queue = Arc::new(RwLock::new(ArrayQueue::new(client::VIDEO_QUEUE_SIZE)));
        let (video_sender, video_receiver) = std::sync::mpsc::channel::<MediaData>();
        let decode_fps = Arc::new(RwLock::new(None));
        let frame_count = Arc::new(RwLock::new(0));
        let discard_queue = Arc::new(RwLock::new(false));
        let video_thread = VideoThread {
            video_queue: video_queue.clone(),
            video_sender,
            decode_fps: decode_fps.clone(),
            frame_count: frame_count.clone(),
            fps_control: Default::default(),
            discard_queue: discard_queue.clone(),
        };
        let handler = self.handler.ui_handler.clone();
        crate::client::start_video_thread(
            self.handler.clone(),
            display,
            video_receiver,
            video_queue,
            decode_fps,
            self.chroma.clone(),
            discard_queue,
            move |display: usize,
                  data: &mut scrap::ImageRgb,
                  _texture: *mut c_void,
                  pixelbuffer: bool| {
                *frame_count.write().unwrap() += 1;
                if pixelbuffer {
                    handler.on_rgba(display, data);
                } else {
                    #[cfg(all(feature = "vram", feature = "flutter"))]
                    handler.on_texture(display, _texture);
                }
            },
        );
        self.video_threads.insert(display, video_thread);
        if self.video_threads.len() == 1 {
            let auto_record =
                LocalConfig::get_bool_option(config::keys::OPTION_ALLOW_AUTO_RECORD_OUTGOING);
            self.handler.lc.write().unwrap().record_state = auto_record;
            self.update_record_state();
        }
    }

    fn update_record_state(&mut self) {
        // state
        let permission = self.handler.lc.read().unwrap().record_permission;
        if !permission {
            self.handler.lc.write().unwrap().record_state = false;
        }
        let state = self.handler.lc.read().unwrap().record_state;
        let start = state && permission;
        if self.last_record_state == start {
            return;
        }
        self.last_record_state = start;
        log::info!("record screen start: {start}");
        // update local
        for (_, v) in self.video_threads.iter_mut() {
            v.video_sender.send(MediaData::RecordScreen(start)).ok();
        }
        self.handler.update_record_status(start);
        // update remote
        let mut misc = Misc::new();
        misc.set_client_record_status(start);
        let mut msg = Message::new();
        msg.set_misc(misc);
        self.sender.send(Data::Message(msg)).ok();
    }
}

struct RemoveJob {
    files: Vec<FileEntry>,
    path: String,
    sep: &'static str,
    is_remote: bool,
    no_confirm: bool,
    last_update_job_status: Instant,
}

impl RemoveJob {
    fn new(files: Vec<FileEntry>, path: String, sep: &'static str, is_remote: bool) -> Self {
        Self {
            files,
            path,
            sep,
            is_remote,
            no_confirm: false,
            last_update_job_status: Instant::now(),
        }
    }

    pub fn _gen_meta(&self) -> RemoveJobMeta {
        RemoveJobMeta {
            path: self.path.clone(),
            is_remote: self.is_remote,
            no_confirm: self.no_confirm,
        }
    }
}

#[derive(Debug, Default)]
struct FpsControl {
    refresh_times: usize,
    last_refresh_instant: Option<Instant>,
    idle_counter: usize,
    inactive_counter: usize,
}

struct VideoThread {
    video_queue: Arc<RwLock<ArrayQueue<VideoFrame>>>,
    video_sender: MediaSender,
    decode_fps: Arc<RwLock<Option<usize>>>,
    frame_count: Arc<RwLock<usize>>,
    discard_queue: Arc<RwLock<bool>>,
    fps_control: FpsControl,
}

impl Drop for VideoThread {
    fn drop(&mut self) {
        // since channels are buffered, messages sent before the disconnect will still be properly received.
        *self.discard_queue.write().unwrap() = true;
    }
}
