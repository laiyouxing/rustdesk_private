use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

#[cfg(not(any(target_os = "ios")))]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(not(any(target_os = "ios")))]
use crate::{ui_interface::get_builtin_option, Connection};
use hbb_common::{
    base64::Engine as _,
    config::{self, keys, Config, LocalConfig},
    log,
    tokio::{self, sync::broadcast, time::Instant},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const TIME_HEARTBEAT: Duration = Duration::from_secs(15);
const UPLOAD_SYSINFO_TIMEOUT: Duration = Duration::from_secs(120);
const UPLOAD_RETRY_ON_FAILURE: Duration = Duration::from_secs(15);
const TIME_CONN: Duration = Duration::from_secs(3);
const API_FAILURE_RECOVERY_THRESHOLD: u32 = 3;
const API_CACHE_RESET_INTERVAL: Duration = Duration::from_secs(60);
const API_HEALTH_STALE_AFTER: Duration = Duration::from_secs(120);

#[cfg(not(any(target_os = "ios")))]
lazy_static::lazy_static! {
    static ref SENDER : Mutex<broadcast::Sender<Vec<i32>>> = Mutex::new(start_hbbs_sync());
    static ref PRO: Arc<Mutex<bool>> = Default::default();
    static ref SYNC_HEALTH: Mutex<ApiHealth> = Mutex::new(ApiHealth::default());
}

#[cfg(not(any(target_os = "ios")))]
static API_SYNC_ACTIVE: AtomicBool = AtomicBool::new(false);

#[cfg(not(any(target_os = "ios")))]
#[derive(Default)]
struct ApiHealth {
    last_ok: Option<Instant>,
    last_failure: Option<Instant>,
    consecutive_failures: u32,
    last_cache_reset: Option<Instant>,
}

static SERVER_HOSTNAME: Mutex<String> = Mutex::new(String::new());

/// 服务端心跳响应回传的本机名称；空串表示尚未拿到，调用方回落本地名字。
pub fn server_hostname() -> String {
    SERVER_HOSTNAME
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default()
}

fn set_server_hostname(name: Option<&str>) {
    let name = name.unwrap_or("").trim().to_owned();
    if let Ok(mut g) = SERVER_HOSTNAME.lock() {
        if *g != name {
            log::info!("server hostname {:?} -> {:?}", *g, name);
            *g = name;
        }
    }
}

#[cfg(not(any(target_os = "ios")))]
pub fn start() {
    let _sender = SENDER.lock().unwrap();
}

#[cfg(not(target_os = "ios"))]
pub fn signal_receiver() -> broadcast::Receiver<Vec<i32>> {
    SENDER.lock().unwrap().subscribe()
}

#[cfg(not(any(target_os = "ios")))]
fn start_hbbs_sync() -> broadcast::Sender<Vec<i32>> {
    let (tx, _rx) = broadcast::channel::<Vec<i32>>(16);
    std::thread::spawn(move || start_hbbs_sync_async());
    return tx;
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StrategyOptions {
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub config_options: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub extra: HashMap<String, String>,
}

struct InfoUploaded {
    uploaded: bool,
    url: String,
    last_uploaded: Option<Instant>,
    id: String,
    username: Option<String>,
    last_hostname: String,
    last_failed: Option<Instant>,
}

impl Default for InfoUploaded {
    fn default() -> Self {
        Self {
            uploaded: false,
            url: "".to_owned(),
            last_uploaded: None,
            id: "".to_owned(),
            username: None,
            last_hostname: "".to_owned(),
            last_failed: None,
        }
    }
}

impl InfoUploaded {
    fn uploaded(url: String, id: String, username: String, hostname: String) -> Self {
        Self {
            uploaded: true,
            url,
            last_uploaded: None,
            id,
            username: Some(username),
            last_hostname: hostname,
            last_failed: None,
        }
    }
}

#[cfg(not(any(target_os = "ios")))]
#[tokio::main(flavor = "current_thread")]
async fn start_hbbs_sync_async() {
    let mut interval = crate::rustdesk_interval(tokio::time::interval_at(
        Instant::now() + TIME_CONN,
        TIME_CONN,
    ));
    let mut last_sent: Option<Instant> = None;
    let mut info_uploaded = InfoUploaded::default();
    let mut sysinfo_ver = "".to_owned();
    let mut last_heartbeat_url = String::new();
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let url = heartbeat_url();
                let stop_service =
                    config::option2bool("stop-service", &Config::get_option("stop-service"));
                API_SYNC_ACTIVE.store(!url.is_empty() && !stop_service, Ordering::Relaxed);
                if url != last_heartbeat_url {
                    // 切换服务器（含切回公共服务器或清空配置）时先清掉上一个服务器的
                    // hostname，避免旧名称残留到下一次心跳响应。
                    set_server_hostname(None);
                    last_heartbeat_url = url.clone();
                }
                let id = Config::get_id();
                if url.is_empty() {
                    *PRO.lock().unwrap() = false;
                    continue;
                }
                if stop_service {
                    continue;
                }
                let conns = Connection::alive_conns();
                if info_uploaded.uploaded && (url != info_uploaded.url || id != info_uploaded.id) {
                    info_uploaded.uploaded = false;
                    *PRO.lock().unwrap() = false;
                }
                // For Windows:
                // We can't skip uploading sysinfo when the username is empty, because the username may
                // always be empty before login. We also need to upload the other sysinfo info.
                //
                // https://github.com/rustdesk/rustdesk/discussions/8031
                // We still need to check the username after uploading sysinfo, because
                // 1. The username may be empty when logining in, and it can be fetched after a while.
                //    In this case, we need to upload sysinfo again.
                // 2. The username may be changed after uploading sysinfo, and we need to upload sysinfo again.
                //
                // The Windows session will switch to the last user session before the restart,
                // so it may be able to get the username before login.
                // But strangely, sometimes we can get the username before login,
                // we may not be able to get the username before login after the next restart.
                let mut v = crate::get_sysinfo();
                let sys_username = v["username"].as_str().unwrap_or_default().to_string();
                let device_name = Config::get_option(keys::OPTION_PRESET_DEVICE_NAME);
                let hostname_changed = !device_name.is_empty() && device_name != info_uploaded.last_hostname;
                // Though the username comparison is only necessary on Windows,
                // we still keep the comparison on other platforms for consistency.
                let normal_ready = info_uploaded
                    .last_uploaded
                    .map(|x| x.elapsed() >= UPLOAD_SYSINFO_TIMEOUT)
                    .unwrap_or(true);
                let failed_ready = info_uploaded
                    .last_failed
                    .map(|x| x.elapsed() >= UPLOAD_RETRY_ON_FAILURE)
                    .unwrap_or(true);
                // 失败后的重试必须等 UPLOAD_RETRY_ON_FAILURE，避免 API 长期断连时
                // 每 3s 的 tick 都重复发起会超时的 sysinfo 请求（进而拖住同步循环）。
                let upload_ready = normal_ready && failed_ready;
                let need_upload = (!info_uploaded.uploaded || info_uploaded.username.as_ref() != Some(&sys_username) || hostname_changed) && upload_ready;
                if need_upload {
                    v["version"] = json!(crate::VERSION);
                    v["id"] = json!(id);
                    v["uuid"] = json!(crate::encode64(hbb_common::get_uuid()));
                    let ab_name = Config::get_option(keys::OPTION_PRESET_ADDRESS_BOOK_NAME);
                    if !ab_name.is_empty() {
                        v[keys::OPTION_PRESET_ADDRESS_BOOK_NAME] = json!(ab_name);
                    }
                    let ab_tag = Config::get_option(keys::OPTION_PRESET_ADDRESS_BOOK_TAG);
                    if !ab_tag.is_empty() {
                        v[keys::OPTION_PRESET_ADDRESS_BOOK_TAG] = json!(ab_tag);
                    }
                    let ab_alias = Config::get_option(keys::OPTION_PRESET_ADDRESS_BOOK_ALIAS);
                    if !ab_alias.is_empty() {
                        v[keys::OPTION_PRESET_ADDRESS_BOOK_ALIAS] = json!(ab_alias);
                    }
                    let ab_password = Config::get_option(keys::OPTION_PRESET_ADDRESS_BOOK_PASSWORD);
                    if !ab_password.is_empty() {
                        v[keys::OPTION_PRESET_ADDRESS_BOOK_PASSWORD] = json!(ab_password);
                    }
                    let ab_note = Config::get_option(keys::OPTION_PRESET_ADDRESS_BOOK_NOTE);
                    if !ab_note.is_empty() {
                        v[keys::OPTION_PRESET_ADDRESS_BOOK_NOTE] = json!(ab_note);
                    }
                    let username = get_builtin_option(keys::OPTION_PRESET_USERNAME);
                    if !username.is_empty() {
                        v[keys::OPTION_PRESET_USERNAME] = json!(username);
                    }
                    let strategy_name = get_builtin_option(keys::OPTION_PRESET_STRATEGY_NAME);
                    if !strategy_name.is_empty() {
                        v[keys::OPTION_PRESET_STRATEGY_NAME] = json!(strategy_name);
                    }
                    let device_group_name = get_builtin_option(keys::OPTION_PRESET_DEVICE_GROUP_NAME);
                    if !device_group_name.is_empty() {
                        v[keys::OPTION_PRESET_DEVICE_GROUP_NAME] = json!(device_group_name);
                    }
                    let device_username = Config::get_option(keys::OPTION_PRESET_DEVICE_USERNAME);
                    if !device_username.is_empty() {
                        v["username"] = json!(device_username);
                    }
                    if !device_name.is_empty() {
                        v["hostname"] = json!(&device_name);
                    }
                    let note = Config::get_option(keys::OPTION_PRESET_NOTE);
                    if !note.is_empty() {
                        v[keys::OPTION_PRESET_NOTE] = json!(note);
                    }
                    let v = v.to_string();
                    let mut hash = "".to_owned();
                    if crate::is_public(&url) {
                        use sha2::{Digest, Sha256};
                        let mut hasher = Sha256::new();
                        hasher.update(url.as_bytes());
                        hasher.update(&v.as_bytes());
                        let res = hasher.finalize();
                        hash = hbb_common::base64::engine::general_purpose::STANDARD.encode(&res[..]);
                        let old_hash = config::Status::get("sysinfo_hash");
                        let ver = config::Status::get("sysinfo_ver"); // sysinfo_ver is the version of sysinfo on server's side
                        if hash == old_hash {
                            // When the api doesn't exist, Ok("") will be returned in test.
                        let samever = match crate::post_request(url.replace("heartbeat", "sysinfo_ver"), "".to_owned(), "").await {
                            Ok(x)  => {
                                mark_api_success();
                                sysinfo_ver = x.clone();
                                *PRO.lock().unwrap() = true;
                                x == ver
                            }
                            Err(_) => {
                                mark_api_failure();
                                false // to make sure Pro can be assigned in below post for old
                                        // hbbs pro not supporting sysinfo_ver, use false for ensuring
                            }
                            };
                            if samever {
                                info_uploaded = InfoUploaded::uploaded(url.clone(), id.clone(), sys_username, device_name.clone());
                                log::info!("sysinfo not changed, skip upload");
                                continue;
                            }
                        }
                    }
                    match crate::post_request(url.replace("heartbeat", "sysinfo"), v, "").await {
                        Ok(x)  => {
                            mark_api_success();
                            if x == "SYSINFO_UPDATED" {
                                info_uploaded = InfoUploaded::uploaded(url.clone(), id.clone(), sys_username, device_name.clone());
                                log::info!("sysinfo updated");
                                if !hash.is_empty() {
                                    config::Status::set("sysinfo_hash", hash);
                                    config::Status::set("sysinfo_ver", sysinfo_ver.clone());
                                }
                                *PRO.lock().unwrap() = true;
                                info_uploaded.last_failed = None;
                            } else if x == "ID_NOT_FOUND" {
                                info_uploaded.last_uploaded = None; // next heartbeat will upload sysinfo again
                            } else {
                                info_uploaded.last_failed = Some(Instant::now());
                            }
                        }
                        Err(_) => {
                            mark_api_failure();
                            info_uploaded.last_failed = Some(Instant::now());
                        }
                    }
                }
                let (consecutive_failures, last_failure) = api_health_snapshot();
                let retry_delay =
                    heartbeat_retry_delay(consecutive_failures, conns.is_empty());
                let last_attempt = if consecutive_failures > 0 {
                    last_failure
                } else {
                    last_sent
                };
                if last_attempt
                    .map(|x| x.elapsed() < retry_delay)
                    .unwrap_or(false)
                {
                    continue;
                }
                last_sent = Some(Instant::now());
                let mut v = Value::default();
                v["id"] = json!(id);
                v["uuid"] = json!(crate::encode64(hbb_common::get_uuid()));
                v["ver"] = json!(hbb_common::get_version_number(crate::VERSION));
                if !conns.is_empty() {
                    v["conns"] = json!(conns);
                }
                let modified_at = LocalConfig::get_option("strategy_timestamp").parse::<i64>().unwrap_or(0);
                v["modified_at"] = json!(modified_at);
                if let Ok(s) = crate::post_request(url.clone(), v.to_string(), "").await {
                    mark_api_success();
                    // api-server 连接成功（含掉线重连后恢复）：顺带刷新打洞地址
                    // 上报——事件触发式，内部有 30s 节流，不会每次心跳都打 API。
                    // 控制端连接时带 target 的上报不走节流，不受影响。
                    tokio::spawn(crate::common::punch_report_own_addrs());
                    if let Ok(mut rsp) = serde_json::from_str::<HashMap::<&str, Value>>(&s) {
                        let hostname = rsp
                            .remove("hostname")
                            .and_then(|v| v.as_str().map(|s| s.to_owned()));
                        set_server_hostname(hostname.as_deref());
                        if rsp.remove("sysinfo").is_some() {
                            info_uploaded.uploaded = false;
                            config::Status::set("sysinfo_hash", "".to_owned());
                            log::info!("sysinfo required to forcely update");
                        }
                        if let Some(conns)  = rsp.remove("disconnect") {
                                if let Ok(conns) = serde_json::from_value::<Vec<i32>>(conns) {
                                    SENDER.lock().unwrap().send(conns).ok();
                                }
                        }
                        if let Some(rsp_modified_at) = rsp.remove("modified_at") {
                            if let Ok(rsp_modified_at) = serde_json::from_value::<i64>(rsp_modified_at) {
                                if rsp_modified_at != modified_at {
                                    LocalConfig::set_option("strategy_timestamp".to_string(), rsp_modified_at.to_string());
                                }
                            }
                        }
                        if let Some(strategy) = rsp.remove("strategy") {
                            if let Ok(strategy) = serde_json::from_value::<StrategyOptions>(strategy) {
                                log::info!("strategy updated");
                                handle_config_options(strategy.config_options);
                            }
                        }
                    }
                } else {
                    mark_api_failure();
                }
            }
        }
    }
}

fn heartbeat_url() -> String {
    let url = crate::common::get_api_server(
        Config::get_option("api-server"),
        Config::get_option("custom-rendezvous-server"),
    );
    if url.is_empty() || crate::is_public(&url) {
        return "".to_owned();
    }
    format!("{}/api/heartbeat", url)
}

fn handle_config_options(config_options: HashMap<String, String>) {
    let mut options = Config::get_options();
    let default_settings = config::DEFAULT_SETTINGS.read().unwrap().clone();
    config_options
        .iter()
        .map(|(k, v)| {
            // Priority: user config > default advanced options.
            // Only when default advanced options are also empty, remove user option (fallback to built-in default);
            // otherwise insert an empty value so user config remains present.
            if v.is_empty() && default_settings.get(k).map_or("", |v| v).is_empty() {
                options.remove(k);
            } else {
                options.insert(k.to_string(), v.to_string());
            }
        })
        .count();
    Config::set_options(options);
}

#[allow(unused)]
#[cfg(not(any(target_os = "ios")))]
pub fn is_pro() -> bool {
    PRO.lock().unwrap().clone()
}

#[cfg(not(any(target_os = "ios")))]
fn mark_api_success() {
    let previous_failures = if let Ok(mut health) = SYNC_HEALTH.lock() {
        let previous = health.consecutive_failures;
        health.last_ok = Some(Instant::now());
        health.last_failure = None;
        health.consecutive_failures = 0;
        health.last_cache_reset = None;
        previous
    } else {
        0
    };
    if previous_failures >= API_FAILURE_RECOVERY_THRESHOLD {
        log::info!(
            "API sync recovered after {} consecutive failures",
            previous_failures
        );
    }
}

#[cfg(not(any(target_os = "ios")))]
fn mark_api_failure() {
    let (failures, should_reset) = if let Ok(mut health) = SYNC_HEALTH.lock() {
        let now = Instant::now();
        health.last_failure = Some(now);
        health.consecutive_failures = health.consecutive_failures.saturating_add(1);
        let should_reset = health.consecutive_failures >= API_FAILURE_RECOVERY_THRESHOLD
            && health
                .last_cache_reset
                .map(|t| t.elapsed() >= API_CACHE_RESET_INTERVAL)
                .unwrap_or(true);
        if should_reset {
            health.last_cache_reset = Some(now);
        }
        (health.consecutive_failures, should_reset)
    } else {
        (0, false)
    };
    if should_reset {
        hbb_common::tls::reset_tls_cache();
        crate::hbbs_http::http_client::reset_async_client_cache();
        log::warn!(
            "API sync failed {} consecutive times, reset TLS and HTTP client caches to retry",
            failures
        );
    }
}

#[cfg(not(any(target_os = "ios")))]
fn api_health_snapshot() -> (u32, Option<Instant>) {
    if let Ok(health) = SYNC_HEALTH.lock() {
        (health.consecutive_failures, health.last_failure)
    } else {
        (0, None)
    }
}

/// 供 API guard 判断是否需要对长期断连执行兜底。
///
/// 保持 `PRO` 原本的语义不变（仍供 `hide_cm`、CM 错误上报等使用），
/// 这里单独跟踪 API 同步健康状态：仅在已配置自定义 API 且服务未停止时
/// 才认为需要恢复；PRO 未就绪，或连续失败达到阈值/心跳过期都需要恢复。
#[cfg(not(any(target_os = "ios")))]
pub fn api_recovery_needed() -> bool {
    if !API_SYNC_ACTIVE.load(Ordering::Relaxed) {
        return false;
    }
    if !is_pro() {
        return true;
    }
    let healthy = if let Ok(health) = SYNC_HEALTH.lock() {
        let recently_ok = health
            .last_ok
            .map(|t| t.elapsed() <= API_HEALTH_STALE_AFTER)
            .unwrap_or(false);
        recently_ok && health.consecutive_failures < API_FAILURE_RECOVERY_THRESHOLD
    } else {
        false
    };
    !healthy
}

#[cfg(not(any(target_os = "ios")))]
fn heartbeat_retry_delay(consecutive_failures: u32, conns_empty: bool) -> Duration {
    let base = if conns_empty {
        TIME_HEARTBEAT
    } else {
        TIME_CONN
    };
    if consecutive_failures == 0 {
        return base;
    }
    let mut delay = TIME_CONN;
    let mut remaining = consecutive_failures.saturating_sub(1);
    while remaining > 0 && delay < TIME_HEARTBEAT {
        delay = delay * 2;
        remaining -= 1;
    }
    if conns_empty {
        TIME_HEARTBEAT
    } else {
        delay.min(TIME_HEARTBEAT)
    }
}

#[cfg(all(test, not(any(target_os = "ios"))))]
mod tests {
    use super::*;

    #[test]
    fn test_heartbeat_retry_delay() {
        assert_eq!(heartbeat_retry_delay(0, false), TIME_CONN);
        assert_eq!(heartbeat_retry_delay(0, true), TIME_HEARTBEAT);
        assert_eq!(heartbeat_retry_delay(1, false), TIME_CONN);
        assert_eq!(heartbeat_retry_delay(2, false), TIME_CONN * 2);
        assert_eq!(heartbeat_retry_delay(3, false), TIME_CONN * 4);
        assert_eq!(heartbeat_retry_delay(4, false), TIME_HEARTBEAT);
        assert_eq!(heartbeat_retry_delay(2, true), TIME_HEARTBEAT);
    }
}
