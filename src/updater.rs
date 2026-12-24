// All update logic is disabled for custom builds.
#![allow(dead_code)]

use crate::{common::do_check_software_update, hbbs_http::{create_http_client_with_url, create_http_client}};
use hbb_common::{bail, config, log, tls::TlsType, ResultType};
use std::{
    io::Write,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{channel, Receiver, Sender},
        Mutex,
    },
    time::{Duration, Instant},
};

enum UpdateMsg {
    CheckUpdate,
    Exit,
}

lazy_static::lazy_static! {
    static ref TX_MSG : Mutex<Sender<UpdateMsg>> = Mutex::new(start_auto_update_check());
}

static CONTROLLING_SESSION_COUNT: AtomicUsize = AtomicUsize::new(0);

const DUR_ONE_DAY: Duration = Duration::from_secs(60 * 60 * 24);

pub fn update_controlling_session_count(count: usize) {
    CONTROLLING_SESSION_COUNT.store(count, Ordering::SeqCst);
}

#[allow(dead_code)]
pub fn start_auto_update() {
    let _sender = TX_MSG.lock().unwrap();
}

#[allow(dead_code)]
pub fn manually_check_update() -> ResultType<()> {
    let sender = TX_MSG.lock().unwrap();
    sender.send(UpdateMsg::CheckUpdate)?;
    Ok(())
}

#[allow(dead_code)]
pub fn stop_auto_update() {
    let sender = TX_MSG.lock().unwrap();
    sender.send(UpdateMsg::Exit).unwrap_or_default();
}

#[inline]
fn has_no_active_conns() -> bool {
    let conns = crate::Connection::alive_conns();
    conns.is_empty() && has_no_controlling_conns()
}

#[cfg(any(not(target_os = "windows"), feature = "flutter"))]
fn has_no_controlling_conns() -> bool {
    CONTROLLING_SESSION_COUNT.load(Ordering::SeqCst) == 0
}

#[cfg(not(any(not(target_os = "windows"), feature = "flutter")))]
fn has_no_controlling_conns() -> bool {
    let app_exe = format!("{}.exe", crate::get_app_name().to_lowercase());
    for arg in [
        "--connect",
        "--play",
        "--file-transfer",
        "--view-camera",
        "--port-forward",
        "--rdp",
    ] {
        if !crate::platform::get_pids_of_process_with_first_arg(&app_exe, arg).is_empty() {
            return false;
        }
    }
    true
}

fn start_auto_update_check() -> Sender<UpdateMsg> {
    let (tx, _rx) = channel();
    // Disabled: no auto update for custom builds
    tx
}

fn start_auto_update_check_(rx_msg: Receiver<UpdateMsg>) {
    std::thread::sleep(Duration::from_secs(30));
    if let Err(e) = check_update(false) {
        log::error!("Error checking for updates: {}", e);
    }

    const MIN_INTERVAL: Duration = Duration::from_secs(60 * 10);
    const RETRY_INTERVAL: Duration = Duration::from_secs(60 * 30);
    let mut last_check_time = Instant::now();
    let mut check_interval = DUR_ONE_DAY;
    loop {
        let recv_res = rx_msg.recv_timeout(check_interval);
        match &recv_res {
            Ok(UpdateMsg::CheckUpdate) | Err(_) => {
                if last_check_time.elapsed() < MIN_INTERVAL {
                    // log::debug!("Update check skipped due to minimum interval.");
                    continue;
                }
                // Don't check update if there are alive connections.
                if !has_no_active_conns() {
                    check_interval = RETRY_INTERVAL;
                    continue;
                }
                if let Err(e) = check_update(matches!(recv_res, Ok(UpdateMsg::CheckUpdate))) {
                    log::error!("Error checking for updates: {}", e);
                    check_interval = RETRY_INTERVAL;
                } else {
                    last_check_time = Instant::now();
                    check_interval = DUR_ONE_DAY;
                }
            }
            Ok(UpdateMsg::Exit) => break,
        }
    }
}

fn check_update(manually: bool) -> ResultType<()> {
    // 自定义客户端（api-server 下发）的下载/安装统一由
    // `common::check_software_update` → `try_silent_update` 负责：那条链路带
    // 跨进程互斥锁、失败退避，并且优先让服务进程（SYSTEM）静默安装，不弹 UAC。
    //
    // 旧链路若在自定义客户端上再跑一遍，会**重复下载同一个安装包并直接执行**，
    // 与服务/UI 的安装互相踩（装坏、来回覆盖），也是 360 等安全软件反复拦截
    // "下载并执行安装包"的主要原因。这里只保留给非 flutter 的旧版构建。
    #[cfg(feature = "flutter")]
    if crate::is_custom_client() {
        log::debug!(
            "custom client: update install is handled by common::try_silent_update, skip legacy updater"
        );
        return Ok(());
    }
    #[cfg(target_os = "windows")]
    let update_msi = crate::platform::is_msi_installed()? && !crate::is_custom_client();
    if !(manually || config::Config::get_bool_option(config::keys::OPTION_ALLOW_AUTO_UPDATE)) {
        return Ok(());
    }
    if do_check_software_update().is_err() {
        // ignore
        // check_software_update is handled in common.rs for custom builds
    }

    let update_url = crate::common::SOFTWARE_UPDATE_URL.lock().unwrap().clone();
    if update_url.is_empty() {
        log::debug!("No update available.");
    } else {
        let version = crate::common::SOFTWARE_UPDATE_VERSION
            .lock()
            .unwrap()
            .clone();
        let download_url = if crate::is_custom_client()
            || !update_url.contains("releases/tag")
        {
            // Custom build or non-GitHub URL: use the download URL as-is
            update_url.clone()
        } else {
            // Original GitHub release flow: construct download URL
            let dl_url = update_url.replace("tag", "download");
            let ver = dl_url.split('/').last().unwrap_or_default();
            #[cfg(target_os = "windows")]
            let dl_url = if cfg!(feature = "flutter") {
                format!(
                    "{}/rustdesk-{}-x86_64.{}",
                    dl_url,
                    ver,
                    if update_msi { "msi" } else { "exe" }
                )
            } else {
                format!("{}/rustdesk-{}-x86-sciter.exe", dl_url, ver)
            };
            dl_url
        };
        log::debug!("New version available: {}", &version);
        // For custom builds, always accept invalid certs to support self-signed HTTPS
        let client = if crate::is_custom_client() {
            create_http_client(TlsType::Rustls, true)
        } else {
            create_http_client_with_url(&download_url)
        };
        let Some(file_path) = get_download_file_from_url(&download_url) else {
            bail!("Failed to get the file path from the URL: {}", download_url);
        };
        // 每次更新下载前清理历史下载残留（保留本次文件名对应的缓存文件），
        // 避免 temp 目录长期堆积未使用的更新安装包。
        cleanup_old_update_files(Some(&file_path));
        let mut is_file_exists = false;
        if file_path.exists() {
            // Check if the file size is the same as the server file size
            // If the file size is the same, we don't need to download it again.
            let file_size = std::fs::metadata(&file_path)?.len();
            let response = client.head(&download_url).send()?;
            if !response.status().is_success() {
                bail!("Failed to get the file size: {}", response.status());
            }
            let total_size = response
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|ct_len| ct_len.to_str().ok())
                .and_then(|ct_len| ct_len.parse::<u64>().ok());
            let Some(total_size) = total_size else {
                bail!("Failed to get content length");
            };
            if file_size == total_size {
                is_file_exists = true;
            } else {
                std::fs::remove_file(&file_path)?;
            }
        }
        if !is_file_exists {
            let response = client.get(&download_url).send()?;
            if !response.status().is_success() {
                bail!(
                    "Failed to download the new version file: {}",
                    response.status()
                );
            }
            let file_data = response.bytes()?;
            let mut file = std::fs::File::create(&file_path)?;
            file.write_all(&file_data)?;
        }
        // We have checked if the `conns` is empty before, but we need to check again.
        // No need to care about the downloaded file here, because it's rare case that the `conns` are empty
        // before the download, but not empty after the download.
        if has_no_active_conns() {
            #[cfg(target_os = "windows")]
            update_new_version(update_msi, &version, &file_path);
        }
    }
    Ok(())
}

#[cfg(target_os = "windows")]
fn update_new_version(update_msi: bool, version: &str, file_path: &PathBuf) {
    log::debug!(
        "New version is downloaded, update begin, update msi: {update_msi}, version: {version}, file: {:?}",
        file_path.to_str()
    );
    if let Some(p) = file_path.to_str() {
        if let Some(session_id) = crate::platform::get_current_process_session_id() {
            // 以下载文件扩展名为准：.msi 走 msiexec 静默安装；否则走 exe 更新流程。
            // 这样自定义客户端也能正确识别 api 推送的 msi 版本（原先 update_msi 对自定义客户端恒为 false）。
            if update_msi || p.to_lowercase().ends_with(".msi") {
                match crate::platform::update_me_msi(p, true) {
                    Ok(_) => {
                        log::debug!("New version \"{}\" updated.", version);
                        // 安装完成后删除下载的 msi 安装包
                        std::fs::remove_file(&file_path).ok();
                    }
                    Err(e) => {
                        log::error!(
                            "Failed to install the new msi version  \"{}\": {}",
                            version,
                            e
                        );
                        std::fs::remove_file(&file_path).ok();
                    }
                }
            } else {
                let custom_client_staging_dir = if crate::is_custom_client() {
                    let custom_client_staging_dir =
                        crate::platform::get_custom_client_staging_dir();
                    if let Err(e) = crate::platform::handle_custom_client_staging_dir_before_update(
                        &custom_client_staging_dir,
                    ) {
                        log::error!(
                            "Failed to handle custom client staging dir before update: {}",
                            e
                        );
                        std::fs::remove_file(&file_path).ok();
                        return;
                    }
                    Some(custom_client_staging_dir)
                } else {
                    // Clean up any residual staging directory from previous custom client
                    let staging_dir = crate::platform::get_custom_client_staging_dir();
                    hbb_common::allow_err!(crate::platform::remove_custom_client_staging_dir(
                        &staging_dir
                    ));
                    None
                };
                let update_launched = match crate::platform::launch_privileged_process(
                    session_id,
                    &format!("{} --update", p),
                ) {
                    Ok(h) => {
                        if h.is_null() {
                            log::error!("Failed to update to the new version: {}", version);
                            false
                        } else {
                            log::debug!("New version \"{}\" is launched.", version);
                            true
                        }
                    }
                    Err(e) => {
                        log::error!("Failed to run the new version: {}", e);
                        false
                    }
                };
                if !update_launched {
                    if let Some(dir) = custom_client_staging_dir {
                        hbb_common::allow_err!(crate::platform::remove_custom_client_staging_dir(
                            &dir
                        ));
                    }
                    std::fs::remove_file(&file_path).ok();
                }
            }
        } else {
            log::error!(
                "Failed to get the current process session id, Error {}",
                std::io::Error::last_os_error()
            );
            std::fs::remove_file(&file_path).ok();
        }
    } else {
        // unreachable!()
        log::error!(
            "Failed to convert the file path to string: {}",
            file_path.display()
        );
    }
}

pub fn get_download_file_name(url: &str) -> Option<String> {
    let filename = url
        .split(|c| c == '?' || c == '#')
        .next()?
        .split('/')
        .filter(|s| !s.is_empty())
        .last()?;
    // 统一以 `{app_name}_update_` 前缀命名，更新完成后可精确清理 temp 目录中的下载残留，
    // 不会误删其他文件。
    let prefix = format!("{}_update_", crate::get_app_name().to_lowercase());
    if !filename.contains('.') {
        // Fallback: use a generic name when the URL has no recognizable filename.
        // Android needs the .apk suffix so the package installer recognizes it.
        #[cfg(target_os = "android")]
        let fallback = "rustdesk_update.apk";
        #[cfg(not(target_os = "android"))]
        let fallback = "rustdesk_update.exe";
        Some(format!("{}{}", prefix, fallback))
    } else {
        Some(format!("{}{}", prefix, filename))
    }
}

pub fn get_download_file_from_url(url: &str) -> Option<PathBuf> {
    Some(std::env::temp_dir().join(get_download_file_name(url)?))
}

/// 清理 temp 目录中本程序的历史更新下载残留文件。
/// 文件名统一以 `{app_name}_update_` 前缀命名，不会误删其他文件。
/// `keep` 非空时保留该文件（本次下载复用的缓存文件）。
pub fn cleanup_old_update_files(keep: Option<&std::path::Path>) {
    cleanup_old_update_files_in(&std::env::temp_dir(), keep);
}

/// 清理指定目录中本程序的历史更新下载残留文件。
pub fn cleanup_old_update_files_in(dir: &std::path::Path, keep: Option<&std::path::Path>) {
    let prefix = format!("{}_update_", crate::get_app_name().to_lowercase());
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if keep.map(|k| path == k).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if name.to_lowercase().starts_with(&prefix) {
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    match std::fs::remove_file(&path) {
                        Ok(_) => log::info!("Cleaned up old update file: {:?}", path),
                        Err(e) => log::debug!("Skip cleaning update file {:?}: {}", path, e),
                    }
                }
            }
        }
    }
}
