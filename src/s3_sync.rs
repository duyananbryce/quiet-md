//! S3-compatible cross-device sync controller and Settings UI (Cloudflare R2 / NAS MinIO).

use crate::app::Workspace;
use crate::input::TextField;
use crate::settings::{button, desc, group, row, switch, tr};
use crate::theme::{self, Theme};
use fdl_core::remote::engine::{sync, First, Options};
use fdl_core::remote::{S3Config, SafeFolder, SmartMerger};
use gpui::*;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct S3SyncSettings {
    pub enabled: bool,
    pub config: S3Config,
    /// Background pull interval in seconds.
    pub interval_secs: u64,
}

impl Default for S3SyncSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            config: S3Config::default(),
            interval_secs: 60,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SyncState {
    #[default]
    Idle,
    Syncing,
    Testing,
    Synced { at: u64, summary: String },
    Error(String),
}

pub struct S3SyncController {
    pub settings: S3SyncSettings,
    pub state: SyncState,
    pub endpoint: Entity<TextField>,
    pub bucket: Entity<TextField>,
    pub region: Entity<TextField>,
    pub prefix: Entity<TextField>,
    pub access_key: Entity<TextField>,
    pub secret_key: Entity<TextField>,
    pub debounce_task: Option<Task<()>>,
    pub in_flight: bool,
}

fn config_path() -> PathBuf {
    crate::store::Store::settings_dir().join("s3_sync.json")
}

pub fn load_settings() -> S3SyncSettings {
    fdl_core::vfs::read(config_path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

pub fn save_settings(s: &S3SyncSettings) -> anyhow::Result<()> {
    use std::io::Write;
    let dir = crate::store::Store::settings_dir();
    fdl_core::vfs::create_dir_all(&dir)?;
    let tmp = dir.join("s3_sync.json.tmp");
    let bytes = serde_json::to_vec_pretty(s)?;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(&tmp)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    fdl_core::vfs::rename(tmp, config_path())?;
    Ok(())
}

fn unix_now() -> u64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn make_field(placeholder: &'static str, initial: &str, mono: bool, cx: &mut Context<Workspace>) -> Entity<TextField> {
    let val = initial.to_string();
    cx.new(move |cx| {
        let mut f = TextField::new(placeholder, cx);
        f.placeholder_color = Theme::text_disabled();
        f.mono = mono;
        if !val.is_empty() {
            f.set_text(&val, cx);
        }
        f
    })
}

impl S3SyncController {
    pub fn new(cx: &mut Context<Workspace>) -> Self {
        let settings = load_settings();
        let c = &settings.config;
        Self {
            endpoint: make_field("https://<id>.r2.cloudflarestorage.com 或 http://nas:9000", &c.endpoint, true, cx),
            bucket: make_field("quiet-md", &c.bucket, true, cx),
            region: make_field("auto / us-east-1", &c.region, true, cx),
            prefix: make_field("quiet-md", &c.prefix, true, cx),
            access_key: make_field("Access Key ID", &c.access_key_id, true, cx),
            secret_key: make_field("Secret Access Key", &c.secret_access_key, true, cx),
            settings,
            state: SyncState::Idle,
            debounce_task: None,
            in_flight: false,
        }
    }

    pub fn any_focused(&self, window: &Window, cx: &App) -> bool {
        self.endpoint.read(cx).is_focused(window)
            || self.bucket.read(cx).is_focused(window)
            || self.region.read(cx).is_focused(window)
            || self.prefix.read(cx).is_focused(window)
            || self.access_key.read(cx).is_focused(window)
            || self.secret_key.read(cx).is_focused(window)
    }

    pub fn read_settings(&self, cx: &App) -> S3SyncSettings {
        let mut s = self.settings.clone();
        s.config.endpoint = self.endpoint.read(cx).text.trim().to_string();
        s.config.bucket = self.bucket.read(cx).text.trim().to_string();
        s.config.region = self.region.read(cx).text.trim().to_string();
        s.config.prefix = self.prefix.read(cx).text.trim().to_string();
        s.config.access_key_id = self.access_key.read(cx).text.trim().to_string();
        s.config.secret_access_key = self.secret_key.read(cx).text.trim().to_string();
        s
    }

    pub fn save_from_fields(&mut self, cx: &App) -> anyhow::Result<S3SyncSettings> {
        let s = self.read_settings(cx);
        save_settings(&s)?;
        self.settings = s.clone();
        Ok(s)
    }
}

#[derive(Clone, Debug, Default)]
struct SyncReport {
    uploaded: usize,
    downloaded: usize,
    merged: usize,
    conflicts: usize,
}

#[cfg(not(any(target_family = "wasm", target_os = "ios")))]
fn run_s3_sync_blocking(folders: Vec<(String, PathBuf)>, cfg: S3SyncSettings) -> Result<SyncReport, String> {
    use fdl_core::remote::{CurlHttp, S3Remote};

    cfg.config.validate().map_err(|e| e.to_string())?;
    let allow_http = cfg.config.endpoint.trim().starts_with("http://");
    let http = CurlHttp::default().allow_http(allow_http);
    let remote = S3Remote::new(cfg.config.clone(), http);
    let device = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "Mac".to_string());
    let state_base = crate::store::Store::settings_dir().join("s3-sync");

    let mut report = SyncReport::default();
    for (key, root) in folders {
        let state_dir = state_base.join(&key);
        let mut st = fdl_core::remote::engine::State::load(&state_dir).map_err(|e| e.to_string())?;
        if st.branch.is_empty() {
            st.branch = key.clone();
            st.save(&state_dir).map_err(|e| e.to_string())?;
        }
        let now = unix_now();
        let dev = device.clone();
        let cc = move |p: &str| {
            let (dir_part, file) = match p.rsplit_once('/') {
                Some((d, f)) => (Some(d), f),
                None => (None, p),
            };
            let (stem, ext) = match file.rsplit_once('.') {
                Some((s, e)) => (s, e),
                None => (file, ""),
            };
            let name = fdl_core::merge_file::conflict_copy_name(stem, ext, &dev, now, false);
            match dir_part {
                Some(d) => format!("{d}/{name}"),
                None => name,
            }
        };
        let dev_msg = device.clone();
        let msg = move |paths: &[String]| {
            let titles = fdl_core::remote::engine::titles(paths);
            if titles.is_empty() {
                format!("sync ({dev_msg})")
            } else {
                format!("{} ({dev_msg})", titles.join("、"))
            }
        };
        let mut opts = Options::new(&cc, &msg);
        opts.first = First::Merge;
        opts.merger = &SmartMerger;

        let out = sync(&SafeFolder::new(root), &remote, &state_dir, &opts).map_err(|e| e.to_string())?;
        report.uploaded += out.uploaded.len();
        report.downloaded += out.downloaded.len();
        report.merged += out.merged.len();
        report.conflicts += out.conflicts.len();
    }
    Ok(report)
}

#[cfg(any(target_family = "wasm", target_os = "ios"))]
fn run_s3_sync_blocking(_: Vec<(String, PathBuf)>, _: S3SyncSettings) -> Result<SyncReport, String> {
    Err("S3 sync is not supported on this platform".to_string())
}

#[cfg(not(any(target_family = "wasm", target_os = "ios")))]
fn run_s3_test_blocking(cfg: S3SyncSettings) -> Result<(), String> {
    use fdl_core::remote::{CurlHttp, S3Remote};

    cfg.config.validate().map_err(|e| e.to_string())?;
    let allow_http = cfg.config.endpoint.trim().starts_with("http://");
    let http = CurlHttp::default().allow_http(allow_http);
    let remote = S3Remote::new(cfg.config, http);
    remote.test_connection().map_err(|e| e.to_string())
}

#[cfg(any(target_family = "wasm", target_os = "ios"))]
fn run_s3_test_blocking(_: S3SyncSettings) -> Result<(), String> {
    Err("S3 sync is not supported on this platform".to_string())
}

impl Workspace {
    pub(crate) fn start_s3_sync_loop(&mut self, cx: &mut Context<Self>) {
        cx.spawn(async |this, cx| loop {
            let secs = this
                .read_with(cx, |w, _| w.s3_sync.settings.interval_secs.max(15))
                .unwrap_or(60);
            cx.background_executor()
                .timer(std::time::Duration::from_secs(secs))
                .await;
            let ok = this.update(cx, |w, cx| {
                if w.s3_sync.settings.enabled && !w.s3_sync.in_flight {
                    w.trigger_s3_sync(false, cx);
                }
            });
            if ok.is_err() {
                break;
            }
        })
        .detach();
    }

    pub(crate) fn schedule_s3_sync(&mut self, cx: &mut Context<Self>) {
        if !self.s3_sync.settings.enabled {
            return;
        }
        self.s3_sync.debounce_task = Some(cx.spawn(async |this, cx| {
            cx.background_executor()
                .timer(std::time::Duration::from_secs(3))
                .await;
            let _ = this.update(cx, |w, cx| {
                if w.s3_sync.settings.enabled && !w.s3_sync.in_flight {
                    w.trigger_s3_sync(false, cx);
                }
            });
        }));
    }

    pub(crate) fn test_s3_connection(&mut self, cx: &mut Context<Self>) {
        if self.s3_sync.in_flight {
            return;
        }
        let cfg = match self.s3_sync.save_from_fields(cx) {
            Ok(c) => c,
            Err(e) => {
                self.s3_sync.state = SyncState::Error(e.to_string());
                cx.notify();
                return;
            }
        };
        self.s3_sync.in_flight = true;
        self.s3_sync.state = SyncState::Testing;
        cx.notify();
        cx.spawn(async move |this, cx| {
            let res = cx
                .background_executor()
                .spawn(async move { run_s3_test_blocking(cfg) })
                .await;
            let _ = this.update(cx, |w, cx| {
                w.s3_sync.in_flight = false;
                match res {
                    Ok(()) => {
                        w.s3_sync.state = SyncState::Idle;
                        w.show_toast(tr("S3 连接测试成功", "S3 connection succeeded"), cx);
                    }
                    Err(e) => {
                        w.s3_sync.state = SyncState::Error(e.clone());
                        w.show_toast(&format!("S3: {e}"), cx);
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    pub(crate) fn trigger_s3_sync(&mut self, manual: bool, cx: &mut Context<Self>) {
        if self.s3_sync.in_flight {
            return;
        }
        let cfg = if manual {
            match self.s3_sync.save_from_fields(cx) {
                Ok(c) => c,
                Err(e) => {
                    self.s3_sync.state = SyncState::Error(e.to_string());
                    cx.notify();
                    return;
                }
            }
        } else {
            self.s3_sync.settings.clone()
        };
        let folders: Vec<(String, PathBuf)> = self
            .store
            .top_folders()
            .into_iter()
            .filter(|(_, _, _, err)| err.is_none())
            .map(|(k, _, p, _)| (k, p))
            .collect();
        if folders.is_empty() {
            return;
        }
        self.s3_sync.in_flight = true;
        self.s3_sync.state = SyncState::Syncing;
        cx.notify();
        cx.spawn(async move |this, cx| {
            let res = cx
                .background_executor()
                .spawn(async move { run_s3_sync_blocking(folders, cfg) })
                .await;
            let _ = this.update(cx, |w, cx| {
                w.s3_sync.in_flight = false;
                match res {
                    Ok(r) => {
                        let summary = if r.uploaded == 0 && r.downloaded == 0 && r.merged == 0 && r.conflicts == 0 {
                            tr("已是最新", "Up to date").to_string()
                        } else {
                            format!(
                                "↑{} ↓{} ⇄{}{}",
                                r.uploaded,
                                r.downloaded,
                                r.merged,
                                if r.conflicts > 0 { format!(" !{}", r.conflicts) } else { String::new() }
                            )
                        };
                        w.s3_sync.state = SyncState::Synced {
                            at: unix_now(),
                            summary: summary.clone(),
                        };
                        if r.downloaded > 0 || r.merged > 0 || r.conflicts > 0 {
                            w.entries.set(w.store.list());
                            w.sort();
                            w.refresh_external(None, cx);
                        }
                        if manual {
                            w.show_toast(&format!("{} ({summary})", tr("同步完成", "Sync complete")), cx);
                        }
                    }
                    Err(e) => {
                        w.s3_sync.state = SyncState::Error(e.clone());
                        if manual {
                            w.show_toast(&format!("{}: {e}", tr("同步失败", "Sync failed")), cx);
                        }
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    pub(crate) fn render_sync_sidebar_row(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        if !self.s3_sync.settings.enabled && !matches!(self.s3_sync.state, SyncState::Error(_) | SyncState::Syncing) {
            return None;
        }
        let label: SharedString = match &self.s3_sync.state {
            SyncState::Syncing => tr("云同步 · 同步中…", "Sync · Syncing…").into(),
            SyncState::Testing => tr("云同步 · 测试中…", "Sync · Testing…").into(),
            SyncState::Synced { summary, .. } => format!("{} · {summary}", tr("云同步", "Sync")).into(),
            SyncState::Error(_) => tr("云同步 · 失败（点击查看）", "Sync · Failed").into(),
            SyncState::Idle => tr("云同步 · 立即同步", "Sync · Sync now").into(),
        };
        let failed = matches!(self.s3_sync.state, SyncState::Error(_));
        Some(
            div()
                .pt(px(6.))
                .px(px(crate::sidebar::SB_X))
                .child(
                    div()
                        .id("ft-s3-sync")
                        .h(px(crate::sidebar::ROW_H))
                        .pl(px(6.))
                        .pr(px(4.))
                        .flex()
                        .items_center()
                        .rounded(px(crate::sidebar::ROW_R))
                        .cursor_pointer()
                        .text_size(px(theme::ui_font()))
                        .line_height(px(20.))
                        .text_color(if failed { theme::c(0xd93025) } else { Theme::sidebar_text() })
                        .hover(|s| s.bg(Theme::sidebar_hover()))
                        .child(
                            div()
                                .size(px(20.))
                                .flex_none()
                                .flex()
                                .items_center()
                                .justify_center()
                                .mr(px(9.))
                                .child(crate::ui::icon("globe", crate::sidebar::ROW_ICON, if failed { theme::c(0xd93025) } else { Theme::icon() })),
                        )
                        .child(label)
                        .on_click(cx.listener(move |w, _, _, cx| {
                            if failed {
                                w.open_settings(crate::settings::Page::Sync, cx);
                            } else {
                                w.trigger_s3_sync(true, cx);
                            }
                        })),
                )
                .into_any_element(),
        )
    }

    pub(crate) fn sync_settings_page(&self, cx: &mut Context<Self>) -> AnyElement {
        let field_box = |field: &Entity<TextField>| {
            div()
                .w(px(300.))
                .px(px(10.))
                .py(px(6.))
                .rounded(px(6.))
                .border_1()
                .border_color(Theme::line_border())
                .bg(Theme::bg_body())
                .child(field.clone())
        };
        let status_text: SharedString = match &self.s3_sync.state {
            SyncState::Idle => tr("尚未同步", "Not synced yet").into(),
            SyncState::Syncing => tr("正在同步…", "Syncing…").into(),
            SyncState::Testing => tr("正在测试连接…", "Testing connection…").into(),
            SyncState::Synced { summary, .. } => format!("{}: {summary}", tr("最近同步", "Last sync")).into(),
            SyncState::Error(e) => format!("{}: {e}", tr("错误", "Error")).into(),
        };

        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(crate::design::geo().section_gap))
            .child(group(
                "group-s3-toggle",
                Some(tr("S3 跨设备同步（Cloudflare R2 / NAS MinIO）", "S3 Cross-Device Sync (R2 / MinIO)")),
                vec![
                    row(
                        tr("启用自动同步", "Enable automatic sync"),
                        desc(tr("保存文档后自动增量同步，并定时拉取其他设备更新（支持文档三方合并、白板与 SQLite 安全快照）。", "Auto-syncs after saving and pulls remote changes periodically (3-way doc merge, whiteboards, and safe SQLite snapshots).")),
                        switch("s3-enabled", self.s3_sync.settings.enabled).on_click(cx.listener(|w, _, _, cx| {
                            w.s3_sync.settings.enabled = !w.s3_sync.settings.enabled;
                            let _ = w.s3_sync.save_from_fields(cx);
                            cx.notify();
                        })),
                    )
                    .into_any_element(),
                    row(
                        tr("Path-Style 访问", "Path-style URLs"),
                        desc(tr("使用 endpoint/bucket/key 路径形式；Cloudflare R2 和 NAS MinIO 建议保持开启。", "Use endpoint/bucket/key paths; recommended for Cloudflare R2 and NAS MinIO.")),
                        switch("s3-path-style", self.s3_sync.settings.config.path_style).on_click(cx.listener(|w, _, _, cx| {
                            w.s3_sync.settings.config.path_style = !w.s3_sync.settings.config.path_style;
                            let _ = w.s3_sync.save_from_fields(cx);
                            cx.notify();
                        })),
                    )
                    .into_any_element(),
                ],
            ))
            .child(group(
                "group-s3-config",
                Some(tr("存储桶配置", "Bucket Configuration")),
                vec![
                    row("Endpoint", desc(tr("R2 端点或 NAS MinIO 地址（支持 https:// 和局域网 http://）", "R2 endpoint or NAS MinIO URL (https:// or local http://)")), field_box(&self.s3_sync.endpoint)).into_any_element(),
                    row("Bucket", None, field_box(&self.s3_sync.bucket)).into_any_element(),
                    row("Region", desc(tr("Cloudflare R2 填 auto，MinIO 通常填 us-east-1", "Use auto for R2, us-east-1 for MinIO")), field_box(&self.s3_sync.region)).into_any_element(),
                    row(tr("路径前缀", "Key prefix"), desc(tr("桶内子目录前缀，避免与其他数据混放", "Optional folder prefix inside the bucket")), field_box(&self.s3_sync.prefix)).into_any_element(),
                    row("Access Key ID", None, field_box(&self.s3_sync.access_key)).into_any_element(),
                    row("Secret Access Key", desc(tr("仅保存在本机 0600 权限配置文件中，不会上传到远端", "Stored locally with 0600 permissions; never uploaded")), field_box(&self.s3_sync.secret_key)).into_any_element(),
                ],
            ))
            .child(group(
                "group-s3-actions",
                Some(tr("状态与操作", "Status & Actions")),
                vec![
                    row(
                        tr("同步状态", "Sync status"),
                        Some(status_text),
                        div()
                            .flex_none()
                            .flex()
                            .gap(px(8.))
                            .child(button("s3-save", tr("保存配置", "Save")).on_click(cx.listener(|w, _, _, cx| {
                                match w.s3_sync.save_from_fields(cx) {
                                    Ok(_) => w.show_toast(tr("S3 配置已保存", "S3 settings saved"), cx),
                                    Err(e) => w.show_toast(&format!("{}: {e}", tr("保存失败", "Save failed")), cx),
                                }
                                cx.notify();
                            })))
                            .child(button("s3-test", tr("测试连接", "Test")).on_click(cx.listener(|w, _, _, cx| {
                                w.test_s3_connection(cx);
                            })))
                            .child(button("s3-sync-now", tr("立即同步", "Sync Now")).on_click(cx.listener(|w, _, _, cx| {
                                w.trigger_s3_sync(true, cx);
                            }))),
                    )
                    .into_any_element(),
                ],
            ))
            .into_any_element()
    }
}
