#!/usr/bin/env python3
"""Idempotently wire S3 sync core and UI hooks into quiet-md."""
from pathlib import Path


def patch(path_str: str, old: str, new: str, guard: str) -> None:
    p = Path(path_str)
    src = p.read_text()
    if guard in src:
        return
    assert old in src, f"Pattern not found in {path_str}: {old!r}"
    p.write_text(src.replace(old, new, 1))


def main() -> None:
    patch(
        "crates/core/src/remote/curl.rs",
        "impl CurlHttp {\n",
        "impl CurlHttp {\n    /// Allow plain `http://` endpoints (e.g. local NAS MinIO).\n    pub fn allow_http(mut self, allow: bool) -> Self { self.plain = allow; self }\n\n",
        "pub fn allow_http",
    )
    patch(
        "crates/core/src/remote/mod.rs",
        "mod github;\n",
        "mod github;\npub mod s3;\n",
        "pub mod s3;",
    )
    patch(
        "crates/core/src/remote/mod.rs",
        "pub use github::GitHub;\n",
        "pub use github::GitHub;\npub use s3::{S3Config, S3Remote, SafeFolder, SmartMerger};\n",
        "pub use s3::",
    )
    patch(
        "src/main.rs",
        "mod settings;\n",
        "mod s3_sync;\nmod settings;\n",
        "mod s3_sync;",
    )
    patch(
        "src/settings.rs",
        "pub enum Page { #[default] General, Appearance, Shortcuts, Library, Agents, About }",
        "pub enum Page { #[default] General, Appearance, Shortcuts, Library, Sync, Agents, About }",
        "Page::Sync",
    )
    patch(
        "src/settings.rs",
        '            Page::Library => tr("文档库", "Documents"),\n',
        '            Page::Library => tr("文档库", "Documents"),\n            Page::Sync => tr("云同步", "Cloud Sync"),\n',
        'Page::Sync => tr(',
    )
    patch(
        "src/settings.rs",
        '            Page::Library => "folder",\n',
        '            Page::Library => "folder",\n            Page::Sync => "globe",\n',
        'Page::Sync => "globe"',
    )
    patch(
        "src/settings.rs",
        "const NAV: [Option<Page>; 7] = [Some(Page::General), Some(Page::Appearance), Some(Page::Shortcuts), Some(Page::Library), Some(Page::Agents), None, Some(Page::About)];",
        "const NAV: [Option<Page>; 8] = [Some(Page::General), Some(Page::Appearance), Some(Page::Shortcuts), Some(Page::Library), Some(Page::Sync), Some(Page::Agents), None, Some(Page::About)];",
        "const NAV: [Option<Page>; 8]",
    )
    patch(
        "src/settings.rs",
        "            Page::Library => self.library_page(cx),\n",
        "            Page::Library => self.library_page(cx),\n            Page::Sync => self.sync_settings_page(cx),\n",
        "self.sync_settings_page(cx)",
    )
    patch(
        "src/settings.rs",
        "fn row(title: impl Into<SharedString>, desc: Option<SharedString>, control: impl IntoElement) -> Div {",
        "pub(crate) fn row(title: impl Into<SharedString>, desc: Option<SharedString>, control: impl IntoElement) -> Div {",
        "pub(crate) fn row(",
    )
    patch(
        "src/settings.rs",
        "fn desc(s: &'static str) -> Option<SharedString> { Some(s.into()) }",
        "pub(crate) fn desc(s: &'static str) -> Option<SharedString> { Some(s.into()) }",
        "pub(crate) fn desc(",
    )
    patch(
        "src/sidebar.rs",
        """            .when(self.batch.is_none(), |d| {
                d.child(footer_slot(
                    footer_row("ft-settings", "settings-gear", crate::settings::tr("设置", "Settings"))
                        .on_click(cx.listener(|w, _, _, cx| w.show_view(View::Settings, cx))),
                ))
            })""",
        """            .when(self.batch.is_none(), |d| {
                d.children(self.render_sync_sidebar_row(cx)).child(footer_slot(
                    footer_row("ft-settings", "settings-gear", crate::settings::tr("设置", "Settings"))
                        .on_click(cx.listener(|w, _, _, cx| w.show_view(View::Settings, cx))),
                ))
            })""",
        "render_sync_sidebar_row",
    )
    patch(
        "src/app.rs",
        "    pub settings_filter: Entity<TextField>,\n",
        "    pub settings_filter: Entity<TextField>,\n    pub s3_sync: crate::s3_sync::S3SyncController,\n",
        "pub s3_sync:",
    )
    patch(
        "src/app.rs",
        "            settings_filter,\n",
        "            settings_filter,\n            s3_sync: crate::s3_sync::S3SyncController::new(cx),\n",
        "s3_sync: crate::s3_sync::S3SyncController::new(cx)",
    )
    patch(
        "src/app.rs",
        "        ws.load_home();\n",
        "        ws.load_home();\n        if !quick { ws.start_s3_sync_loop(cx); }\n",
        "ws.start_s3_sync_loop(cx)",
    )
    patch(
        "src/app.rs",
        "                self.status = SaveStatus::Saved;\n                self.unsaved = false;\n                self.sort();\n",
        "                self.status = SaveStatus::Saved;\n                self.unsaved = false;\n                self.sort();\n                self.schedule_s3_sync(cx);\n",
        "self.schedule_s3_sync(cx)",
    )
    patch(
        "src/app.rs",
        'if ev.keystroke.key == "escape" && w.view == View::Settings && !w.settings_filter.read(cx).is_focused(window) {',
        'if ev.keystroke.key == "escape" && w.view == View::Settings && !w.settings_filter.read(cx).is_focused(window) && !w.s3_sync.any_focused(window, cx) {',
        "w.s3_sync.any_focused(window, cx)",
    )
    patch(
        "src/app.rs",
        "    fn refresh_external(&mut self, on_stack: Option<gpui::WindowId>, cx: &mut Context<Self>) -> bool {",
        "    pub(crate) fn refresh_external(&mut self, on_stack: Option<gpui::WindowId>, cx: &mut Context<Self>) -> bool {",
        "pub(crate) fn refresh_external(",
    )
    print("Applied S3 sync hooks cleanly.")


if __name__ == "__main__":
    main()
