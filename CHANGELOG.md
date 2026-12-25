# Changelog

## 0.28.0 - 2026-12-25

- Update to Nushell 0.118.0.
- A date or timestamp outside the range Nushell supports becomes an error value. It used to crash the plugin.
- Release binaries are back. The 0.27.0 release build failed because GitHub had retired its macOS runner, so that version has none.
- Update all dependencies and remove chrono.
