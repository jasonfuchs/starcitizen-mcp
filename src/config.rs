use std::{
    env, fs,
    path::{Path, PathBuf},
    time::SystemTime,
};

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub stale_ms: u64,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub game_log_path: Option<PathBuf>,
    pub passphrase: Option<String>,
    pub attributes_path: Option<PathBuf>,
    pub allow_dangerous: bool,
    pub hydrogen_low_units: Option<f32>,
    pub quantum_low_units: Option<f32>,
}

impl Default for Config {
    fn default() -> Self {
        load_xdg_env();
        let explicit_log = env::var("STAR_CITIZEN_GAME_LOG")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let channel_dir = explicit_log
            .as_ref()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .or_else(detect_channel_dir);
        let game_log_path = explicit_log.or_else(|| channel_dir.as_ref().map(|d| d.join("Game.log")));
        let attributes_path = env::var("STAR_CITIZEN_ATTRIBUTES_PATH")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                channel_dir
                    .as_ref()
                    .map(|dir| dir.join("user/client/0/Profiles/default/attributes.xml"))
            });

        Self {
            host: env::var("STAR_CITIZEN_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
            port: env_parse("STAR_CITIZEN_PORT").unwrap_or(2942),
            stale_ms: env_parse("STAR_CITIZEN_STALE_MS").unwrap_or(3000),
            base_backoff_ms: env_parse("STAR_CITIZEN_BACKOFF_MS").unwrap_or(1000),
            max_backoff_ms: env_parse("STAR_CITIZEN_MAX_BACKOFF_MS").unwrap_or(15_000),
            game_log_path,
            attributes_path,
            passphrase: env::var("STAR_CITIZEN_PASSPHRASE").ok().filter(|s| !s.is_empty()),
            allow_dangerous: env_bool("STAR_CITIZEN_ALLOW_DANGEROUS", false),
            hydrogen_low_units: env::var("STAR_CITIZEN_HYDROGEN_LOW")
                .ok()
                .and_then(|v| v.parse().ok()),
            quantum_low_units: env::var("STAR_CITIZEN_QUANTUM_LOW")
                .ok()
                .and_then(|v| v.parse().ok()),
        }
    }
}

/// Detect the most recently active Star Citizen channel (`PTU` or `LIVE`), searching
/// native Documents as well as UMU/Proton/Wine prefixes on Linux.
pub fn detect_channel_dir() -> Option<PathBuf> {
    let docs = dirs::document_dir().or_else(|| home_dir().map(|h| h.join("Documents")));
    let mut candidates = Vec::new();
    if let Some(docs) = &docs {
        candidates.extend(channel_candidates_in(docs));
    }
    if cfg!(unix) {
        for prefix in wine_prefix_roots() {
            candidates.extend(channel_candidates_in_prefix(&prefix.join("drive_c")));
        }
    }
    if let Some(found) = candidates
        .iter()
        .filter(|d| d.exists())
        .max_by_key(|d| log_mtime(d))
    {
        return Some(found.clone());
    }
    docs.map(|d| d.join("Star Citizen/LIVE"))
}

pub fn detect_channel_in(docs: &Path) -> Option<PathBuf> {
    let candidates = channel_candidates_in(docs);
    candidates
        .iter()
        .filter(|d| d.exists())
        .max_by_key(|d| log_mtime(d))
        .cloned()
        .or_else(|| Some(docs.join("Star Citizen/LIVE")))
}

fn log_mtime(dir: &Path) -> SystemTime {
    fs::metadata(dir.join("Game.log"))
        .and_then(|m| m.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

fn channel_candidates_in(docs: &Path) -> Vec<PathBuf> {
    let base = docs.join("Star Citizen");
    vec![base.join("PTU"), base.join("LIVE")]
}

fn channel_candidates_in_prefix(drive_c: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let rsi = drive_c.join("Program Files/Roberts Space Industries/StarCitizen");
    out.push(rsi.join("PTU"));
    out.push(rsi.join("LIVE"));
    out.extend(channel_candidates_in(&drive_c.join("users/steamuser/Documents")));
    out
}

fn wine_prefix_roots() -> Vec<PathBuf> {
    let mut prefixes = Vec::new();
    for key in ["WINEPREFIX", "STEAM_COMPAT_DATA_PATH"] {
        if let Some(val) = env::var_os(key).filter(|s| !s.is_empty()) {
            let p = PathBuf::from(val);
            prefixes.push(if p.join("drive_c").exists() { p } else { p.join("pfx") });
        }
    }
    if let Some(home) = home_dir() {
        let data_home = env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".local/share"));
        for base in [
            home.join("Games/umu"),
            data_home.join("umu"),
            data_home.join("Steam/steamapps/compatdata"),
            home.join(".steam/steam/steamapps/compatdata"),
            home.join(".var/app/com.valvesoftware.Steam/.local/share/Steam/steamapps/compatdata"),
        ] {
            if let Ok(entries) = fs::read_dir(base) {
                for entry in entries.flatten() {
                    let pfx = entry.path().join("pfx");
                    prefixes.push(if pfx.join("drive_c").exists() { pfx } else { entry.path() });
                }
            }
        }
    }
    prefixes
        .into_iter()
        .filter(|p| p.join("drive_c").exists())
        .collect()
}

fn home_dir() -> Option<PathBuf> {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

/// Load optional KEY=VALUE overrides from `${XDG_CONFIG_HOME:-~/.config}/starcitizen-mcp/env`.
fn load_xdg_env() {
    let config_home = env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|h| h.join(".config")));
    let Some(dir) = config_home else { return };
    let path = dir.join("starcitizen-mcp").join("env");
    let Ok(contents) = fs::read_to_string(path) else {
        return;
    };
    for line in contents.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            let key = key.trim();
            let value = value.trim().trim_matches('"');
            if !key.is_empty() && env::var_os(key).is_none() {
                // SAFETY: called at startup before spawning worker threads.
                unsafe { env::set_var(key, value) };
            }
        }
    }
}

fn env_parse<T: std::str::FromStr>(key: &str) -> Option<T> {
    env::var(key).ok()?.parse().ok()
}

fn env_bool(key: &str, default: bool) -> bool {
    match env::var(key).ok().as_deref() {
        Some("1" | "true" | "yes" | "on") => true,
        Some("0" | "false" | "no" | "off") => false,
        _ => default,
    }
}
