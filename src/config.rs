use std::{env, fs, path::PathBuf};

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub stale_ms: u64,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub game_log_path: Option<PathBuf>,
    pub allow_dangerous: bool,
    pub hydrogen_low_units: Option<f32>,
    pub quantum_low_units: Option<f32>,
}

impl Default for Config {
    fn default() -> Self {
        load_xdg_env();
        let home = env::var("HOME").unwrap_or_default();
        let game_log_path = env::var("STAR_CITIZEN_GAME_LOG")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                if home.is_empty() {
                    None
                } else {
                    Some(PathBuf::from(&home).join("Documents/Star Citizen/LIVE/Game.log"))
                }
            });

        Self {
            host: env::var("STAR_CITIZEN_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
            port: env_parse("STAR_CITIZEN_PORT").unwrap_or(2942),
            stale_ms: env_parse("STAR_CITIZEN_STALE_MS").unwrap_or(3000),
            base_backoff_ms: env_parse("STAR_CITIZEN_BACKOFF_MS").unwrap_or(1000),
            max_backoff_ms: env_parse("STAR_CITIZEN_MAX_BACKOFF_MS").unwrap_or(15_000),
            game_log_path,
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

/// Load optional KEY=VALUE overrides from `${XDG_CONFIG_HOME:-~/.config}/starcitizen-mcp/env`.
fn load_xdg_env() {
    let config_home = env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            env::var("HOME")
                .ok()
                .map(|h| PathBuf::from(h).join(".config"))
        });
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
