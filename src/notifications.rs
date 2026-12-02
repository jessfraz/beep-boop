//! Read older private configuration when updating machine settings.

use std::path::PathBuf;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ApnsEnvironment {
    Sandbox,
    #[default]
    Production,
}

/// Coordinator-local configuration, never included in announced settings.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApnsConfig {
    pub team_id: String,
    pub key_id: String,
    pub topic: String,
    pub key_file: PathBuf,
    #[serde(default)]
    pub environment: ApnsEnvironment,
}

impl ApnsConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            [&self.team_id, &self.key_id].iter().all(|value| {
                value.len() == 10
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            }),
            "APNs team_id and key_id must be ten uppercase letters or digits"
        );
        ensure!(
            !self.topic.is_empty()
                && self.topic.len() <= 255
                && self
                    .topic
                    .bytes()
                    .all(|byte| { byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-') }),
            "APNs topic must be the app's bundle identifier"
        );
        ensure!(
            self.key_file.is_absolute() && !self.key_file.starts_with("/nix/store"),
            "APNs key_file must be an absolute private file outside the Nix store"
        );
        Ok(())
    }
}
