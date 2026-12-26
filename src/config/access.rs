use super::LsmliteConfig;
use std::sync::OnceLock;

pub(crate) static GLOBAL_CONFIG: OnceLock<LsmliteConfig> = OnceLock::new();
