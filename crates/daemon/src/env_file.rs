//! Load operator-owned dotenv settings before the daemon starts any threads.

use anyhow::{bail, ensure, Context, Result};
use std::{env, fs::File, io::ErrorKind, path::Path};

pub fn load(explicit: Option<&Path>) -> Result<()> {
    let path = explicit.unwrap_or_else(|| Path::new(".env"));
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if explicit.is_none() && error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).with_context(|| format!("Opening env file {}", path.display())),
    };

    // Parse everything before applying settings. Dotenv parse errors may contain secret text.
    let mut entries = Vec::new();
    for entry in dotenvy::from_read_iter(file) {
        let (key, value) = match entry {
            Ok(pair) => pair,
            Err(dotenvy::Error::Io(error)) => {
                bail!("Could not read env file {} ({:?})", path.display(), error.kind());
            }
            Err(_) => bail!("Invalid dotenv syntax in {}", path.display()),
        };
        ensure!(
            !key.is_empty() && !key.contains(['=', '\0']) && !value.contains('\0'),
            "Invalid environment assignment in {}",
            path.display()
        );
        entries.push((key, value));
    }
    for (key, value) in entries {
        if env::var_os(&key).is_none() {
            env::set_var(key, value);
        }
    }
    Ok(())
}
