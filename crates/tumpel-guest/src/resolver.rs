use std::path::Path;

pub const IMAGE: &str = "/rom/etc/resolv.conf";
pub const BOX: &str = "/etc/resolv.conf";

pub fn restore(image: &Path, current: &Path) -> Result<(), String> {
    let failed = |error: std::io::Error| format!("restoring {} from {}: {error}", current.display(), image.display());
    let wanted = std::fs::read(image).map_err(failed)?;
    if std::fs::read(current).is_ok_and(|held| held == wanted) {
        return Ok(());
    }
    let staged = current.with_extension("tumpel");
    std::fs::copy(image, &staged)
        .and_then(|_| std::fs::rename(&staged, current))
        .map_err(failed)
}

#[cfg(test)]
mod tests;
