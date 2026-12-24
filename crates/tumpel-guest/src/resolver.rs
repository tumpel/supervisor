use std::path::Path;

pub const IMAGE: &str = "/rom/etc/resolv.conf";
pub const BOX: &str = "/etc/resolv.conf";

pub fn restore(image: &Path, current: &Path) -> Result<(), String> {
    let staged = current.with_extension("tumpel");
    std::fs::copy(image, &staged)
        .and_then(|_| std::fs::rename(&staged, current))
        .map_err(|error| format!("restoring {} from {}: {error}", current.display(), image.display()))
}

#[cfg(test)]
mod tests;
