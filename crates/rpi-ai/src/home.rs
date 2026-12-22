use std::path::PathBuf;

/// The current user's home directory.
///
/// `std::env::home_dir` returns an empty path for an empty `HOME`. Callers join
/// onto this path and test other paths against it as a prefix, and every path
/// starts with the empty path, so an empty value counts as no home directory.
pub fn home_dir() -> Option<PathBuf> {
    std::env::home_dir().filter(|home| !home.as_os_str().is_empty())
}
