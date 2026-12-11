//! Utilities for working with embedded assets
//!
//! This module provides helper functions for extracting embedded assets
//! to the filesystem, particularly for Docker builds that require
//! dockerfile directories to be available on disk.

use anyhow::{Context, Result};
use std::fs;
use tempfile::TempDir;

/// Extract a dockerfile and its associated files to a temporary directory
///
/// This function extracts all files for a given dockerfile to a temporary directory
/// and returns a guard that removes the directory when dropped.
///
/// # Arguments
///
/// * `dockerfile_name` - The name of the dockerfile (e.g., "base/default", "tsk-proxy")
///
/// # Returns
///
/// A guard owning the directory containing the extracted Dockerfile files.
pub fn extract_dockerfile_to_temp(dockerfile_name: &str) -> Result<TempDir> {
    // Create a temporary directory
    let temp_dir = TempDir::new().context("Failed to create temporary directory")?;
    let temp_path = temp_dir.path();

    // Extract the main Dockerfile
    let dockerfile_content = super::embedded::get_dockerfile(dockerfile_name)?;
    let dockerfile_path = temp_path.join("Dockerfile");
    fs::write(&dockerfile_path, dockerfile_content).context("Failed to write Dockerfile")?;

    // Try to extract additional files (like squid.conf for tsk-proxy)
    // We'll try common files and ignore errors if they don't exist
    let additional_files = ["squid.conf", "entrypoint.sh", "requirements.txt"];

    for file_name in &additional_files {
        match super::embedded::get_dockerfile_file(dockerfile_name, file_name) {
            Ok(content) => {
                let file_path = temp_path.join(file_name);
                fs::write(&file_path, content)
                    .with_context(|| format!("Failed to write {file_name}"))?;
            }
            Err(_) => {
                // File doesn't exist, which is fine
                continue;
            }
        }
    }

    Ok(temp_dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn test_asset_extraction() {
        let result = extract_dockerfile_to_temp("base/default");
        assert!(result.is_ok());

        let temp_dir = result.unwrap();
        assert!(temp_dir.path().join("Dockerfile").exists());
    }

    #[test]
    fn test_asset_extraction_with_additional_files() {
        let result = extract_dockerfile_to_temp("tsk-proxy");
        assert!(result.is_ok());

        let temp_dir = result.unwrap();
        let directory: &Path = temp_dir.as_ref();
        let path = directory.to_path_buf();
        assert!(path.join("Dockerfile").is_file());
        assert!(path.join("squid.conf").is_file());

        drop(temp_dir);
        let cleaned_up = !path.exists();
        if !cleaned_up {
            std::fs::remove_dir_all(&path).unwrap();
        }
        assert!(
            cleaned_up,
            "the extracted context should be removed when its owner is dropped"
        );
    }
}
