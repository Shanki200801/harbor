use std::path::PathBuf;

use crate::state::Settings;

pub fn default_folder(category: &str) -> &'static str {
    match category {
        "videos" => "Videos",
        "music" => "Music",
        "documents" => "Documents",
        "archives" => "Archives",
        "apps" => "Apps",
        "images" => "Images",
        _ => "Other",
    }
}

const VIDEO: &[&str] = &[
    "mp4", "mkv", "avi", "mov", "wmv", "flv", "webm", "m4v", "mpg", "mpeg", "m2ts", "ts",
    "3gp", "ogv", "vob", "divx", "srt", "ass", "ssa", "vtt", "sub",
];
const MUSIC: &[&str] = &[
    "mp3", "flac", "wav", "aac", "ogg", "oga", "opus", "m4a", "wma", "aiff", "aif", "alac",
    "mid", "midi", "mka",
];
const DOCUMENTS: &[&str] = &[
    "pdf", "doc", "docx", "xls", "xlsx", "ppt", "pptx", "odt", "ods", "odp", "rtf", "txt",
    "md", "epub", "mobi", "azw3", "csv", "json", "xml", "html", "htm", "cbz", "cbr",
];
const ARCHIVES: &[&str] = &[
    "zip", "rar", "7z", "tar", "gz", "bz2", "xz", "zst", "tgz", "tbz2", "iso", "img", "dmg",
];
const APPS: &[&str] = &[
    "exe", "msi", "apk", "appimage", "deb", "rpm", "pkg", "mpkg", "jar", "dmg", "bat", "cmd",
    "sh", "run", "ipa",
];
const IMAGES: &[&str] = &[
    "jpg", "jpeg", "png", "gif", "bmp", "webp", "tiff", "tif", "svg", "heic", "ico", "raw",
    "psd", "avif",
];

/// Classify a filename (or URL's last segment) into a category.
pub fn category_for(name: &str) -> &'static str {
    let clean = name.split(['?', '#']).next().unwrap_or(name);
    let file = clean.rsplit('/').next().unwrap_or(clean);
    let ext = file
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    if ext.is_empty() || ext.len() > 8 {
        return "other";
    }
    let e = ext.as_str();
    if VIDEO.contains(&e) {
        "videos"
    } else if MUSIC.contains(&e) {
        "music"
    } else if DOCUMENTS.contains(&e) {
        "documents"
    } else if ARCHIVES.contains(&e) {
        "archives"
    } else if APPS.contains(&e) {
        "apps"
    } else if IMAGES.contains(&e) {
        "images"
    } else {
        "other"
    }
}

/// Folder configured for a category (falls back to the default name).
pub fn folder_name(settings: &Settings, category: &str) -> String {
    let custom = settings
        .sort_folders
        .get(category)
        .map(|s| s.trim())
        .unwrap_or("");
    if custom.is_empty() {
        default_folder(category).to_string()
    } else {
        custom.to_string()
    }
}

/// Destination directory for a file when auto-sort is on.
pub fn sorted_dir(settings: &Settings, name: &str) -> PathBuf {
    let cat = category_for(name);
    PathBuf::from(&settings.download_dir).join(folder_name(settings, cat))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn categories() {
        assert_eq!(category_for("movie.mkv"), "videos");
        assert_eq!(category_for("song.FLAC"), "music");
        assert_eq!(category_for("book.epub"), "documents");
        assert_eq!(category_for("linux.iso"), "archives");
        assert_eq!(category_for("setup.exe"), "apps");
        assert_eq!(category_for("photo.png"), "images");
        assert_eq!(category_for("blob.bin"), "other");
        assert_eq!(category_for("noext"), "other");
        assert_eq!(category_for("subs.en.srt"), "videos");
    }
}
