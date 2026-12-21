use anyhow::{anyhow, bail, Result};
use regex::Regex;
use serde::Serialize;
use url::Url;

use crate::util::{b64_decode, decode_entities, read_capped};

#[derive(Serialize, Clone, Debug)]
pub struct Resolved {
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub kind: String,
}

enum ShareLink {
    DriveFile(String),
    DriveExport { url: String, kind: &'static str },
    MediaFire,
    OneDrive(String),
    SharePointFolder,
    Dropbox(String),
}

fn host_of(u: &Url) -> String {
    let h = u.host_str().unwrap_or("").to_ascii_lowercase();
    h.strip_prefix("www.").unwrap_or(&h).to_string()
}

fn recognise(raw: &str) -> Option<ShareLink> {
    let u = Url::parse(raw.trim()).ok()?;
    if !matches!(u.scheme(), "http" | "https") {
        return None;
    }
    let host = host_of(&u);
    let path = u.path().to_string();
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    if host == "drive.google.com" {
        if let Some(pos) = segments.iter().position(|s| *s == "d") {
            if let Some(id) = segments.get(pos + 1) {
                if !id.is_empty() {
                    return Some(ShareLink::DriveFile((*id).to_string()));
                }
            }
        }
        if let Some((_, id)) = u.query_pairs().find(|(k, _)| k == "id") {
            if !id.is_empty() {
                return Some(ShareLink::DriveFile(id.into_owned()));
            }
        }
        return None;
    }
    if host == "docs.google.com" {
        let first = segments.first().copied().unwrap_or("");
        if let Some(pos) = segments.iter().position(|s| *s == "d") {
            if let Some(id) = segments.get(pos + 1) {
                if id.is_empty() {
                    return None;
                }
                return match first {
                    "document" => Some(ShareLink::DriveExport {
                        url: format!("https://docs.google.com/document/d/{id}/export?format=docx"),
                        kind: "Google Docs",
                    }),
                    "spreadsheets" => Some(ShareLink::DriveExport {
                        url: format!("https://docs.google.com/spreadsheets/d/{id}/export?format=xlsx"),
                        kind: "Google Sheets",
                    }),
                    "presentation" => Some(ShareLink::DriveExport {
                        url: format!("https://docs.google.com/presentation/d/{id}/export/pptx"),
                        kind: "Google Slides",
                    }),
                    "forms" => None,
                    _ => Some(ShareLink::DriveFile((*id).to_string())),
                };
            }
        }
        if let Some((_, id)) = u.query_pairs().find(|(k, _)| k == "id") {
            if !id.is_empty() && first == "uc" {
                return Some(ShareLink::DriveFile(id.into_owned()));
            }
        }
        return None;
    }
    if host == "mediafire.com" || host.ends_with(".mediafire.com") {
        if host == "www.mediafire.com" || host == "mediafire.com" || host.ends_with(".mediafire.com") {
            if path.starts_with("/file/") || path.starts_with("/download/") || host != "mediafire.com" && host != "www.mediafire.com" {
                return Some(ShareLink::MediaFire);
            }
        }
        return None;
    }
    if host == "1drv.ms" || host == "onedrive.live.com" || host.ends_with(".onedrive.live.com") {
        return Some(ShareLink::OneDrive(raw.to_string()));
    }
    if host == "sharepoint.com" || host.ends_with(".sharepoint.com") {
        if path.contains(":f:") {
            return Some(ShareLink::SharePointFolder);
        }
        return Some(ShareLink::OneDrive(raw.to_string()));
    }
    if host == "dropbox.com" || host.ends_with(".dropbox.com") {
        if path.contains("/s/") || path.contains("/scl/") {
            return Some(ShareLink::Dropbox(raw.to_string()));
        }
        return None;
    }
    None
}

/// True when Harbor knows this URL as a file-sharing page link.
pub fn is_share_link(raw: &str) -> bool {
    recognise(raw).is_some()
}

fn with_download(raw: &str) -> Result<String> {
    let mut u = Url::parse(raw)?;
    let _ = u.set_scheme("https");
    u.set_fragment(None);
    let kept: Vec<(String, String)> = u
        .query_pairs()
        .filter(|(k, _)| k != "download")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    u.set_query(None);
    {
        let mut q = u.query_pairs_mut();
        for (k, v) in &kept {
            q.append_pair(k, v);
        }
        q.append_pair("download", "1");
    }
    Ok(u.to_string())
}

fn with_dl1(raw: &str) -> Result<String> {
    let mut u = Url::parse(raw)?;
    let kept: Vec<(String, String)> = u
        .query_pairs()
        .filter(|(k, _)| k != "dl")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    u.set_query(None);
    {
        let mut q = u.query_pairs_mut();
        for (k, v) in &kept {
            q.append_pair(k, v);
        }
        q.append_pair("dl", "1");
    }
    Ok(u.to_string())
}

fn filename_from_headers(resp: &reqwest::Response) -> Option<String> {
    let cd = resp.headers().get(reqwest::header::CONTENT_DISPOSITION)?.to_str().ok()?;
    for part in cd.split(';') {
        let p = part.trim();
        if let Some(v) = p.strip_prefix("filename*=") {
            let v = v.trim_matches('"');
            let name = if let Some(idx) = v.find("''") { &v[idx + 2..] } else { v };
            let name = percent_decode(name);
            if !name.is_empty() {
                return Some(name);
            }
        }
        if let Some(v) = p.strip_prefix("filename=") {
            let name = v.trim_matches('"').to_string();
            if !name.is_empty() {
                return Some(name);
            }
        }
    }
    None
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn attr(tag: &str, name: &str) -> Option<String> {
    let re = Regex::new(&format!(r#"(?i)\b{}\s*=\s*(?:"([^"]*)"|'([^']*)')"#, regex::escape(name))).ok()?;
    let caps = re.captures(tag)?;
    let val = caps.get(1).or_else(|| caps.get(2))?.as_str();
    Some(decode_entities(val))
}

async fn resolve_drive_file(client: &reqwest::Client, id: &str) -> Result<Resolved> {
    let base = format!(
        "https://drive.usercontent.google.com/download?id={id}&export=download&confirm=t"
    );
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(25),
        client
            .get(&base)
            .header(reqwest::header::USER_AGENT, "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36")
            .send(),
    )
    .await
    .map_err(|_| anyhow!("Google Drive timed out"))?
    .map_err(|e| anyhow!("Google Drive request failed: {e}"))?;

    let status = resp.status();
    let ctype = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if !status.is_success() {
        if status.as_u16() == 404 {
            bail!("Google Drive: file not found or link is private (SHARE_PRIVATE)");
        }
        bail!("Google Drive: HTTP {status}");
    }
    if !ctype.contains("text/html") {
        let name = filename_from_headers(&resp);
        let final_url = resp.url().to_string();
        return Ok(Resolved {
            url: if final_url.starts_with("http") { final_url } else { base },
            name,
            kind: "Google Drive".into(),
        });
    }
    // Confirmation / warning page: parse the download form or confirm token.
    let body = String::from_utf8_lossy(&read_capped(resp, 2 * 1024 * 1024).await?).to_string();
    let lower = body.to_ascii_lowercase();
    if lower.contains("quota exceeded") || lower.contains("too many users have viewed or downloaded") {
        bail!("Google Drive: download quota exceeded (SHARE_QUOTA)");
    }
    if lower.contains("is a folder") || lower.contains("folder") && lower.contains("cannot be downloaded") {
        bail!("Google Drive: link points to a folder (SHARE_FOLDER)");
    }
    if lower.contains("you need access")
        || lower.contains("request access")
        || lower.contains("sign in")
        && lower.contains("permission")
    {
        bail!("Google Drive: file is private or access was denied (SHARE_PRIVATE)");
    }
    if lower.contains("file not found") || lower.contains("page not found") || lower.contains("error 404") {
        bail!("Google Drive: file not found or was deleted (SHARE_GONE)");
    }

    // Hidden inputs from the download form.
    let form_re = Regex::new(r#"(?is)<form[^>]*id="download-form"[^>]*>(.*?)</form>"#).unwrap();
    let tag_re = Regex::new(r#"(?is)<form[^>]*>"#).unwrap();
    let input_re = Regex::new(r#"(?is)<input[^>]*>"#).unwrap();
    let action;
    let mut pairs: Vec<(String, String)> = Vec::new();
    if let Some(caps) = form_re.captures(&body) {
        let form_full = caps.get(0).map(|m| m.as_str()).unwrap_or("");
        let open_tag = tag_re
            .find(form_full)
            .map(|m| m.as_str())
            .unwrap_or("");
        action = attr(open_tag, "action")
            .unwrap_or_else(|| "https://drive.usercontent.google.com/download".to_string());
        for m in input_re.find_iter(&body) {
            let tag = m.as_str();
            if let (Some(name), Some(value)) = (attr(tag, "name"), attr(tag, "value")) {
                if !name.is_empty() && !pairs.iter().any(|(k, _)| *k == name) {
                    pairs.push((name, value));
                }
            }
        }
    } else {
        action = "https://drive.usercontent.google.com/download".to_string();
        pairs.push(("id".into(), id.to_string()));
        pairs.push(("export".into(), "download".into()));
    }
    let mut has_confirm = pairs.iter().any(|(k, _)| k == "confirm");
    if !has_confirm {
        if let Ok(re) = Regex::new(r#"confirm=([0-9A-Za-z_-]+)"#).map(|r| r.captures(&body)) {
            if let Some(c) = re {
                pairs.push(("confirm".into(), c[1].to_string()));
                has_confirm = true;
            }
        }
    }
    if !pairs.iter().any(|(k, _)| k == "id") {
        pairs.push(("id".into(), id.to_string()));
    }
    if !has_confirm {
        pairs.push(("confirm".into(), "t".into()));
    }
    if let Some(uuid) = Regex::new(r#"name="uuid"\s+value="([^"]+)"#)
        .ok()
        .and_then(|r| r.captures(&body))
        .map(|c| c[1].to_string())
    {
        if !pairs.iter().any(|(k, _)| k == "uuid") {
            pairs.push(("uuid".into(), uuid));
        }
    }
    let mut out = Url::parse(&action).map_err(|e| anyhow!("Google Drive: bad form action: {e}"))?;
    {
        let mut q = out.query_pairs_mut();
        for (k, v) in &pairs {
            q.append_pair(k, v);
        }
    }
    Ok(Resolved {
        url: out.to_string(),
        name: None,
        kind: "Google Drive".into(),
    })
}

async fn resolve_mediafire(client: &reqwest::Client, raw: &str) -> Result<Resolved> {
    let u = Url::parse(raw)?;
    let path_name = u
        .path_segments()
        .and_then(|mut s| s.nth(2))
        .map(|s| percent_decode(&s.replace('+', " ")))
        .filter(|s| !s.is_empty());
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(25),
        client
            .get(raw)
            .header(reqwest::header::USER_AGENT, "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36")
            .send(),
    )
    .await
    .map_err(|_| anyhow!("MediaFire timed out"))?
    .map_err(|e| anyhow!("MediaFire request failed: {e}"))?;
    if !resp.status().is_success() {
        bail!("MediaFire: HTTP {}", resp.status());
    }
    let body = String::from_utf8_lossy(&read_capped(resp, 2 * 1024 * 1024).await?).to_string();
    let lower = body.to_ascii_lowercase();
    if lower.contains("file removed") || lower.contains("error 404") || lower.contains("file not found") {
        bail!("MediaFire: file was removed or does not exist (SHARE_GONE)");
    }
    // Direct href on the download button, or a scrambled base64 URL.
    let mut link: Option<String> = None;
    if let Some(caps) = Regex::new(r#"(?is)<a[^>]*id="downloadButton"[^>]*>"#)
        .unwrap()
        .find(&body)
    {
        link = attr(caps.as_str(), "href");
    }
    if link.is_none() {
        if let Some(caps) = Regex::new(r#"(?is)href="([^"]+)"[^>]*id="downloadButton""#)
            .unwrap()
            .captures(&body)
        {
            link = Some(decode_entities(&caps[1]));
        }
    }
    if link.is_none() {
        if let Some(caps) = Regex::new(r#"(?is)data-scrambled-url="([^"]+)""#).unwrap().captures(&body) {
            let raw_b64 = decode_entities(&caps[1]);
            if let Some(bytes) = b64_decode(&raw_b64) {
                if let Ok(s) = String::from_utf8(bytes) {
                    if s.starts_with("http") {
                        link = Some(s);
                    }
                }
            }
        }
    }
    if link.is_none() {
        if let Some(caps) = Regex::new(r#"(https?://download[0-9]*\.mediafire\.com/[^"'\s<>\\]+)"#)
            .unwrap()
            .captures(&body)
        {
            link = Some(decode_entities(&caps[1]));
        }
    }
    let Some(link) = link.filter(|l| l.starts_with("http")) else {
        bail!("MediaFire: could not find a download link (file may be private or changed) (SHARE_CHANGED)");
    };
    let name = Regex::new(r#"(?is)<div[^>]*class="[^"]*filename[^"]*"[^>]*>(.*?)</div>"#)
        .ok()
        .and_then(|r| r.captures(&body))
        .map(|c| crate::util::strip_tags(&c[1]))
        .filter(|s| !s.is_empty())
        .or(path_name);
    Ok(Resolved {
        url: link,
        name,
        kind: "MediaFire".into(),
    })
}

/// Resolve a recognized share link into a direct download URL.
pub async fn resolve(client: &reqwest::Client, raw: &str) -> Result<Resolved> {
    match recognise(raw) {
        Some(ShareLink::DriveFile(id)) => resolve_drive_file(client, &id).await,
        Some(ShareLink::DriveExport { url, kind }) => Ok(Resolved {
            url,
            name: None,
            kind: kind.into(),
        }),
        Some(ShareLink::MediaFire) => resolve_mediafire(client, raw).await,
        Some(ShareLink::SharePointFolder) => {
            bail!("OneDrive/SharePoint: link points to a folder, not a file (SHARE_FOLDER)")
        }
        Some(ShareLink::OneDrive(link)) => {
            let url = with_download(&link)?;
            Ok(Resolved {
                url,
                name: None,
                kind: "OneDrive".into(),
            })
        }
        Some(ShareLink::Dropbox(link)) => {
            let url = with_dl1(&link)?;
            Ok(Resolved {
                url,
                name: None,
                kind: "Dropbox".into(),
            })
        }
        None => bail!("not a share link"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognises_links() {
        assert!(is_share_link("https://drive.google.com/file/d/abc123/view?usp=sharing"));
        assert!(is_share_link("https://docs.google.com/document/d/abc123/edit"));
        assert!(is_share_link("https://www.mediafire.com/file/xyz/file.zip/file"));
        assert!(is_share_link("https://1drv.ms/u/s!AbCdEf"));
        assert!(is_share_link("https://example.sharepoint.com/:u:/g/personal/a/abc"));
        assert!(is_share_link("https://www.dropbox.com/s/abc/file.pdf"));
        assert!(!is_share_link("https://example.com/file.zip"));
        assert!(!is_share_link("https://drive.google.com/drive/folders/abc"));
    }

    #[test]
    fn download_flags() {
        let one = with_download("https://1drv.ms/u/s!AbCdEf?e=abc").unwrap();
        assert!(one.starts_with("https://1drv.ms/"));
        assert!(one.contains("download=1"));
        assert!(one.contains("e=abc"));
        let db = with_dl1("https://www.dropbox.com/s/abc/file.pdf?dl=0").unwrap();
        assert!(db.contains("dl=1"));
        assert!(db.contains("file.pdf"));
    }
}
