use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::util::{decode_entities, read_capped};

const RPC: &str = "https://api.opensubtitles.org/xml-rpc";
const UA: &str = "Harbor/0.3";

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SubtitleResult {
    pub provider: String,
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub release: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub downloads: u64,
    pub download_url: String,
}

/// App language code -> OpenSubtitles 3-letter code.
pub fn os_language(code: &str) -> &'static str {
    match code.to_ascii_lowercase().as_str() {
        "en" | "english" => "eng",
        "es" | "spanish" => "spa",
        "fr" | "french" => "fre",
        "de" | "german" => "ger",
        "it" | "italian" => "ita",
        "pt" | "portuguese" => "por",
        "pt-br" | "ptbr" => "pob",
        "ru" | "russian" => "rus",
        "ja" | "japanese" => "jpn",
        "ko" | "korean" => "kor",
        "zh" | "chinese" => "chi",
        "zh-cn" => "chi",
        "zh-tw" => "zht",
        "ar" | "arabic" => "ara",
        "nl" | "dutch" => "dut",
        "pl" | "polish" => "pol",
        "tr" | "turkish" => "tur",
        "hi" | "hindi" => "hin",
        "sv" | "swedish" => "swe",
        "da" | "danish" => "dan",
        "fi" | "finnish" => "fin",
        "no" | "norwegian" => "nor",
        "cs" | "czech" => "cze",
        "el" | "greek" | "gre" => "ell",
        "he" | "hebrew" => "heb",
        "hu" | "hungarian" => "hun",
        "ro" | "romanian" => "rum",
        "uk" | "ukrainian" => "ukr",
        "vi" | "vietnamese" => "vie",
        "th" | "thai" => "tha",
        "id" | "indonesian" => "ind",
        "ms" | "malay" => "may",
        "bg" | "bulgarian" => "bul",
        "hr" | "croatian" => "hrv",
        "sr" | "serbian" => "scc",
        "sk" | "slovak" => "slo",
        "sl" | "slovenian" => "slv",
        "et" | "estonian" => "est",
        "lv" | "latvian" => "lav",
        "lt" | "lithuanian" => "lit",
        "fa" | "persian" => "per",
        "bn" | "bengali" => "ben",
        "ta" | "tamil" => "tam",
        "te" | "telugu" => "tel",
        "ml" | "malayalam" => "mal",
        "kn" | "kannada" => "kan",
        "ur" | "urdu" => "urd",
        _ => "eng",
    }
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

async fn rpc(client: &reqwest::Client, body: String) -> Result<String> {
    let resp = tokio::time::timeout(Duration::from_secs(15), async {
        let r = client
            .post(RPC)
            .header(reqwest::header::USER_AGENT, UA)
            .header(reqwest::header::CONTENT_TYPE, "text/xml")
            .body(body)
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("OpenSubtitles HTTP {}", r.status()));
        }
        r.text().await.map_err(|e| anyhow!("OpenSubtitles body: {e}"))
    })
    .await
    .map_err(|_| anyhow!("OpenSubtitles timed out"))??;
    if resp.contains("<name>status</name><value><string>408") {
        bail!("OpenSubtitles rejected the request");
    }
    if resp.contains("<name>status</name><value><string>401") {
        bail!("OpenSubtitles login failed");
    }
    Ok(resp)
}

fn parse_data_entries(xml: &str) -> Vec<HashMap<String, String>> {
    let Some(pos) = xml.find("<name>data</name>") else {
        return Vec::new();
    };
    let rest = &xml[pos..];
    let mut entries = Vec::new();
    let mut idx = 0usize;
    let mut depth = 0usize;
    let mut start = 0usize;
    while let Some(rel) = rest[idx..].find('<') {
        let abs = idx + rel;
        let Some(end_rel) = rest[abs..].find('>') else { break };
        let end = abs + end_rel + 1;
        let tag = &rest[abs..end];
        if tag == "<struct>" || tag.starts_with("<struct ") {
            if depth == 0 {
                start = end;
            }
            depth += 1;
        } else if tag == "</struct>" {
            if depth == 1 {
                entries.push(parse_members(&rest[start..abs]));
            }
            depth = depth.saturating_sub(1);
        } else if tag.starts_with("</data>") && depth == 0 {
            break;
        }
        idx = end;
        if idx >= rest.len() {
            break;
        }
    }
    entries
}

fn parse_members(chunk: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let member_re = Regex::new(r"(?s)<member>(.*?)</member>").unwrap();
    let name_re = Regex::new(r"(?s)<name>([^<]+)</name>").unwrap();
    let value_re = Regex::new(r"(?s)<value>(.*?)</value>").unwrap();
    for caps in member_re.captures_iter(chunk) {
        let body = &caps[1];
        let Some(name) = name_re.captures(body).map(|c| c[1].trim().to_string()) else {
            continue;
        };
        let val = value_re
            .captures(body)
            .map(|c| decode_entities(&crate::util::strip_tags(&c[1])))
            .unwrap_or_default();
        out.entry(name).or_insert(val);
    }
    out
}

async fn login(client: &reqwest::Client) -> Result<String> {
    let body = format!(
        r#"<?xml version="1.0"?><methodCall><methodName>LogIn</methodName><params><param><value><string></string></value></param><param><value><string></string></value></param><param><value><string>en</string></value></param><param><value><string>{UA}</string></value></param></params></methodCall>"#
    );
    let xml = rpc(client, body).await?;
    let re = Regex::new(r"<name>token</name>\s*<value><string>([^<]+)</string>").unwrap();
    re.captures(&xml)
        .map(|c| c[1].to_string())
        .ok_or_else(|| anyhow!("OpenSubtitles login returned no token"))
}

/// App language code -> Gestdown full language name.
pub fn gestdown_language(code: &str) -> Option<&'static str> {
    Some(match code.to_ascii_lowercase().as_str() {
        "en" | "english" => "English",
        "es" | "spanish" => "Spanish",
        "fr" | "french" => "French",
        "de" | "german" => "German",
        "it" | "italian" => "Italian",
        "pt" | "portuguese" => "Portuguese",
        "pt-br" | "ptbr" => "Portuguese",
        "ru" | "russian" => "Russian",
        "ja" | "japanese" => "Japanese",
        "ko" | "korean" => "Korean",
        "zh" | "zh-cn" | "chinese" => "Chinese",
        "ar" | "arabic" => "Arabic",
        "nl" | "dutch" => "Dutch",
        "pl" | "polish" => "Polish",
        "tr" | "turkish" => "Turkish",
        "hi" | "hindi" => "Hindi",
        "sv" | "swedish" => "Swedish",
        "da" | "danish" => "Danish",
        "fi" | "finnish" => "Finnish",
        "no" | "norwegian" => "Norwegian",
        "cs" | "czech" => "Czech",
        "el" | "greek" => "Greek",
        "he" | "hebrew" => "Hebrew",
        "hu" | "hungarian" => "Hungarian",
        "ro" | "romanian" => "Romanian",
        "uk" | "ukrainian" => "Ukrainian",
        "vi" | "vietnamese" => "Vietnamese",
        "th" | "thai" => "Thai",
        "id" | "indonesian" => "Indonesian",
        "bg" | "bulgarian" => "Bulgarian",
        "hr" | "croatian" => "Croatian",
        "sr" | "serbian" => "Serbian",
        "sk" | "slovak" => "Slovak",
        "sl" | "slovenian" => "Slovenian",
        "et" | "estonian" => "Estonian",
        "lv" | "latvian" => "Latvian",
        "lt" | "lithuanian" => "Lithuanian",
        _ => return None,
    })
}

/// Gestdown (Addic7ed mirror) — public TV show subtitles, no account needed.
async fn gestdown(
    client: &reqwest::Client,
    query: &str,
    language: &str,
    season: Option<u32>,
    episode: Option<u32>,
) -> Result<Vec<SubtitleResult>> {
    let (Some(season), Some(episode)) = (season, episode) else {
        return Ok(Vec::new());
    };
    let Some(lang_name) = gestdown_language(language) else {
        return Ok(Vec::new());
    };
    let get_json = |url: String| async move {
        let resp = tokio::time::timeout(Duration::from_secs(8), async {
            let r = client
                .get(&url)
                .header(reqwest::header::USER_AGENT, UA)
                .send()
                .await?;
            if !r.status().is_success() {
                return Err(anyhow!("gestdown HTTP {}", r.status()));
            }
            r.json::<serde_json::Value>()
                .await
                .map_err(|e| anyhow!("gestdown json: {e}"))
        })
        .await
        .map_err(|_| anyhow!("gestdown timed out"))??;
        Ok::<_, anyhow::Error>(resp)
    };
    let enc = |s: &str| -> String {
        url::form_urlencoded::byte_serialize(s.as_bytes())
            .collect::<String>()
            .replace('+', "%20")
    };
    let show_url = format!("https://api.gestdown.info/shows/search/{}", enc(query));
    let shows = get_json(show_url).await?;
    let Some(show) = shows
        .get("shows")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
    else {
        return Ok(Vec::new());
    };
    let show_id = show.get("id").and_then(|v| v.as_str()).unwrap_or("");
    let show_name = show
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or(query)
        .to_string();
    if show_id.is_empty() {
        return Ok(Vec::new());
    }
    let sub_url = format!(
        "https://api.gestdown.info/subtitles/get/{}/{}/{}/{}",
        enc(show_id),
        season,
        episode,
        enc(lang_name)
    );
    let subs = get_json(sub_url).await?;
    let list = subs
        .get("matchingSubtitles")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for s in list {
        let id = s.get("subtitleId").and_then(|v| v.as_str()).unwrap_or("");
        if id.is_empty() {
            continue;
        }
        let download_url = s
            .get("downloadUri")
            .and_then(|v| v.as_str())
            .filter(|u| u.starts_with("http"))
            .map(|u| u.to_string())
            .unwrap_or_else(|| format!("https://api.gestdown.info/subtitles/download/{id}"));
        let version = s
            .get("version")
            .or_else(|| s.get("release"))
            .and_then(|v| v.as_str())
            .filter(|v| !v.trim().is_empty())
            .unwrap_or("subtitle");
        let source = s.get("source").and_then(|v| v.as_str()).unwrap_or("Gestdown");
        let version_clean: String = version
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' ') { c } else { '_' })
            .collect();
        let name = format!(
            "{}.S{:02}E{:02}.{}.{}.srt",
            show_name.replace(['/', '\\', ':'], "_"),
            season,
            episode,
            version_clean.trim().replace(' ', "."),
            os_language(language)
        );
        out.push(SubtitleResult {
            provider: "Gestdown".into(),
            id: id.to_string(),
            name,
            release: format!("{source} · {version}"),
            language: os_language(language).to_string(),
            downloads: s.get("downloadCount").and_then(|v| v.as_u64()).unwrap_or(0),
            download_url,
        });
    }
    out.sort_by(|a, b| b.downloads.cmp(&a.downloads));
    out.truncate(30);
    Ok(out)
}

/// Search OpenSubtitles (anonymous XML-RPC) and Gestdown (TV episodes).
pub async fn search(
    client: &reqwest::Client,
    query: &str,
    language: &str,
    season: Option<u32>,
    episode: Option<u32>,
) -> Result<Vec<SubtitleResult>> {
    let q = query.trim();
    if q.is_empty() {
        bail!("query is required");
    }
    if !(season.is_some() && episode.is_some()) {
        return search_opensubtitles(client, q, language, season, episode).await;
    }
    let (os, gd) = tokio::join!(
        search_opensubtitles(client, q, language, season, episode),
        gestdown(client, q, language, season, episode)
    );
    match (os, gd) {
        (Ok(mut a), Ok(b)) => {
            // Working provider first when both returned something.
            let mut out = b;
            out.append(&mut a);
            out.truncate(60);
            Ok(out)
        }
        (Ok(a), Err(_)) => Ok(a),
        (Err(_), Ok(b)) if !b.is_empty() => Ok(b),
        (Err(e), Ok(_)) => Err(e),
        (Err(e), Err(_)) => Err(e),
    }
}

async fn search_opensubtitles(
    client: &reqwest::Client,
    q: &str,
    language: &str,
    season: Option<u32>,
    episode: Option<u32>,
) -> Result<Vec<SubtitleResult>> {
    let token = login(client).await?;
    let lang = os_language(language);
    let mut params = format!(
        "<member><name>query</name><value><string>{}</string></value></member><member><name>sublanguageid</name><value><string>{lang}</string></value></member>",
        xml_escape(q)
    );
    if let Some(s) = season {
        params.push_str(&format!(
            "<member><name>season</name><value><string>{s}</string></value></member>"
        ));
    }
    if let Some(e) = episode {
        params.push_str(&format!(
            "<member><name>episode</name><value><string>{e}</string></value></member>"
        ));
    }
    let body = format!(
        r#"<?xml version="1.0"?><methodCall><methodName>SearchSubtitles</methodName><params><param><value><string>{}</string></value></param><param><value><array><data><value><struct>{params}</struct></value></data></array></value></param></params></methodCall>"#,
        xml_escape(&token)
    );
    let xml = rpc(client, body).await?;
    let entries = parse_data_entries(&xml);
    let mut out = Vec::new();
    for e in entries {
        let url = e.get("SubDownloadLink").cloned().unwrap_or_default();
        if !url.starts_with("http") {
            continue;
        }
        let id = e.get("IDSubtitleFile").cloned().unwrap_or_default();
        let name = e
            .get("SubFileName")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("subtitle-{id}.srt"));
        let release = e
            .get("MovieReleaseName")
            .or_else(|| e.get("MovieName"))
            .cloned()
            .unwrap_or_default();
        let downloads = e
            .get("SubDownloadsCnt")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        out.push(SubtitleResult {
            provider: "OpenSubtitles".into(),
            id,
            name,
            release,
            language: e.get("SubLanguageID").cloned().unwrap_or_else(|| lang.to_string()),
            downloads,
            download_url: url,
        });
    }
    out.sort_by(|a, b| b.downloads.cmp(&a.downloads));
    out.truncate(50);
    Ok(out)
}

fn sanitize_name(name: &str) -> String {
    let base = name
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("subtitle.srt")
        .trim();
    let cleaned: String = base
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let mut s = cleaned.trim_matches('.').to_string();
    if s.is_empty() {
        s = "subtitle.srt".into();
    }
    let lower = s.to_ascii_lowercase();
    if !(lower.ends_with(".srt")
        || lower.ends_with(".vtt")
        || lower.ends_with(".ass")
        || lower.ends_with(".ssa")
        || lower.ends_with(".sub"))
    {
        s.push_str(".srt");
    }
    if s.len() > 200 {
        let ext = Path::new(&s)
            .extension()
            .map(|e| format!(".{}", e.to_string_lossy()))
            .unwrap_or_default();
        let keep = 200usize.saturating_sub(ext.len());
        let mut cut = s.len().min(keep);
        while cut > 0 && !s.is_char_boundary(cut) {
            cut -= 1;
        }
        s = format!("{}{}", &s[..cut], ext);
    }
    s
}

fn unique_path(dir: &Path, name: &str) -> PathBuf {
    let mut cand = dir.join(name);
    if !cand.exists() {
        return cand;
    }
    let path = Path::new(name);
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("subtitle");
    let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("srt");
    for i in 1..1000 {
        cand = dir.join(format!("{stem} ({i}).{ext}"));
        if !cand.exists() {
            return cand;
        }
    }
    dir.join(format!("{stem}-{}.{ext}", crate::state::now_secs()))
}

/// Fetch a subtitle URL, gunzip if needed, and save it into `dir`.
pub async fn download(
    client: &reqwest::Client,
    url: &str,
    dir: &str,
    filename: &str,
) -> Result<String> {
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        bail!("invalid subtitle URL");
    }
    let bytes = tokio::time::timeout(Duration::from_secs(30), async {
        let r = client
            .get(url)
            .header(reqwest::header::USER_AGENT, UA)
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("subtitle download HTTP {}", r.status()));
        }
        read_capped(r, 15 * 1024 * 1024).await
    })
    .await
    .map_err(|_| anyhow!("subtitle download timed out"))??;
    if bytes.is_empty() {
        bail!("empty subtitle file");
    }
    let data: Vec<u8> = if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut decoder = flate2::read::GzDecoder::new(&bytes[..]);
        let mut out = Vec::new();
        decoder
            .by_ref()
            .take(30 * 1024 * 1024)
            .read_to_end(&mut out)
            .context("gunzip subtitle")?;
        out
    } else if bytes.starts_with(b"PK\x03\x04") {
        bail!("subtitle archive is a zip file, which is not supported yet");
    } else {
        bytes
    };
    if data.is_empty() {
        bail!("subtitle file is empty");
    }
    let dir = if dir.trim().is_empty() {
        crate::state::home_dir().join("Downloads").join("Harbor")
    } else {
        PathBuf::from(dir.trim())
    };
    std::fs::create_dir_all(&dir)?;
    let name = sanitize_name(filename);
    let path = unique_path(&dir, &name);
    std::fs::write(&path, &data)?;
    Ok(path.to_string_lossy().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_extracts_search_rows() {
        let xml = r#"<?xml version="1.0"?><methodResponse><params><param><value><struct>
        <member><name>status</name><value><string>200 OK</string></value></member>
        <member><name>data</name><value><array><data>
        <value><struct>
          <member><name>IDSubtitleFile</name><value><string>123</string></value></member>
          <member><name>SubFileName</name><value><string>movie.srt</string></value></member>
          <member><name>SubDownloadLink</name><value><string>https://example.com/sub.gz?x=1&amp;y=2</string></value></member>
          <member><name>SubLanguageID</name><value><string>eng</string></value></member>
          <member><name>SubDownloadsCnt</name><value><string>42</string></value></member>
        </struct></value>
        </data></array></value></member>
        </struct></value></param></params></methodResponse>"#;
        let entries = parse_data_entries(xml);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].get("IDSubtitleFile").map(|s| s.as_str()), Some("123"));
        assert_eq!(
            entries[0].get("SubDownloadLink").map(|s| s.as_str()),
            Some("https://example.com/sub.gz?x=1&y=2")
        );
    }

    #[test]
    fn language_maps() {
        assert_eq!(os_language("en"), "eng");
        assert_eq!(os_language("pt-BR"), "pob");
        assert_eq!(gestdown_language("pt-BR"), Some("Portuguese"));
        assert_eq!(gestdown_language("fr"), Some("French"));
        assert_eq!(gestdown_language("xx"), None);
    }

    #[test]
    fn names() {
        assert_eq!(sanitize_name("movie.srt"), "movie.srt");
        assert_eq!(sanitize_name("../bad:name"), "bad_name.srt");
        assert_eq!(sanitize_name("a.ass"), "a.ass");
    }
}
