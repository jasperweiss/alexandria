use crate::db::normalize_record_id;
use crate::isbn::try_user_query_as_isbn13_digits;
use crate::oclc::try_user_query_as_oclc;
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    /// Record id (Anna's Archive md5 / normalized id).
    pub id: String,
    /// `records.filesize` in bytes, if present.
    pub filesize: Option<i64>,
    pub extension: String,
    pub author: String,
    pub title: String,
    pub year: String,
    pub language: String,
    /// Stored ISBN-13s, lowest first. Empty when the record has none.
    pub isbns: Vec<String>,
    /// Size of the archive that has to be fetched when this record has no
    /// individual file and no bulk-torrent file. Absent when either is available.
    pub archive_bytes: Option<i64>,
    /// The only copy is in an Anna's Archive bulk torrent. Those pieces are
    /// 64 or 256 MiB, and the exact length is not stored on the record.
    pub large_piece: bool,
    /// A `record_files` row has a magnet and a non-empty torrent path.
    /// Web search counts a direct file, a bulk-torrent file, or a single-file archive pack.
    pub downloadable: bool,
}

const ANY_FILE_EXISTS: &str = r#"EXISTS (
        SELECT 1 FROM record_files rf
        WHERE rf.record_id = r.id
          AND rf.magnet_link IS NOT NULL
          AND length(trim(rf.path_in_torrent)) > 0
    )"#;

/// An individual torrent file.
///
/// `num_files = 1` is an archive pack. `annas_archive_data__aacid__…` torrents
/// are many files packed into 64–256 MiB pieces, so a small book still
/// downloads a piece full of its neighbors. `_` is a LIKE wildcard.
const DIRECT_FILE_EXISTS: &str = r#"EXISTS (
        SELECT 1 FROM record_files rf
        JOIN torrents t ON t.display_name = rf.torrent_display_name
        WHERE rf.record_id = r.id
          AND rf.magnet_link IS NOT NULL
          AND length(trim(rf.path_in_torrent)) > 0
          AND t.num_files > 1
          AND t.display_name NOT LIKE 'annas_archive_data|_|_aacid|_|_%' ESCAPE '|'
    )"#;

/// Anna's Archive bulk file torrents. A book in one of these still downloads
/// its covering piece, which is 64 or 256 MiB. `_` is a LIKE wildcard.
const BULK_FILE_EXISTS: &str = r#"EXISTS (
        SELECT 1 FROM record_files rf
        JOIN torrents t ON t.display_name = rf.torrent_display_name
        WHERE rf.record_id = r.id
          AND rf.magnet_link IS NOT NULL
          AND length(trim(rf.path_in_torrent)) > 0
          AND t.num_files > 1
          AND t.display_name LIKE 'annas_archive_data|_|_aacid|_|_%' ESCAPE '|'
    )"#;

/// A single-file torrent. In this catalog that is an archive pack: the book
/// is inside it, so the whole torrent has to be fetched.
const ARCHIVE_FILE_EXISTS: &str = r#"EXISTS (
        SELECT 1 FROM record_files rf
        JOIN torrents t ON t.display_name = rf.torrent_display_name
        WHERE rf.record_id = r.id
          AND rf.magnet_link IS NOT NULL
          AND length(trim(rf.path_in_torrent)) > 0
          AND COALESCE(t.num_files, 0) = 1
          AND t.data_size > 0
    )"#;

/// Bytes of the smallest single-file archive for `r`, or NULL when a direct
/// file or a bulk-torrent file exists. The EXISTS fragments are interpolated
/// here so the braces are not left in the SQL.
fn archive_bytes_sql() -> String {
    format!(
        "CASE WHEN ({DIRECT_FILE_EXISTS}) OR ({BULK_FILE_EXISTS}) THEN NULL ELSE (
        SELECT MIN(t.data_size)
        FROM record_files rf
        JOIN torrents t ON t.display_name = rf.torrent_display_name
        WHERE rf.record_id = r.id
          AND rf.magnet_link IS NOT NULL
          AND length(trim(rf.path_in_torrent)) > 0
          AND COALESCE(t.num_files, 0) = 1
          AND t.data_size > 0
    ) END"
    )
}

fn large_piece_sql() -> String {
    format!("CASE WHEN ({DIRECT_FILE_EXISTS}) THEN 0 WHEN ({BULK_FILE_EXISTS}) THEN 1 ELSE 0 END")
}

fn hit_columns(downloadable_sql: &str) -> String {
    let archive_bytes = archive_bytes_sql();
    let large_piece = large_piece_sql();
    format!(
        "r.id, r.filesize, r.extension, r.author, r.title, r.year, r.language,\n    \
         (SELECT group_concat(isbn13, ', ' ORDER BY isbn13) FROM record_isbns WHERE record_id = r.id),\n    \
         {archive_bytes},\n    \
         {large_piece},\n    \
         {downloadable_sql}"
    )
}

fn hit_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SearchHit> {
    let isbns = row
        .get::<_, Option<String>>(7)?
        .filter(|value| !value.is_empty())
        .map(|value| value.split(", ").map(str::to_string).collect())
        .unwrap_or_default();
    Ok(SearchHit {
        id: row.get(0)?,
        filesize: row.get(1)?,
        extension: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
        author: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
        title: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
        year: row.get::<_, Option<String>>(5)?.unwrap_or_default(),
        language: row.get::<_, Option<String>>(6)?.unwrap_or_default(),
        isbns,
        archive_bytes: row.get(8)?,
        large_piece: row.get::<_, i64>(9)? != 0,
        downloadable: row.get::<_, i64>(10)? != 0,
    })
}

/// Bytes of the smallest single-file archive that holds this record.
///
/// `None` when a direct file exists, or when no archive size is stored.
pub fn archive_pack_bytes(conn: &Connection, record_id: &str) -> anyhow::Result<Option<i64>> {
    let id = normalize_record_id(record_id);
    let archive_bytes = archive_bytes_sql();
    conn.query_row(
        &format!("SELECT {archive_bytes} FROM records r WHERE r.id = ?1"),
        [id],
        |row| row.get(0),
    )
    .optional()
    .map(|value| value.flatten())
    .map_err(Into::into)
}

/// Build an FTS5 MATCH query: tokenize on whitespace, phrase-quote each token.
pub fn fts_match_query(user_query: &str) -> String {
    let parts: Vec<&str> = user_query.split_whitespace().filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        return "*".to_string();
    }
    parts
        .iter()
        .map(|t| format!("\"{}\"", t.replace('\"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" AND ")
}

pub fn search_records(
    conn: &Connection,
    query: &str,
    limit: usize,
) -> anyhow::Result<Vec<SearchHit>> {
    search_hits(conn, query, limit, false, "", "")
}

/// Hits the web UI lists: an individual file, a bulk-torrent file, or a
/// single-file archive pack.
///
/// A bulk-only record carries [`SearchHit::large_piece`]. An archive-only
/// record carries [`SearchHit::archive_bytes`]. A direct file suppresses both.
pub fn search_direct_files(
    conn: &Connection,
    query: &str,
    limit: usize,
) -> anyhow::Result<Vec<SearchHit>> {
    search_hits(conn, query, limit, true, "", "")
}

/// Like [`search_direct_files`], keeping only one file type and one language.
///
/// `extension` is compared without a leading dot and without regard to case.
/// `language` matches when that code is one of the record's comma-separated
/// codes, so `en` also matches `en,nl`. Empty or absent values do not filter.
pub fn search_direct_files_filtered(
    conn: &Connection,
    query: &str,
    limit: usize,
    extension: Option<&str>,
    language: Option<&str>,
) -> anyhow::Result<Vec<SearchHit>> {
    let extension = parse_search_filter(extension)?.unwrap_or_default();
    let language = parse_search_filter(language)?.unwrap_or_default();
    search_hits(conn, query, limit, true, &extension, &language)
}

/// A short file-type or language code. Empty input is no filter.
pub fn parse_search_filter(raw: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let token = raw.trim().trim_start_matches('.').to_lowercase();
    if token.is_empty() {
        return Ok(None);
    }
    let allowed = token.len() <= 16
        && token
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-');
    if !allowed {
        anyhow::bail!("invalid filter");
    }
    Ok(Some(token))
}

/// `?2` is the extension and `?3` is the language. Either may be `''`.
const ROW_FILTER_SQL: &str = r#"
  AND (?2 = '' OR lower(ltrim(r.extension, '.')) = ?2)
  AND (?3 = '' OR (',' || lower(r.language) || ',') LIKE ('%,' || ?3 || ',%'))
"#;

fn search_hits(
    conn: &Connection,
    query: &str,
    limit: usize,
    direct_only: bool,
    extension: &str,
    language: &str,
) -> anyhow::Result<Vec<SearchHit>> {
    let listed = format!("({DIRECT_FILE_EXISTS} OR {BULK_FILE_EXISTS} OR {ARCHIVE_FILE_EXISTS})");
    let columns = hit_columns(if direct_only {
        listed.as_str()
    } else {
        ANY_FILE_EXISTS
    });
    let filter = if direct_only {
        format!("AND {listed}")
    } else {
        String::new()
    };
    let limit = limit as i64;

    if let Some(isbn13) = try_user_query_as_isbn13_digits(query) {
        return map_hits(
            conn,
            &format!(
                r#"
                SELECT {columns}
                FROM record_isbns ri
                JOIN records r ON r.id = ri.record_id
                WHERE ri.isbn13 = ?1
                {filter}
                {ROW_FILTER_SQL}
                ORDER BY r.id
                LIMIT ?4
                "#
            ),
            rusqlite::params![isbn13, extension, language, limit],
        );
    }

    if let Some(oclc) = try_user_query_as_oclc(query) {
        return map_hits(
            conn,
            &format!(
                r#"
                SELECT {columns}
                FROM record_oclc ro
                JOIN records r ON r.id = ro.record_id
                WHERE ro.oclc = ?1
                {filter}
                {ROW_FILTER_SQL}
                ORDER BY r.id
                LIMIT ?4
                "#
            ),
            rusqlite::params![oclc, extension, language, limit],
        );
    }

    let fts = fts_match_query(query);
    map_hits(
        conn,
        &format!(
            r#"
            SELECT {columns}
            FROM records_fts
            JOIN records r ON r.rowid = records_fts.rowid
            WHERE records_fts MATCH ?1
            {filter}
            {ROW_FILTER_SQL}
            ORDER BY bm25(records_fts)
            LIMIT ?4
            "#
        ),
        rusqlite::params![fts, extension, language, limit],
    )
}

fn map_hits(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> anyhow::Result<Vec<SearchHit>> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params, hit_from_row)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

pub fn show_record(
    conn: &Connection,
    id: &str,
) -> anyhow::Result<Option<RecordDetail>> {
    let id = normalize_record_id(id);
    let rec = conn
        .query_row(
            r#"SELECT id, title, author, year, extension, content_type, filesize, language
               FROM records WHERE id = ?1"#,
            [&id],
            |row| {
                Ok(RecordDetail {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    author: row.get(2)?,
                    year: row.get(3)?,
                    extension: row.get(4)?,
                    content_type: row.get(5)?,
                    filesize: row.get(6)?,
                    language: row.get(7)?,
                    isbn13s: Vec::new(),
                    oclcs: Vec::new(),
                    files: Vec::new(),
                })
            },
        )
        .optional()?;

    let Some(mut rec) = rec else {
        return Ok(None);
    };

    let mut stmt = conn.prepare(
        r#"SELECT torrent_display_name, path_in_torrent, filesize_bytes, btih, magnet_link
           FROM record_files WHERE record_id = ?1 ORDER BY torrent_display_name, path_in_torrent"#,
    )?;
    let files = stmt.query_map([&id], |row| {
        Ok(RecordFile {
            torrent_display_name: row.get::<_, String>(0)?,
            path_in_torrent: row.get::<_, String>(1)?,
            filesize_bytes: row.get(2)?,
            btih: row.get(3)?,
            magnet_link: row.get(4)?,
        })
    })?;
    for f in files {
        rec.files.push(f?);
    }

    let mut stmt = conn
        .prepare("SELECT isbn13 FROM record_isbns WHERE record_id = ?1 ORDER BY isbn13")?;
    let isbns = stmt.query_map([&id], |row| row.get::<_, String>(0))?;
    for v in isbns {
        rec.isbn13s.push(v?);
    }

    let mut stmt = conn
        .prepare("SELECT oclc FROM record_oclc WHERE record_id = ?1 ORDER BY oclc")?;
    let oclcs = stmt.query_map([&id], |row| row.get::<_, String>(0))?;
    for v in oclcs {
        rec.oclcs.push(v?);
    }

    Ok(Some(rec))
}

#[derive(Debug, Clone, Serialize)]
pub struct RecordFile {
    pub torrent_display_name: String,
    pub path_in_torrent: String,
    pub filesize_bytes: Option<i64>,
    pub btih: Option<String>,
    pub magnet_link: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RecordDetail {
    pub id: String,
    pub title: Option<String>,
    pub author: Option<String>,
    pub year: Option<String>,
    pub extension: Option<String>,
    pub content_type: Option<String>,
    pub filesize: Option<i64>,
    pub language: Option<String>,
    /// Canonical 13-digit ISBNs from ingest (and ISBN-10 converted to 978…).
    pub isbn13s: Vec<String>,
    /// OCLC control numbers from `identifiers_unified.oclc`.
    pub oclcs: Vec<String>,
    pub files: Vec<RecordFile>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::init_schema;
    use crate::download::{
        list_bulk_downloads, list_direct_downloads, resolve_direct_download, resolve_download,
    };

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        init_schema(&conn).unwrap();
        conn
    }

    fn torrent(conn: &Connection, name: &str, num_files: i64) {
        conn.execute(
            "INSERT INTO torrents (display_name, btih, magnet_link, num_files) VALUES (?1, ?1, ?2, ?3)",
            rusqlite::params![name, format!("magnet:?xt=urn:btih:{name}"), num_files],
        )
        .unwrap();
    }

    fn record(conn: &Connection, id: &str, title: &str) {
        conn.execute(
            "INSERT INTO records (id, title, author, year, extension, content_type, filesize, language, search_text) \
             VALUES (?1, ?2, 'Author', '2001', 'pdf', '', 100, 'en', ?2)",
            rusqlite::params![id, title],
        )
        .unwrap();
    }

    fn file_row(conn: &Connection, id: &str, torrent_name: &str, path: &str) {
        conn.execute(
            "INSERT INTO record_files (record_id, torrent_display_name, path_in_torrent, magnet_link) \
             VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![
                id,
                torrent_name,
                path,
                format!("magnet:?xt=urn:btih:{torrent_name}")
            ],
        )
        .unwrap();
    }

    #[test]
    fn direct_search_marks_archive_packs_with_their_size() {
        let db = conn();
        torrent(&db, "pack.torrent", 1);
        torrent(&db, "files.torrent", 4);
        record(&db, "solo", "Book In Archive");
        record(&db, "file", "Book As File");
        file_row(&db, "solo", "pack.torrent", "12345");
        file_row(&db, "file", "files.torrent", "book.pdf");
        db.execute(
            "INSERT INTO record_isbns (isbn13, record_id) VALUES ('9780306406157', 'file')",
            [],
        )
        .unwrap();
        db.execute(
            "INSERT INTO record_oclc (oclc, record_id) VALUES ('999888777', 'solo')",
            [],
        )
        .unwrap();
        db.execute(
            "UPDATE torrents SET data_size = 5000000000 WHERE display_name = 'pack.torrent'",
            [],
        )
        .unwrap();

        let all = search_records(&db, "Book", 10).unwrap();
        let ids: Vec<_> = all.iter().map(|hit| hit.id.as_str()).collect();
        assert!(ids.contains(&"solo") && ids.contains(&"file"), "{ids:?}");

        let direct = search_direct_files(&db, "Book", 10).unwrap();
        let solo = direct.iter().find(|hit| hit.id == "solo").unwrap();
        let file = direct.iter().find(|hit| hit.id == "file").unwrap();
        assert!(file.downloadable);
        assert!(file.archive_bytes.is_none());
        assert!(solo.downloadable);
        assert_eq!(solo.archive_bytes, Some(5_000_000_000));

        let by_isbn = search_direct_files(&db, "9780306406157", 10).unwrap();
        assert_eq!(by_isbn.len(), 1);
        assert_eq!(by_isbn[0].id, "file");

        assert_eq!(search_records(&db, "999888777", 10).unwrap()[0].id, "solo");
        let by_oclc = search_direct_files(&db, "999888777", 10).unwrap();
        assert_eq!(by_oclc.len(), 1);
        assert_eq!(by_oclc[0].archive_bytes, Some(5_000_000_000));

        assert_eq!(archive_pack_bytes(&db, "solo").unwrap(), Some(5_000_000_000));
        assert_eq!(archive_pack_bytes(&db, "file").unwrap(), None);
        assert_eq!(archive_pack_bytes(&db, "missing").unwrap(), None);
        assert!(resolve_download(&db, "solo").unwrap().is_some());
        assert!(resolve_direct_download(&db, "solo").unwrap().is_none());
        let resolved = resolve_direct_download(&db, "file").unwrap().unwrap();
        assert_eq!(resolved.torrent_display_name, "files.torrent");
        assert_eq!(resolved.path_in_torrent, "book.pdf");
        assert_eq!(by_isbn[0].isbns, vec!["9780306406157"]);
        assert!(search_records(&db, "Book", 10)
            .unwrap()
            .iter()
            .find(|hit| hit.id == "solo")
            .unwrap()
            .isbns
            .is_empty());
    }

    #[test]
    fn search_hit_lists_every_stored_isbn() {
        let db = conn();
        torrent(&db, "files.torrent", 4);
        record(&db, "file", "Book With Isbns");
        record(&db, "plain", "Book Without Isbn");
        file_row(&db, "file", "files.torrent", "book.pdf");
        file_row(&db, "plain", "files.torrent", "plain.pdf");
        for isbn in ["9781111111111", "9780306406157"] {
            db.execute(
                "INSERT INTO record_isbns (isbn13, record_id) VALUES (?1, 'file')",
                [isbn],
            )
            .unwrap();
        }

        for hits in [
            search_records(&db, "Book", 10).unwrap(),
            search_direct_files(&db, "Book", 10).unwrap(),
        ] {
            assert_eq!(hits.len(), 2, "{hits:?}");
            let file = hits.iter().find(|hit| hit.id == "file").unwrap();
            assert_eq!(
                file.isbns,
                vec!["9780306406157".to_string(), "9781111111111".to_string()]
            );
            let plain = hits.iter().find(|hit| hit.id == "plain").unwrap();
            assert!(plain.isbns.is_empty());
        }
    }

    #[test]
    fn direct_resolve_skips_an_archive_row_on_the_same_record() {
        let db = conn();
        torrent(&db, "aaa-pack.torrent", 1);
        torrent(&db, "zzz-files.torrent", 3);
        record(&db, "mixed", "Book Mixed");
        file_row(&db, "mixed", "aaa-pack.torrent", "999");
        file_row(&db, "mixed", "zzz-files.torrent", "mixed.epub");
        db.execute(
            "UPDATE torrents SET data_size = 9000000000 WHERE display_name = 'aaa-pack.torrent'",
            [],
        )
        .unwrap();

        let cli = resolve_download(&db, "mixed").unwrap().unwrap();
        assert_eq!(cli.torrent_display_name, "aaa-pack.torrent");
        let web = resolve_direct_download(&db, "mixed").unwrap().unwrap();
        assert_eq!(web.torrent_display_name, "zzz-files.torrent");
        assert_eq!(web.path_in_torrent, "mixed.epub");

        let hits = search_direct_files(&db, "Mixed", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "mixed");
        assert!(hits[0].archive_bytes.is_none());
        assert_eq!(archive_pack_bytes(&db, "mixed").unwrap(), None);
    }

    #[test]
    fn web_search_warns_on_large_piece_aacid_torrents() {
        let db = conn();
        let bulk = "annas_archive_data__aacid__zlib3_files__20240807T221600Z--20240807T221601Z.torrent";
        torrent(&db, bulk, 23512);
        torrent(&db, "pilimi-zlib-1.torrent", 8000);
        torrent(&db, "pack.torrent", 1);
        db.execute(
            "UPDATE torrents SET data_size = 9000000000 WHERE display_name = 'pack.torrent'",
            [],
        )
        .unwrap();
        record(&db, "bulk-only", "The Republic");
        record(&db, "both", "The Republic");
        record(&db, "either", "The Republic Either");
        file_row(&db, "bulk-only", bulk, "aacid-file");
        file_row(&db, "both", bulk, "aacid-file");
        file_row(&db, "both", "pilimi-zlib-1.torrent", "12345");
        file_row(&db, "either", bulk, "aacid-file");
        file_row(&db, "either", "pack.torrent", "999");

        let hits = search_direct_files(&db, "Republic", 10).unwrap();
        let bulk_only = hits.iter().find(|hit| hit.id == "bulk-only").unwrap();
        let both = hits.iter().find(|hit| hit.id == "both").unwrap();
        let either = hits.iter().find(|hit| hit.id == "either").unwrap();
        assert!(bulk_only.downloadable && bulk_only.large_piece);
        assert!(bulk_only.archive_bytes.is_none());
        assert!(bulk_only.isbns.is_empty());
        assert!(both.downloadable && !both.large_piece && both.archive_bytes.is_none());
        assert!(either.downloadable && either.large_piece && either.archive_bytes.is_none());

        assert!(list_direct_downloads(&db, "bulk-only").unwrap().is_empty());
        assert_eq!(
            list_bulk_downloads(&db, "bulk-only").unwrap()[0].torrent_display_name,
            bulk
        );
        assert!(resolve_direct_download(&db, "bulk-only").unwrap().is_none());
        assert!(resolve_download(&db, "bulk-only").unwrap().is_some());
        assert_eq!(archive_pack_bytes(&db, "either").unwrap(), None);
        let web = resolve_direct_download(&db, "both").unwrap().unwrap();
        assert_eq!(web.torrent_display_name, "pilimi-zlib-1.torrent");
    }

    #[test]
    fn filtered_search_keeps_extension_and_language() {
        let db = conn();
        torrent(&db, "files.torrent", 4);
        record(&db, "pdf-en", "Shared Title");
        record(&db, "epub-mix", "Shared Title");
        record(&db, "mobi-fr", "Shared Title");
        db.execute(
            "UPDATE records SET extension = 'pdf', language = 'en' WHERE id = 'pdf-en'",
            [],
        )
        .unwrap();
        db.execute(
            "UPDATE records SET extension = 'EPUB', language = 'en,nl' WHERE id = 'epub-mix'",
            [],
        )
        .unwrap();
        db.execute(
            "UPDATE records SET extension = '.mobi', language = 'fr' WHERE id = 'mobi-fr'",
            [],
        )
        .unwrap();
        for id in ["pdf-en", "epub-mix", "mobi-fr"] {
            file_row(&db, id, "files.torrent", id);
        }
        db.execute(
            "INSERT INTO record_isbns (isbn13, record_id) VALUES ('9780306406157', 'mobi-fr')",
            [],
        )
        .unwrap();

        let ids = |extension: Option<&str>, language: Option<&str>| {
            let mut found = search_direct_files_filtered(&db, "Shared", 10, extension, language)
                .unwrap()
                .into_iter()
                .map(|hit| hit.id)
                .collect::<Vec<_>>();
            found.sort();
            found
        };

        assert_eq!(
            ids(None, None),
            vec!["epub-mix", "mobi-fr", "pdf-en"]
        );
        assert_eq!(search_records(&db, "Shared", 10).unwrap().len(), 3);
        assert_eq!(ids(Some("epub"), None), vec!["epub-mix"]);
        assert_eq!(ids(Some(".PDF"), None), vec!["pdf-en"]);
        assert_eq!(ids(None, Some("EN")), vec!["epub-mix", "pdf-en"]);
        assert_eq!(ids(None, Some("nl")), vec!["epub-mix"]);
        assert_eq!(ids(Some("mobi"), Some("fr")), vec!["mobi-fr"]);
        assert!(ids(Some("pdf"), Some("fr")).is_empty());
        assert!(search_direct_files_filtered(&db, "9780306406157", 10, None, Some("en"))
            .unwrap()
            .is_empty());
        assert_eq!(
            search_direct_files_filtered(&db, "9780306406157", 10, Some("mobi"), None)
                .unwrap()[0]
                .id,
            "mobi-fr"
        );
        assert!(parse_search_filter(Some("pdf/epub")).is_err());
    }
}
