//! Bounded PDF and image adapters. The classic parser handles simple files.
//! Rich page decoding and OCR stay in isolated, time-limited processes.
mod classic;
mod prefetch;
use crate::Pdf;
use std::fs::OpenOptions;
use std::io::{self, BufReader, Error, ErrorKind, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const PAGES: usize = 512;
const TEXT: usize = 4 << 20;
const BATCH: usize = 6144;

fn invalid() -> Error {
    Error::new(ErrorKind::InvalidData, "invalid page worker output")
}

// Keep input, output, and the deadline independent even when a decoder stalls.
// Drop stdout after the limit, reap every child, never create raster files.
fn capture(
    cmd: &mut Command,
    input: Option<&[u8]>,
    cap: usize,
    seconds: u64,
) -> io::Result<(ExitStatus, Vec<u8>)> {
    capture_stream(cmd, input, cap, seconds, None)
}

fn capture_stream(
    cmd: &mut Command,
    input: Option<&[u8]>,
    cap: usize,
    seconds: u64,
    prefetch: Option<prefetch::Plan<'_>>,
) -> io::Result<(ExitStatus, Vec<u8>)> {
    if input.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut proc = cmd.stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    let out = proc.stdout.take().ok_or_else(invalid)?.take(cap as u64 + 1);
    let stdin = proc.stdin.take();
    thread::scope(|scope| {
        let send =
            input.map(|bytes| scope.spawn(move || stdin.ok_or_else(invalid)?.write_all(bytes)));
        let read = scope.spawn(move || {
            let mut out = BufReader::new(out);
            let mut bytes = Vec::new();
            if let Some(plan) = prefetch {
                plan.run(&mut out, &mut bytes)?;
            } else {
                out.read_to_end(&mut bytes)?;
            }
            if out.get_ref().limit() == 0 {
                return Err(invalid());
            }
            Ok::<_, Error>(bytes)
        });
        let deadline = Instant::now() + Duration::from_secs(seconds);
        let tick = Duration::from_millis(if seconds > 90 { 25 } else { 3 });
        let status = loop {
            match proc.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => thread::sleep(tick),
                other => {
                    let _ = proc.kill();
                    let _ = proc.wait();
                    other?;
                    return Err(ErrorKind::TimedOut.into());
                }
            }
        };
        if let Some(send) = send {
            let result = send.join().map_err(|_| invalid())?;
            if status.success() {
                result?;
            }
        }
        let bytes = read.join().map_err(|_| invalid())??;
        if bytes.len() > cap {
            return Err(invalid());
        }
        Ok((status, bytes))
    })
}

fn native(
    bin: &Path,
    files: &[&Path],
    mode: &str,
    pages: usize,
    ocr: usize,
    rows: &mut Vec<(Pdf, bool)>,
) -> io::Result<()> {
    if files.is_empty() {
        return Ok(());
    }
    let body = serde_json::to_vec(files)?;
    let split = |rows: &mut Vec<(Pdf, bool)>| {
        if files.len() < 2 {
            return Err(Error::other("page worker limit exceeded"));
        }
        let (left, right) = files.split_at(files.len() / 2);
        native(bin, left, mode, pages, ocr, rows)?;
        native(bin, right, mode, pages, ocr, rows)
    };
    if body.len() >= 8 << 20 {
        return split(rows);
    }
    let mut cmd = Command::new(bin);
    cmd.arg(mode).arg(pages.to_string()).arg(ocr.to_string());
    let mut ready = Vec::new();
    let plan = if mode != "image" && ocr > 0 {
        cmd.env("TAO_STREAM_RETRY", "1");
        Some(prefetch::Plan {
            files,
            ocr,
            ready: &mut ready,
        })
    } else {
        cmd.env_remove("TAO_STREAM_RETRY");
        None
    };
    let (status, output) = capture_stream(&mut cmd, Some(&body), 128 << 20, 360, plan)?;
    if status.code() == Some(3) {
        return split(rows);
    }
    if !status.success() {
        return Err(Error::other("page worker failed"));
    }
    let batch: Vec<Pdf> = serde_json::from_slice(&output).map_err(|_| invalid())?;
    if batch.len() != files.len()
        || batch.iter().any(|row| {
            let count = row.text.split_terminator('\x0c').count();
            row.text.len() > TEXT
                || count > pages
                || (!row.text.is_empty() && !row.text.ends_with('\x0c'))
                || row.links.len() > 1024
                || row.ocr.len() > count.min(ocr)
                || row.ocr.iter().map(String::len).sum::<usize>() > TEXT
        })
    {
        return Err(invalid());
    }
    let mut ready = ready.into_iter();
    for mut row in batch {
        let mut done = false;
        if let Some(retry) = ready.next()
            && !retry.is_empty()
            && row.text.trim().is_empty()
            && row.ocr.iter().all(|s| s.trim().is_empty())
            && row.text.split_terminator('\x0c').take(ocr).count() == retry.len()
            && retry.iter().map(String::len).sum::<usize>() <= TEXT
        {
            row.ocr = retry;
            done = true;
        }
        rows.push((row, done))
    }
    Ok(())
}

// Pass an already open regular file instead of letting a portable fallback
// follow a symlink that replaced a vault path between scan and decode.
fn open(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(target_os = "macos")]
    let nofollow = libc::O_NOFOLLOW_ANY;
    #[cfg(not(target_os = "macos"))]
    let nofollow = libc::O_NOFOLLOW;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nofollow | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid());
    }
    Ok(file)
}
fn poppler(path: &Path, tool: &str, args: &[&str], cap: usize) -> io::Result<Option<Vec<u8>>> {
    let file = open(path)?;
    let mut cmd = Command::new(tool);
    cmd.stdin(file).args(args);
    let (status, bytes) = capture(&mut cmd, None, cap, 90)
        .map_err(|e| Error::new(e.kind(), format!("{tool} fallback: {e}")))?;
    Ok(status.success().then_some(bytes))
}

fn bounded_pdf(path: &Path, cap: usize) -> io::Result<Vec<u8>> {
    let f = open(path)?;
    let len = f.metadata()?.len();
    if len > cap as u64 {
        return Ok(Vec::new());
    }
    let mut b = Vec::with_capacity(len as usize);
    f.take(cap as u64 + 1).read_to_end(&mut b)?;
    if b.len() as u64 != len {
        return Err(invalid());
    }
    Ok(b)
}

fn portable(path: &Path, first: usize, count: usize) -> io::Result<Pdf> {
    const LIMIT: usize = 16 << 20;
    let data = bounded_pdf(path, LIMIT)?;
    if let Some(row) = classic::parse(&data, first, count, true) {
        return Ok(row);
    }
    let from = first.to_string();
    let next = (first + count).to_string();
    let args = [
        "-f",
        &from,
        "-l",
        &next,
        "-enc",
        "UTF-8",
        "-q",
        "-layout",
        "/dev/fd/0",
        "-",
    ];
    let Some(bytes) = poppler(path, "pdftotext", &args, TEXT)? else {
        return Ok(Pdf::default());
    };
    let mut row = Pdf {
        text: String::from_utf8_lossy(&bytes).into_owned(),
        ..Pdf::default()
    };
    if let Some((end, _)) = row.text.match_indices('\x0c').nth(count - 1)
        && end + 1 < row.text.len()
    {
        row.text.truncate(end + 1);
        row.truncated = true;
    }
    // Annotation-only pass still works for embedded fonts, raster or transforms.
    if let Some(info) = classic::parse(&data, first, count, false).or_else(|| {
        if data.is_empty() {
            return None;
        }
        let args = [
            "--object-streams=disable",
            "--stream-data=preserve",
            "--",
            "/dev/fd/0",
            "-",
        ];
        let expanded = poppler(path, "qpdf", &args, LIMIT).ok()??;
        classic::parse(&expanded, first, count, false)
    }) {
        row.links = info.links;
        return Ok(row);
    }
    let through = (first + count - 1).to_string();
    let args = [
        "-f",
        &from,
        "-l",
        &through,
        "-enc",
        "UTF-8",
        "-url",
        "/dev/fd/0",
    ];
    if let Some(urls) = poppler(path, "pdfinfo", &args, 1 << 20).ok().flatten() {
        for line in String::from_utf8_lossy(&urls).lines() {
            let Some((page, value)) = line.trim().split_once(' ') else {
                continue;
            };
            if page
                .parse::<usize>()
                .is_ok_and(|n| (first..first + count).contains(&n))
                && let Some(target) = value
                    .trim_start()
                    .strip_prefix("Annotation ")
                    .map(str::trim)
                && !target.is_empty()
                && !target.chars().any(char::is_control)
            {
                if target.len() > 8192 || row.links.len() >= 1024 {
                    row.truncated = true;
                    break;
                }
                if !row.links.iter().any(|s| s == target) {
                    row.links.push(target.to_owned());
                }
            }
        }
    } else {
        row.truncated = true;
    }
    Ok(row)
}

fn safe_path(path: &Path) -> bool {
    path.is_absolute()
        && path.as_os_str().len() <= 8192
        && !path.as_os_str().as_encoded_bytes().contains(&0)
}
pub fn read(path: &Path, first: usize, count: usize) -> io::Result<Pdf> {
    if !safe_path(path) || !(1..=1_000_000).contains(&first) || !(1..=256).contains(&count) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let doc = portable(path, first, count)?;
    if doc.text.is_empty() {
        return Err(invalid());
    }
    Ok(doc)
}

fn raster(path: &Path, page: usize) -> io::Result<Vec<u8>> {
    if !safe_path(path) || !(1..=1_000_000).contains(&page) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let page = page.to_string();
    let args = [
        "-q",
        "-singlefile",
        "-f",
        &page,
        "-l",
        &page,
        "-gray",
        "-scale-to",
        "2400",
        "/dev/fd/0",
    ];
    let image = poppler(path, "pdftoppm", &args, 6 << 20)?.ok_or_else(invalid)?;
    if !image.starts_with(b"P5") {
        return Err(invalid());
    }
    Ok(image)
}

fn recognize(image: &[u8]) -> io::Result<String> {
    let mut cmd = Command::new("tesseract");
    cmd.args(["stdin", "stdout", "-l", "eng"])
        .env("OMP_THREAD_LIMIT", "1");
    let (status, bytes) = capture(&mut cmd, Some(image), 1 << 20, 30)?;
    if !status.success() {
        return Err(invalid());
    }
    String::from_utf8(bytes).map_err(|_| invalid())
}

pub fn ocr_page(path: &Path, page: usize) -> io::Result<String> {
    recognize(&raster(path, page)?)
}

fn retry(path: &Path, row: &mut Pdf, ocr: usize, cache: &prefetch::Cache) {
    let mut total = row.ocr.iter().map(String::len).sum::<usize>();
    for (i, text) in row.text.split_terminator('\x0c').take(ocr).enumerate() {
        if !text.trim().is_empty() || row.ocr.get(i).is_some_and(|s| !s.trim().is_empty()) {
            continue;
        }
        if row.ocr.len() <= i {
            row.ocr.resize_with(i + 1, String::new)
        }
        match cache.page(path, i + 1) {
            Ok(text) if total + text.len() <= TEXT => {
                total += text.len();
                row.ocr[i] = text
            }
            _ => {
                row.truncated = true;
                break;
            }
        }
    }
}

fn worker() -> io::Result<Option<PathBuf>> {
    if let Some(path) = std::env::var_os("TAO_PAGES") {
        if path.is_empty() {
            return Ok(None);
        }
        let path = PathBuf::from(path);
        if !safe_path(&path) {
            return Err(ErrorKind::InvalidInput.into());
        }
        return Ok(Some(path));
    }
    let bin = std::env::current_exe()?.with_file_name("tao-pages");
    Ok(bin.is_file().then_some(bin))
}

pub fn has_worker() -> bool {
    worker().ok().flatten().is_some_and(|path| path.is_file())
}

pub fn image(path: &Path) -> io::Result<String> {
    if !safe_path(path) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let bin = worker()?.ok_or(ErrorKind::Unsupported)?;
    let mut rows = Vec::new();
    native(&bin, &[path], "image", 1, 1, &mut rows)?;
    rows.pop()
        .and_then(|(mut row, _)| row.ocr.pop())
        .ok_or_else(invalid)
}

pub fn extract(files: &[PathBuf], quick: bool, pages: usize, ocr: usize) -> io::Result<Vec<Pdf>> {
    let bin = worker()?;
    if pages > PAGES
        || ocr > pages
        || quick && (ocr == 0 || bin.is_none())
        || files.iter().any(|p| !safe_path(p))
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    if pages == 0 || files.is_empty() {
        return Ok(vec![Pdf::default(); files.len()]);
    }
    // The native worker accepts at most 256 MiB per input. Send larger
    // files through a seekable descriptor concurrently. Using "-" for a
    // multi-gigabyte input asks Poppler to spool the entire stream in RAM.
    const MAX_NATIVE: u64 = 256 << 20;
    let mut small = Vec::new();
    let mut large = Vec::new();
    let mut rows = vec![Pdf::default(); files.len()];
    let mut retry_native = vec![false; files.len()];
    for (i, path) in files.iter().enumerate() {
        let len = path.symlink_metadata()?.len();
        if len > MAX_NATIVE || bin.is_none() {
            large.push((std::cmp::Reverse(len), i));
        } else {
            if len <= 262144 {
                let bytes = bounded_pdf(path, 262144)?;
                if let Some(doc) = classic::parse(&bytes, 1, pages.min(256), true)
                    && !doc.truncated
                    && !doc.text.trim().is_empty()
                    && (ocr == 0
                        || (!doc
                            .text
                            .split_terminator('\x0c')
                            .take(ocr)
                            .any(|s| s.trim().is_empty())
                            && !bytes.windows(6).any(|w| w == b"/Image")))
                {
                    rows[i] = doc;
                    continue;
                }
            }
            small.push(i);
        }
    }
    large.sort_unstable();
    let cache = prefetch::Cache::default();
    let queue = std::sync::Mutex::new(large.iter());
    thread::scope(|scope| -> io::Result<()> {
        let jobs: Vec<_> = (0..large.len().min(4))
            .map(|_| {
                scope.spawn(|| {
                    let mut completed = Vec::new();
                    while let Some(&(_, id)) = {
                        let mut q = queue.lock().map_err(|_| invalid())?;
                        q.next()
                    } {
                        let mut row = portable(&files[id], 1, pages)?;
                        retry(&files[id], &mut row, ocr, &cache);
                        completed.push((id, row));
                    }
                    Ok::<_, Error>(completed)
                })
            })
            .collect();
        let mut native_rows = Vec::with_capacity(small.len());
        for batch in small.chunks(BATCH) {
            let group = batch
                .iter()
                .map(|&i| files[i].as_path())
                .collect::<Vec<_>>();
            native(
                bin.as_deref().ok_or_else(invalid)?,
                &group,
                if quick { "quick" } else { "pdf" },
                pages,
                ocr,
                &mut native_rows,
            )?;
        }
        for job in jobs {
            for (id, row) in job.join().map_err(|_| invalid())?? {
                rows[id] = row;
            }
        }
        for (&id, (row, done)) in small.iter().zip(native_rows) {
            retry_native[id] = !done;
            rows[id] = row;
        }
        Ok(())
    })?;
    let mut todo: Vec<_> = files
        .iter()
        .zip(&mut rows)
        .enumerate()
        .filter(|(id, _)| retry_native[*id])
        .map(|(_, pair)| pair)
        .filter(|(_, row)| {
            row.text.is_empty()
                || ocr > 0
                    && row.text.trim().is_empty()
                    && row.ocr.iter().all(|s| s.trim().is_empty())
        })
        .collect();
    // The longest scans first, then distribute work dynamically across at most
    // eight single-threaded fallback decoders to keep worst-case resource use bounded.
    todo.sort_unstable_by_key(|(_, row)| std::cmp::Reverse(row.ocr.len()));
    let lanes = todo.len().min(8);
    let queue = std::sync::Mutex::new(todo.into_iter());
    thread::scope(|scope| {
        let mut jobs = Vec::new();
        for _ in 0..lanes {
            jobs.push(scope.spawn(|| {
                loop {
                    let next = queue.lock().map_err(|_| invalid())?.next();
                    let Some((path, row)) = next else { break };
                    if row.text.is_empty() {
                        *row = portable(path, 1, pages)?;
                    }
                    retry(path, row, ocr, &cache);
                }
                Ok::<_, Error>(())
            }));
        }
        for job in jobs {
            job.join().map_err(|_| invalid())??;
        }
        Ok::<_, Error>(())
    })?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_relative_pdf_paths() {
        let err = extract(&[PathBuf::from("scan.pdf")], false, 1, 1).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn capture_handles_backpressure_and_bounds_output() {
        let data = vec![42; 1 << 18];
        let (status, output) =
            capture(&mut Command::new("/bin/cat"), Some(&data), data.len(), 3).unwrap();
        assert!(status.success());
        assert_eq!(output, data);
        let err = capture(&mut Command::new("/bin/cat"), Some(&data), 10, 3).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn decoder_timeout_is_an_error() {
        let cmd = &mut Command::new("/bin/sleep");
        let err = capture(cmd.arg("2"), None, 10, 0).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
    }
}
