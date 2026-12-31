//! Optional native worker prelude. Empty pages can be sent to the secondary
//! recognizer during decoding. Hints never name files and never replace text.
//! Missing hints, failed jobs or an older worker use the normal retry path.
use super::{invalid, raster, recognize};
use std::io::{self, BufRead};
use std::path::Path;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::thread;

// Compare the entire losslessly compressed raster, not just a fingerprint.
// The first owner performs OCR outside the lock. Concurrent exact duplicates
// await the same OnceLock. No page data survives the batch.
type Ticket = Arc<OnceLock<Option<String>>>;

#[derive(Default)]
pub(super) struct Cache(Mutex<Vec<(Box<[u8]>, Ticket)>>);

impl Cache {
    fn ticket(&self, image: &[u8]) -> io::Result<Ticket> {
        let bytes = zstd::bulk::compress(image, 1)?.into_boxed_slice();
        let mut entries = self.0.lock().map_err(|_| invalid())?;
        if let Some((_, ticket)) = entries.iter().find(|(key, _)| *key == bytes) {
            return Ok(ticket.clone());
        }
        let ticket = Ticket::default();
        let size = entries.iter().map(|(key, _)| key.len()).sum::<usize>() + bytes.len();
        if entries.len() < 256 && size <= 64 << 20 {
            entries.push((bytes, ticket.clone()));
        }
        Ok(ticket)
    }
    pub fn page(&self, path: &Path, page: usize) -> io::Result<String> {
        let image = raster(path, page)?;
        let ticket = self.ticket(&image)?;
        ticket
            .get_or_init(|| recognize(&image).ok())
            .clone()
            .ok_or_else(invalid)
    }
}

pub(super) struct Plan<'a> {
    pub files: &'a [&'a Path],
    pub ocr: usize,
    pub ready: &'a mut Vec<Vec<String>>,
}

impl Plan<'_> {
    pub fn run(self, input: &mut impl BufRead, json: &mut Vec<u8>) -> io::Result<()> {
        if input.fill_buf()?.first() != Some(&b'!') {
            input.read_to_end(json)?;
            return Ok(());
        }
        let (tx, rx) = mpsc::channel::<(usize, usize)>();
        let rx = Mutex::new(rx);
        let budget = AtomicUsize::new(16 << 20);
        let cache = Cache::default();
        let mut results = vec![Vec::new(); self.files.len()];
        thread::scope(|scope| -> io::Result<()> {
            let mut workers = Vec::new();
            for _ in 0..6 {
                workers.push(scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let event = rx.lock().map_err(|_| invalid())?.recv();
                        let Ok((id, page)) = event else { break };
                        if let Ok(text) = cache.page(self.files[id], page + 1)
                            && budget
                                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                    n.checked_sub(text.len())
                                })
                                .is_ok()
                        {
                            done.push((id, page, text))
                        }
                    }
                    Ok::<_, io::Error>(done)
                }));
            }
            // Drop the sender before joining, including on malformed output.
            enqueue(input, tx, self.ocr, &mut results)?;
            // Drain the final JSON before waiting for outstanding recognizers,
            // so the native worker never blocks on a full pipe.
            input.read_to_end(json)?;
            for worker in workers {
                for (id, page, text) in worker.join().map_err(|_| invalid())?? {
                    results[id][page] = Some(text);
                }
            }
            Ok(())
        })?;
        for row in results {
            self.ready.push(
                row.into_iter()
                    .collect::<Option<Vec<String>>>()
                    .unwrap_or_default(),
            );
        }
        Ok(())
    }
}

fn enqueue(
    input: &mut impl BufRead,
    tx: mpsc::Sender<(usize, usize)>,
    ocr: usize,
    results: &mut [Vec<Option<String>>],
) -> io::Result<()> {
    let mut seen = vec![false; results.len()];
    let mut remaining = 512;
    while input.fill_buf()?.first() == Some(&b'!') {
        let mut line = String::new();
        std::io::Read::take(&mut *input, 24).read_line(&mut line)?;
        let (id, n) = line
            .strip_prefix('!')
            .and_then(|s| s.strip_suffix('\n'))
            .and_then(|s| s.split_once(':'))
            .ok_or_else(invalid)?;
        let id = id.parse::<usize>().map_err(|_| invalid())?;
        let n = n.parse::<usize>().map_err(|_| invalid())?;
        let used = seen.get_mut(id).ok_or_else(invalid)?;
        if *used || n == 0 || n > ocr {
            return Err(invalid());
        }
        *used = true;
        if n > remaining {
            continue;
        }
        remaining -= n;
        results[id] = vec![None; n];
        for page in 0..n {
            tx.send((id, page)).map_err(|_| invalid())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shares_only_identical_rasters() {
        let cache = Cache::default();
        let x = cache.ticket(b"abc").unwrap();
        let y = cache.ticket(b"abd").unwrap();
        let z = cache.ticket(b"abc").unwrap();
        assert!(Arc::ptr_eq(&x, &z));
        assert!(!Arc::ptr_eq(&x, &y));
    }
    #[test]
    fn hints_are_bounded_order_independent_and_leave_json_untouched() {
        let mut data = &b"!2:1\n!0:2\n[{}]"[..];
        let (tx, rx) = mpsc::channel();
        let mut slots = vec![Vec::new(); 3];
        enqueue(&mut data, tx, 2, &mut slots).unwrap();
        assert_eq!(data, b"[{}]");
        assert_eq!(rx.into_iter().collect::<Vec<_>>(), [(2, 0), (0, 0), (0, 1)]);
        assert_eq!(slots[0].len(), 2);
        assert_eq!(slots[2].len(), 1);
    }
    #[test]
    fn malformed_hints_do_not_terminate_the_worker_pool_abnormally() {
        for hint in [
            "!0:2\n",
            "!0:0\n",
            "!1:1\n",
            "!0:1\n!0:1\n",
            "!0:1",
            "!../../x:1\n",
            "!99:1\n",
        ] {
            let mut ready = Vec::new();
            let plan = Plan {
                files: &[Path::new("relative")],
                ocr: 1,
                ready: &mut ready,
            };
            assert!(plan.run(&mut hint.as_bytes(), &mut Vec::new()).is_err());
            assert!(ready.is_empty());
        }
    }
}
