//! Process CPU time and resident memory on Linux, from a single read of `/proc/PID/stat`.

use super::Sample;

pub(super) fn read(pid: u32) -> Option<Sample> {
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    parse(&stat, rustix::param::clock_ticks_per_second(), rustix::param::page_size() as u64)
}

fn parse(stat: &[u8], ticks_per_second: u64, page_size: u64) -> Option<Sample> {
    // The parenthesized process name may contain whitespace, `)`, or non-UTF-8 bytes.
    let end = stat.iter().rposition(|b| *b == b')')?;
    let fields = std::str::from_utf8(stat.get(end + 1..)?).ok()?.split_ascii_whitespace();
    let mut fields = fields.skip(11); // starts at field 3 (state); skip to field 14 (utime)
    let user: u64 = fields.next()?.parse().ok()?;
    let system: u64 = fields.next()?.parse().ok()?;
    let born = fields.nth(6)?.parse().ok()?; // field 22 (starttime)
    let resident_pages: u64 = fields.nth(1)?.parse().ok()?; // field 24 (rss)
    let cpu = (user as f64 + system as f64) / ticks_per_second as f64;
    Some(Sample { born, cpu, rss: resident_pages.saturating_mul(page_size) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cpu_and_resident_pages_even_with_an_odd_process_name() {
        let stat = b"28 (a ) \xff b) S 1 2 3 4 5 6 7 8 9 10 100 50 0 0 0 0 0 0 400 99999 42 13";
        let sample = parse(stat, 100, 4096).unwrap();
        assert_eq!((sample.born, sample.cpu, sample.rss), (400, 1.5, 42 * 4096));
        assert!(parse(b"28 (dead)", 100, 4096).is_none());
    }
}
