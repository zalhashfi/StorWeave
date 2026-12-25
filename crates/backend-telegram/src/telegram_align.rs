//! MTProto `upload.getFile` alignment rules: offset must be a multiple of 4 KiB
//! and `limit` must be a multiple of 4 KiB in `4096..=512 KiB`.

/// Minimum `upload.getFile` limit (4 KiB).
pub const ALIGN: u64 = 4096;

/// Maximum `upload.getFile` limit (512 KiB).
pub const MAX_LIMIT: u64 = 512 * 1024;

/// A single aligned `upload.getFile` range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlignedRange {
    pub offset: u64,
    pub limit: u32,
}

impl AlignedRange {
    /// True when this range satisfies Telegram's alignment rules.
    pub fn is_valid(&self) -> bool {
        self.offset % ALIGN == 0
            && self.limit as u64 % ALIGN == 0
            && (self.limit as u64) >= ALIGN
            && (self.limit as u64) <= MAX_LIMIT
    }
}

/// Split a logical read `(offset, len)` into a sequence of valid `getFile`
/// requests covering exactly those bytes. Every request offset is a multiple of
/// 4 KiB; the caller trims the first/last chunk to the requested window.
pub fn align_read(offset: u64, len: u64) -> Vec<AlignedRange> {
    if len == 0 {
        return Vec::new();
    }
    let first = offset - (offset % ALIGN);
    let end = offset + len;
    let mut cursor = first;
    let mut out = Vec::new();
    while cursor < end {
        let remaining = end - cursor;
        let limit = remaining.min(MAX_LIMIT).div_ceil(ALIGN) * ALIGN;
        out.push(AlignedRange {
            offset: cursor,
            limit: limit as u32,
        });
        cursor += limit;
    }
    out
}

/// Trim an aligned chunk fetched at `range.offset` down to the logical window
/// `(offset, len)`.
pub fn trim_chunk(range: AlignedRange, chunk: &[u8], offset: u64, len: u64) -> Vec<u8> {
    let logical_end = offset + len;
    let chunk_start = range.offset;
    let chunk_end = range.offset + chunk.len() as u64;
    let start = offset.max(chunk_start);
    let end = logical_end.min(chunk_end);
    if start >= end {
        return Vec::new();
    }
    let from = (start - chunk_start) as usize;
    let to = (end - chunk_start) as usize;
    chunk[from..to.min(chunk.len())].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_offsets_and_limits() {
        for (offset, len) in [(0, 100), (1, 10), (4095, 2), (4096, 4096), (1_000_000, 3_000_000)] {
            let ranges = align_read(offset, len);
            assert!(!ranges.is_empty());
            for r in &ranges {
                assert!(r.is_valid(), "{r:?}");
            }
            let covered: u64 = ranges.iter().map(|r| r.limit as u64).sum();
            let first = ranges.first().unwrap().offset;
            assert!(first <= offset);
            assert!(first + covered >= offset + len);
        }
    }

    #[test]
    fn zero_len_is_empty() {
        assert!(align_read(100, 0).is_empty());
    }

    #[test]
    fn trim_recovers_requested_window() {
        // Ask for bytes 5..15, served by the aligned range starting at 0.
        let ranges = align_read(5, 10);
        assert_eq!(ranges.len(), 1);
        let chunk: Vec<u8> = (0u32..4096).map(|i| (i % 251) as u8).collect();
        let got = trim_chunk(ranges[0], &chunk, 5, 10);
        assert_eq!(got, chunk[5..15].to_vec());
    }

    #[test]
    fn large_read_splits_at_max_limit() {
        let ranges = align_read(0, MAX_LIMIT * 2 + 1);
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges[0].limit as u64, MAX_LIMIT);
        assert_eq!(ranges[1].limit as u64, MAX_LIMIT);
        assert_eq!(ranges[2].limit as u64, ALIGN);
    }
}
