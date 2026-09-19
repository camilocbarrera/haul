//! Block-range partitioning for full loads. `ctid` ranges work for any heap
//! table regardless of key type, and each range is one independent scan.

/// Postgres default block size. Discovery reports bytes of the main fork, so
/// `bytes / BLOCK_SIZE` is the block count.
pub const BLOCK_SIZE: u64 = 8192;

/// Smallest partition worth a dedicated connection, in blocks (1 MB).
pub const MIN_BLOCKS_PER_PARTITION: u64 = 128;

/// A half-open range of heap blocks. `end` of `None` means "to the end of the
/// table", which also catches blocks added while the load runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CtidRange {
    /// First block in the range.
    pub start: u64,
    /// The block the range stops before. None reads to the end of the table.
    pub end: Option<u64>,
}

impl CtidRange {
    /// SQL predicate selecting rows whose tuple id falls in the range.
    pub fn predicate(&self) -> String {
        match self.end {
            Some(end) => format!("ctid >= '({},0)'::tid AND ctid < '({},0)'::tid", self.start, end),
            None => format!("ctid >= '({},0)'::tid", self.start),
        }
    }
}

/// Splits `blocks` into at most `partitions` ranges. Returns a single unbounded
/// range when the table is too small to be worth splitting.
pub fn ranges(blocks: u64, partitions: usize) -> Vec<CtidRange> {
    let count = partitions.max(1);
    let partitions = count as u64;
    if partitions == 1 || blocks < partitions * MIN_BLOCKS_PER_PARTITION {
        return vec![CtidRange { start: 0, end: None }];
    }
    let size = blocks.div_ceil(partitions);
    let mut out = Vec::with_capacity(count);
    let mut start = 0;
    for i in 0..partitions {
        let last = i == partitions - 1;
        let end = if last { None } else { Some(start + size) };
        out.push(CtidRange { start, end });
        start += size;
    }
    out
}

/// Blocks in a table given its main-fork size in bytes.
pub fn blocks_for_bytes(bytes: i64) -> u64 {
    u64::try_from(bytes).unwrap_or(0).div_ceil(BLOCK_SIZE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_tables_are_not_split() {
        assert_eq!(ranges(100, 4), vec![CtidRange { start: 0, end: None }]);
        assert_eq!(ranges(100_000, 1).len(), 1);
    }

    #[test]
    fn large_tables_split_with_an_open_tail() {
        let r = ranges(1000, 4);
        assert_eq!(r.len(), 4);
        assert_eq!(
            r[0],
            CtidRange {
                start: 0,
                end: Some(250)
            }
        );
        assert_eq!(r[3], CtidRange { start: 750, end: None });
        assert_eq!(r[0].predicate(), "ctid >= '(0,0)'::tid AND ctid < '(250,0)'::tid");
        assert_eq!(r[3].predicate(), "ctid >= '(750,0)'::tid");
    }

    #[test]
    fn bytes_round_up_to_blocks() {
        assert_eq!(blocks_for_bytes(0), 0);
        assert_eq!(blocks_for_bytes(8192), 1);
        assert_eq!(blocks_for_bytes(8193), 2);
    }
}
