//! "Did you mean" suggestions for names a user typed: streams, sources,
//! tables, models.

/// The candidate closest to `input` by edit distance, when it is close enough
/// to be a likely typo rather than a different name.
pub fn closest<'a>(input: &str, candidates: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    let limit = (input.chars().count() / 3).max(2);
    candidates
        .into_iter()
        .map(|c| (distance(input, c), c))
        .filter(|(d, _)| *d <= limit)
        .min_by_key(|(d, _)| *d)
        .map(|(_, c)| c)
}

/// Levenshtein distance over characters.
fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    // One row of the edit matrix without its first cell, which is always the
    // number of characters of `a` read so far.
    let mut row: Vec<usize> = (1..=b.len()).collect();
    let mut read = 0;
    for ca in a.chars() {
        let mut diagonal = read;
        read += 1;
        let mut left = read;
        for (cb, cell) in b.iter().zip(row.iter_mut()) {
            let above = *cell;
            left = (diagonal + usize::from(ca != *cb)).min(left + 1).min(above + 1);
            diagonal = above;
            *cell = left;
        }
    }
    row.last().copied().unwrap_or(read)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggests_typos_not_strangers() {
        let tables = ["organizations", "organization_memberships", "users"];
        assert_eq!(closest("organisations", tables), Some("organizations"));
        assert_eq!(closest("user", tables), Some("users"));
        assert_eq!(closest("invoices", tables), None);
        assert_eq!(distance("", "abc"), 3);
        assert_eq!(distance("kitten", "sitting"), 3);
    }
}
