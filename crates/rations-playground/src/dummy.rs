//! A deterministic generator of fake product records for `load`, the collection of the failure
//! tests ([`crate::data`]). The same seed and key number always give the same record, so a seed can
//! be repeated and a record can be regenerated.
//!
//! The word lists are small on purpose, so group-by has something to show: 10 categories,
//! 30 brands, 8 colours and 15 countries. `price`, `stock`, `rating` and `created_at` have
//! many distinct values (high cardinality).

/// The collection of the load. Indexes and collections share one namespace, so an index of the user
/// cannot have this name while the load exists.
pub const COLLECTION: &str = "load";

/// The text fields of a product, in schema order.
pub const TEXT_FIELDS: [&str; 4] = ["category", "brand", "color", "country"];

/// The numeric fields of a product, in schema order.
pub const NUMERIC_FIELDS: [&str; 4] = ["price", "stock", "rating", "created_at"];

/// The 10 categories.
pub const CATEGORIES: [&str; 10] = [
    "books",
    "electronics",
    "garden",
    "toys",
    "clothing",
    "sports",
    "kitchen",
    "beauty",
    "music",
    "tools",
];

/// The 30 brands (a few much more common than the rest).
pub const BRANDS: [&str; 30] = [
    "acme", "zenix", "orbit", "nimbus", "vertex", "lumen", "pioneer", "solstice", "cobalt",
    "juniper", "atlas", "helix", "kestrel", "mosaic", "nova", "onyx", "paragon", "quill", "ripple",
    "summit", "tandem", "umbra", "vireo", "willow", "xenon", "yonder", "zephyr", "arbor",
    "borealis", "cinder",
];

/// The 8 colours.
pub const COLORS: [&str; 8] = [
    "red", "blue", "green", "black", "white", "yellow", "orange", "purple",
];

/// The 15 countries (ISO codes).
pub const COUNTRIES: [&str; 15] = [
    "US", "DE", "FR", "GB", "JP", "CN", "IN", "BR", "CA", "AU", "ES", "IT", "MX", "NL", "SE",
];

/// The words a product's comma-separated `tags` are drawn from.
pub const TAGS: [&str; 20] = [
    "new",
    "sale",
    "eco",
    "premium",
    "gift",
    "limited",
    "bestseller",
    "clearance",
    "handmade",
    "imported",
    "bundle",
    "outdoor",
    "kids",
    "office",
    "travel",
    "compact",
    "wireless",
    "organic",
    "classic",
    "smart",
];

/// First second of `created_at` (2020-01-01 UTC).
const CREATED_FROM: u64 = 1_577_836_800;
/// Width of the `created_at` range: about six and a half years.
const CREATED_SPAN: u64 = 205_000_000;

/// One generated record: its key and its fields as text (numbers in decimal text, as the
/// gRPC API takes them).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Product {
    /// The key, `p-<n>`.
    pub key: String,
    /// The fields in schema order: text fields first, then numeric ones.
    pub fields: Vec<(&'static str, String)>,
}

/// A small, fast, seedable random number generator (SplitMix64).
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// A generator that gives the same numbers for the same seed.
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// A generator for one purpose: `seed` combined with up to two more numbers.
    pub fn derived(seed: u64, a: u64, b: u64) -> Self {
        let mut rng = Self(seed ^ 0x9E37_79B9_7F4A_7C15);
        rng.0 ^= a.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let _ = rng.next_u64();
        rng.0 ^= b.wrapping_mul(0x94D0_49BB_1331_11EB);
        let _ = rng.next_u64();
        rng
    }

    /// The next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n` (`n` of 0 gives 0).
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }

    /// A number in `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        // 53 random bits, exactly representable.
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// The key of record `n`.
pub fn key_of(n: u64) -> String {
    format!("p-{n}")
}

/// Record `n` of the data set `seed`.
pub fn product(seed: u64, n: u64) -> Product {
    product_version(seed, n, 0)
}

/// Record `n` as it looks after the `version`-th change (version 0 is [`product`]). Used by
/// the churn to change random records.
pub fn product_version(seed: u64, n: u64, version: u64) -> Product {
    let mut rng = Rng::derived(seed, n, version);
    let category = CATEGORIES[rng.below(10) as usize];
    // The smaller of two draws: the first brands are much more common.
    let brand = BRANDS[rng.below(30).min(rng.below(30)) as usize];
    let color = COLORS[rng.below(8) as usize];
    let country = COUNTRIES[rng.below(15) as usize];
    let tag_count = 1 + rng.below(4) as usize;
    let mut tags: Vec<&str> = Vec::with_capacity(tag_count);
    while tags.len() < tag_count {
        let tag = TAGS[rng.below(20) as usize];
        if !tags.contains(&tag) {
            tags.push(tag);
        }
    }
    // Roughly log-normal: the exponential of a sum of twelve uniforms (about normal).
    let normal: f64 = (0..12).map(|_| rng.unit()).sum::<f64>() - 6.0;
    let price = (3.5 + normal).exp().clamp(0.5, 9_999.99);
    let stock = (rng.unit() * rng.unit() * 5_000.0) as u64;
    let rating = 1.0 + (rng.unit() + rng.unit()) * 2.0;
    let created_at = CREATED_FROM + rng.below(CREATED_SPAN);
    Product {
        key: key_of(n),
        fields: vec![
            ("category", category.to_owned()),
            ("brand", brand.to_owned()),
            ("color", color.to_owned()),
            ("country", country.to_owned()),
            ("tags", tags.join(",")),
            ("price", format!("{price:.2}")),
            ("stock", stock.to_string()),
            ("rating", format!("{rating:.1}")),
            ("created_at", created_at.to_string()),
        ],
    }
}

/// The schema of `load` as (name, field type) pairs, in schema order.
pub fn schema() -> Vec<(&'static str, rations_server::pb::FieldType)> {
    use rations_server::pb::FieldType;

    TEXT_FIELDS
        .iter()
        .map(|f| (*f, FieldType::Text))
        .chain([("tags", FieldType::Tag)])
        .chain(NUMERIC_FIELDS.iter().map(|f| (*f, FieldType::Numeric)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn the_same_seed_gives_the_same_records() {
        for n in [0, 1, 99, 123_456] {
            assert_eq!(product(7, n), product(7, n));
        }
        assert_ne!(product(7, 5), product(8, 5));
        assert_ne!(product(7, 5), product(7, 6));
        assert_ne!(product_version(7, 5, 1), product(7, 5));
        assert_eq!(product(7, 5).key, "p-5");
    }

    #[test]
    fn word_lists_have_the_sizes_the_spec_wants() {
        let mut categories = BTreeSet::new();
        let mut brands = BTreeSet::new();
        let mut colors = BTreeSet::new();
        let mut countries = BTreeSet::new();
        let mut prices = BTreeSet::new();
        for n in 0..20_000 {
            let p = product(1, n);
            let get = |name: &str| p.fields.iter().find(|f| f.0 == name).unwrap().1.clone();
            categories.insert(get("category"));
            brands.insert(get("brand"));
            colors.insert(get("color"));
            countries.insert(get("country"));
            prices.insert(get("price"));
        }
        assert_eq!(categories.len(), 10);
        assert_eq!(brands.len(), 30);
        assert_eq!(colors.len(), 8);
        assert_eq!(countries.len(), 15);
        assert!(prices.len() > 3_000, "price has high cardinality");
    }

    #[test]
    fn values_are_in_range_and_in_schema_order() {
        for n in 0..2_000 {
            let p = product(3, n);
            let names: Vec<&str> = p.fields.iter().map(|f| f.0).collect();
            let expected: Vec<&str> = schema().iter().map(|f| f.0).collect();
            assert_eq!(names, expected);
            let num = |name: &str| -> f64 {
                p.fields
                    .iter()
                    .find(|f| f.0 == name)
                    .unwrap()
                    .1
                    .parse()
                    .unwrap()
            };
            assert!((0.5..=9_999.99).contains(&num("price")));
            assert!((0.0..=5_000.0).contains(&num("stock")));
            assert!((1.0..=5.0).contains(&num("rating")));
            let created = num("created_at") as u64;
            assert!((CREATED_FROM..CREATED_FROM + CREATED_SPAN).contains(&created));
            let tags = &p.fields[4].1;
            let parts: Vec<&str> = tags.split(',').collect();
            assert!((1..=4).contains(&parts.len()));
            assert!(parts.iter().all(|t| TAGS.contains(t)));
        }
    }

    #[test]
    fn rng_is_reproducible() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        assert_eq!(a.next_u64(), b.next_u64());
        assert!((0.0..1.0).contains(&a.unit()));
        assert_eq!(Rng::new(1).below(0), 0);
    }
}
