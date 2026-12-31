//! Analyzers, languages, typed filters, a text over chosen fields and `analyze` through the client,
//! against a three-partition cluster.

mod support;

use rations_client::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Term, Tokenizer};
use rations_client::{
    Client, ClientConfig, FieldFilter, IndexDefinition, IndexField, SearchOptions, TextQuery,
};
use support::cluster;
use tonic::Code;

async fn client() -> Client {
    let pods = cluster(3).await;
    Client::connect(ClientConfig::new(pods.iter().map(ToString::to_string)))
        .await
        .unwrap()
}

fn builtin(name: &str) -> AnalyzerRef {
    AnalyzerRef::Builtin(name.to_owned())
}

fn prefixes() -> AnalyzerDef {
    AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 2, max: 6 },
        filters: vec![Filter::Lowercase],
    }
}

fn one_of(field: &str, value: &str) -> FieldFilter {
    FieldFilter::Tag {
        field: field.to_owned(),
        values: vec![value.to_owned()],
    }
}

fn price(min: &str, max: &str) -> FieldFilter {
    FieldFilter::Range {
        field: "price".to_owned(),
        min: min.to_owned(),
        max: max.to_owned(),
    }
}

fn words(words: &str, fields: &[&str]) -> TextQuery {
    TextQuery {
        words: words.to_owned(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..TextQuery::default()
    }
}

/// The keys a search finds, sorted.
async fn find(client: &Client, index: &str, query: &str, options: SearchOptions) -> Vec<String> {
    let found = client.search(index, query, &options).await.unwrap();
    let mut keys: Vec<String> = found.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    keys
}

/// The indexes of the acceptance cases: `goods` with a custom analyzer, `texts` with languages.
async fn seed(client: &Client) {
    let goods = IndexDefinition::new("goods")
        .prefix("g:")
        .analyzer("prefixes", prefixes())
        .field(IndexField::tag("brand"))
        .field(IndexField::tag("color"))
        .field(IndexField::numeric("price").sortable())
        .field(IndexField::text("category"))
        .field(IndexField::text("description"))
        .field(IndexField::text("title").analyzer("prefixes"));
    client.create_index(&goods).await.unwrap();
    for (i, (brand, color, category, description)) in [
        ("x", "y", "shoe", "of leather"),
        ("x", "y", "sport", "red shoes"),
        ("x", "z", "shoes", "blue"),
        ("w", "y", "shoes", "green"),
        ("x", "y", "hats", "warm"),
        ("a|b", "y", "shoes", "white"),
    ]
    .into_iter()
    .enumerate()
    {
        let price = i.to_string();
        let fields = [
            ("brand", brand.as_bytes()),
            ("color", color.as_bytes()),
            ("category", category.as_bytes()),
            ("description", description.as_bytes()),
            ("title", b"Search"),
            ("price", price.as_bytes()),
        ];
        client.hash_set(&format!("g:{i}"), &fields).await.unwrap();
    }
    let texts = IndexDefinition::new("texts")
        .prefix("t:")
        .field(IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]));
    client.create_index(&texts).await.unwrap();
    let both = [
        ("description.en", &b"running shoes"[..]),
        ("description.es", b"zapatillas para correr"),
    ];
    client.hash_set("t:1", &both).await.unwrap();
    let spanish = [("description.es", &b"shoes para correr"[..])];
    client.hash_set("t:2", &spanish).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_acceptance_cases_over_the_client() {
    let client = client().await;
    seed(&client).await;
    let options = SearchOptions::new;

    // Two tags, and a text in two of the fields, read as English.
    let tags = || options().filters(vec![one_of("brand", "x"), one_of("color", "y")]);
    let asked = |analyzer: &str| TextQuery {
        analyzer: Some(builtin(analyzer)),
        ..words("shoes", &["category", "description"])
    };
    let english = tags().text(asked("english"));
    assert_eq!(find(&client, "goods", "", english).await, ["g:0", "g:1"]);
    let query = "@brand:{x} @color:{y} @category|description:(shoes)";
    assert_eq!(
        find(&client, "goods", query, options()).await,
        ["g:0", "g:1"]
    );
    let standard = tags().text(asked("standard"));
    assert_eq!(find(&client, "goods", "", standard).await, ["g:1"]);
    // A second call adds its filters, and the query string holds as well.
    let narrowed = tags().filters(vec![price("-inf", "(4")]);
    let found = find(&client, "goods", "@description:(red | warm)", narrowed).await;
    assert_eq!(found, ["g:1"]);
    // A value is data, not query syntax.
    let literal = options().filters(vec![one_of("brand", "a|b")]);
    assert_eq!(find(&client, "goods", "", literal).await, ["g:5"]);

    // The custom analyzer: the start of a word finds it, another part of it does not.
    let title = |text: &str| options().text(words(text, &["title"]));
    assert_eq!(find(&client, "goods", "", title("sea")).await.len(), 6);
    assert!(find(&client, "goods", "", title("arc")).await.is_empty());

    // The languages of a field.
    for (language, expected) in [
        (Some("en"), &["t:1"][..]),
        (Some("es"), &["t:2"]),
        (None, &["t:1", "t:2"]),
    ] {
        let text = TextQuery {
            language: language.map(str::to_owned),
            ..words("shoes", &["description"])
        };
        let found = find(&client, "texts", "", options().text(text)).await;
        assert_eq!(found, expected, "{language:?}");
    }

    // A bound that is no number does not leave the client; a field the index lacks is refused.
    for bad in [price("ten", "+inf"), one_of("nothing", "x")] {
        let options = options().filters(vec![bad]);
        let error = client.search("goods", "", &options).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analyze_gives_the_terms_of_every_kind_of_analyzer() {
    let client = client().await;
    seed(&client).await;
    let term = |text: &str, position, start, end| Term {
        text: text.as_bytes().to_vec(),
        position,
        start,
        end,
    };
    let terms = client.analyze(builtin("english"), b"the red shoes").await;
    let expected = [
        term("red", 0, 4, 7),
        term("shoes", 1, 8, 13),
        term("+shoe", 1, 8, 13),
    ];
    assert_eq!(terms.unwrap(), expected);

    let of_index = |index: &str, name: &str| AnalyzerRef::Index {
        index: index.to_owned(),
        name: name.to_owned(),
    };
    let texts = |terms: Vec<Term>| -> Vec<String> {
        let texts = terms.into_iter().map(|t| String::from_utf8(t.text));
        texts.collect::<Result<_, _>>().unwrap()
    };
    let terms = client.analyze(of_index("goods", "prefixes"), b"Sear").await;
    assert_eq!(texts(terms.unwrap()), ["se", "sea", "sear"]);

    let stems = vec![
        Filter::Lowercase,
        Filter::EnglishStopwords,
        Filter::EnglishStem,
    ];
    let pattern = |p: &str| p.to_owned();
    for (tokenizer, filters, text, expected) in [
        (
            Tokenizer::Standard,
            stems,
            "The Shoes",
            &["shoes", "+shoe"][..],
        ),
        (Tokenizer::Keyword, vec![], "A b", &["A b"]),
        (
            Tokenizer::Ngram { min: 2, max: 3 },
            vec![],
            "abc",
            &["ab", "bc", "abc"],
        ),
        (
            Tokenizer::RegexSplit {
                pattern: pattern("[-_]+"),
            },
            vec![],
            "a-b_c",
            &["a", "b", "c"],
        ),
        (
            Tokenizer::RegexCapture {
                pattern: pattern(r"(\w+)@(\w+)"),
                group: 2,
            },
            vec![],
            "me@home you@work",
            &["home", "work"],
        ),
    ] {
        let inline = AnalyzerRef::Inline(AnalyzerDef { tokenizer, filters });
        let terms = client.analyze(inline, text.as_bytes()).await;
        assert_eq!(texts(terms.unwrap()), expected, "{text}");
    }

    for (analyzer, code) in [
        (builtin("klingon"), Code::InvalidArgument),
        (of_index("goods", "nothing"), Code::InvalidArgument),
        (of_index("nothing", "prefixes"), Code::NotFound),
    ] {
        let error = client.analyze(analyzer, b"a").await.unwrap_err();
        assert_eq!(error.code(), code, "{error}");
    }
}

/// Each language finds another form of a word, and one field can hold several.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_with_other_languages_finds_other_forms() {
    let client = client().await;
    let languages = [("es", "spanish"), ("tr", "turkish"), ("zh", "chinese")];
    let index = IndexDefinition::new("shop")
        .prefix("s:")
        .field(IndexField::text("title").analyzer("spanish"))
        .field(IndexField::text("text").languages(&languages));
    client.create_index(&index).await.unwrap();
    for (key, field, value) in [
        ("s:1", "title", "¿Los zapatos rojos?"),
        ("s:2", "text.es", "Zapatos de cuero"),
        ("s:3", "text.tr", "Kitaplar"),
        ("s:4", "text.zh", "我来到北京清华大学"),
    ] {
        let pairs = [(field, value.as_bytes())];
        client.hash_set(key, &pairs).await.unwrap();
    }
    for (query, expected) in [
        ("@title:zapato", &["s:1"][..]),
        ("zapato", &["s:1", "s:2"]),
        ("@text.tr:kitap", &["s:3"]),
        ("@text.zh:大学", &["s:4"]),
        // A stopword is not looked for, and only a Spanish field cuts a Spanish word.
        ("@title:(los zapato)", &["s:1"]),
        ("@text.tr:zapato", &[]),
    ] {
        let found = find(&client, "shop", query, SearchOptions::new()).await;
        assert_eq!(found, expected, "{query}");
    }
}

/// The pages of a text with filters are the one long page, and a token is of its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_is_paged_with_tokens() {
    let client = client().await;
    seed(&client).await;
    let asked = |analyzer: &str| {
        let text = TextQuery {
            analyzer: Some(builtin(analyzer)),
            ..words("shoes", &["category", "description"])
        };
        SearchOptions::new()
            .filters(vec![price("-inf", "+inf")])
            .text(text)
            .with_scores()
    };
    let whole = client.search("goods", "", &asked("english")).await.unwrap();
    assert_eq!(whole.total, 5);
    let (mut paged, mut token) = (Vec::new(), None);
    loop {
        let mut options = asked("english").limit(0, 2).with_page_token();
        if let Some(token) = &token {
            options = options.after(token);
            let other = asked("standard").limit(0, 2).after(token);
            let error = client.search("goods", "", &other).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        }
        let page = client.search("goods", "", &options).await.unwrap();
        paged.extend(page.documents);
        token = page.page_token;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(paged, whole.documents);
}

/// What the server limits is refused as a wrong argument, and what is just inside is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_edges_of_texts_and_definitions() {
    let client = client().await;
    seed(&client).await;
    let filters = |n| {
        AnalyzerRef::Inline(AnalyzerDef {
            tokenizer: Tokenizer::Standard,
            filters: vec![Filter::Lowercase; n],
        })
    };
    let grams = AnalyzerRef::Inline(AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 1, max: 15 },
        filters: vec![],
    });
    // A text is bytes, and one of them may be no UTF-8.
    let terms = client.analyze(builtin("keyword"), &[0xff, 0, b'a']).await;
    assert_eq!(terms.unwrap()[0].text, [0xff, 0, b'a']);
    assert!(client.analyze(filters(16), b"").await.unwrap().is_empty());
    let longest = client.analyze(builtin("keyword"), &[b'a'; 65_536]).await;
    assert_eq!(longest.unwrap()[0].end, 65_536);
    // Words short enough to be cut into grams to their end.
    let long = "abcdefghij ".repeat(5500);
    for (what, result) in [
        ("17 filters", client.analyze(filters(17), b"a").await),
        (
            "over 64 KiB",
            client.analyze(builtin("keyword"), &[b'a'; 65_537]).await,
        ),
        (
            "a large answer",
            client.analyze(grams, long.as_bytes()).await,
        ),
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{what}: {error}");
    }

    let language = |language: &str| TextQuery {
        language: Some(language.to_owned()),
        ..words("shoes", &["description"])
    };
    let no_values = FieldFilter::Tag {
        field: "brand".to_owned(),
        values: vec![],
    };
    for (what, index, options) in [
        (
            "an empty language",
            "texts",
            SearchOptions::new().text(language("")),
        ),
        (
            "an unknown language",
            "texts",
            SearchOptions::new().text(language("de")),
        ),
        (
            "no value",
            "goods",
            SearchOptions::new().filters(vec![no_values]),
        ),
        (
            "a bound that is NaN",
            "goods",
            SearchOptions::new().filters(vec![price("nan", "+inf")]),
        ),
        (
            "words over 4 KiB",
            "goods",
            SearchOptions::new().text(words(&"a".repeat(4097), &["category"])),
        ),
    ] {
        let error = client.search(index, "", &options).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{what}: {error}");
    }
    // A later text replaces an earlier one whole, its language too.
    let replaced = SearchOptions::new()
        .text(language("en"))
        .text(words("shoes", &["description"]));
    assert_eq!(find(&client, "texts", "", replaced).await, ["t:1", "t:2"]);
}
