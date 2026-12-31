//! Texts in Spanish and Japanese, for the fields with the analyzers of these languages. As in [`super::words`],
//! the words repeat and have several forms, so a search shows what the analyzer does.

use super::pick;
use crate::dummy::Rng;

/// A language that the generator writes, named by its analyzer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Language {
    Spanish,
    Japanese,
}

/// Things with their article, in the singular and the plural.
const THINGS_ES: [&str; 14] = [
    "el zapato rojo",
    "los zapatos rojos",
    "la camisa blanca",
    "las camisas blancas",
    "el libro usado",
    "los libros usados",
    "la lámpara pequeña",
    "las lámparas pequeñas",
    "la mesa nueva",
    "las mesas nuevas",
    "el reloj antiguo",
    "los relojes antiguos",
    "la flor amarilla",
    "las flores amarillas",
];

/// What is done with a thing, in several forms of the same verbs.
const VERBS_ES: [&str; 8] = [
    "compramos",
    "compré",
    "vendemos",
    "vendieron",
    "buscamos",
    "buscaba",
    "encontramos",
    "encontré",
];

/// The end of a title or a sentence.
const PLACES_ES: [&str; 7] = [
    "en la tienda",
    "en las tiendas del centro",
    "para la casa",
    "para los niños",
    "en el mercado",
    "con descuento",
    "de Sevilla",
];

/// Things, some with an adjective.
const THINGS_JA: [&str; 12] = [
    "赤い靴",
    "白いシャツ",
    "古い本",
    "新しい本",
    "小さなランプ",
    "新しい机",
    "古い時計",
    "黄色い花",
    "きれいな花",
    "青いかばん",
    "丈夫なかばん",
    "便利な道具",
];

/// Where a thing is from, or where something is done.
const PLACES_JA: [&str; 7] = [
    "東京",
    "京都",
    "大阪の市場",
    "駅前の店",
    "大学の図書館",
    "近所の店",
    "札幌",
];

/// The start of a sentence; an empty one is none.
const TIMES_JA: [&str; 6] = ["昨日は", "先週、", "毎日", "友達と", "今年も", ""];

/// What is done with a thing, in several forms of the same verbs.
const VERBS_JA: [&str; 8] = [
    "買いました",
    "買った",
    "売っています",
    "売りました",
    "探しています",
    "探した",
    "見つけました",
    "見つけた",
];

impl Language {
    /// The language of a built-in analyzer; `None` for one that gets English texts.
    pub(super) fn of(analyzer: &str) -> Option<Self> {
        match analyzer {
            "spanish" => Some(Self::Spanish),
            "japanese" => Some(Self::Japanese),
            _ => None,
        }
    }

    /// A few words without a verb, as in a title.
    pub(super) fn title(self, rng: &mut Rng) -> String {
        match self {
            Self::Spanish => {
                let thing = pick(rng, &THINGS_ES);
                let thing = thing.split_once(' ').map_or(thing, |(_, thing)| thing);
                capitalized(&format!("{thing} {}", pick(rng, &PLACES_ES)))
            }
            Self::Japanese => format!("{}の{}", pick(rng, &PLACES_JA), pick(rng, &THINGS_JA)),
        }
    }

    /// One or two sentences.
    pub(super) fn description(self, rng: &mut Rng) -> String {
        let sentences: Vec<String> = (0..1 + rng.below(2)).map(|_| self.sentence(rng)).collect();
        // Japanese has no space between two sentences.
        sentences.join(if self == Self::Japanese { "" } else { " " })
    }

    fn sentence(self, rng: &mut Rng) -> String {
        match self {
            Self::Spanish => {
                let (verb, thing) = (pick(rng, &VERBS_ES), pick(rng, &THINGS_ES));
                capitalized(&format!("{verb} {thing} {}.", pick(rng, &PLACES_ES)))
            }
            Self::Japanese => {
                let (time, place) = (pick(rng, &TIMES_JA), pick(rng, &PLACES_JA));
                let (thing, verb) = (pick(rng, &THINGS_JA), pick(rng, &VERBS_JA));
                format!("{time}{place}で{thing}を{verb}。")
            }
        }
    }
}

/// The text with a capital at its start, which is an ASCII letter in all the lists.
fn capitalized(text: &str) -> String {
    let mut text = text.to_owned();
    if let Some(first) = text.get_mut(0..1) {
        first.make_ascii_uppercase();
    }
    text
}
