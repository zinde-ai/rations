//! Generated people: short profiles of people at work.

use super::{pick, Fields};
use crate::dummy::Rng;

const FIRST_NAMES: [&str; 32] = [
    "Amara", "Anton", "Beatriz", "Carlos", "Chloe", "Daniel", "Elif", "Emma", "Farid", "Grace",
    "Hugo", "Ingrid", "Isaac", "Jana", "Kenji", "Laila", "Liam", "Lucia", "Marek", "Maya", "Nadia",
    "Noah", "Olga", "Omar", "Priya", "Rafael", "Sofia", "Tariq", "Tessa", "Victor", "Yuki", "Zoe",
];
const LAST_NAMES: [&str; 32] = [
    "Adeyemi",
    "Andersson",
    "Bauer",
    "Bianchi",
    "Carter",
    "Costa",
    "Dubois",
    "Evans",
    "Fischer",
    "Garcia",
    "Haddad",
    "Hansen",
    "Ito",
    "Jensen",
    "Kaya",
    "Khan",
    "Kowalski",
    "Lopez",
    "Mensah",
    "Moreau",
    "Murphy",
    "Nguyen",
    "Novak",
    "Okafor",
    "Patel",
    "Petrov",
    "Rossi",
    "Schmidt",
    "Silva",
    "Tanaka",
    "Walker",
    "Yilmaz",
];
const CITIES: [&str; 12] = [
    "Austin", "Berlin", "Dublin", "Krakow", "Lima", "Lisbon", "Lyon", "Nairobi", "Osaka", "Oslo",
    "Seoul", "Toronto",
];
/// The end of a biography; it follows the first name.
const FREE_TIME: [&str; 12] = [
    "spends weekends hiking in the mountains",
    "plays the piano in a small jazz band",
    "grows tomatoes and herbs on the balcony",
    "is training for a first marathon",
    "bakes sourdough bread for the neighbours",
    "restores old bicycles",
    "sings in a choir",
    "takes photographs of birds",
    "coaches a children's football team",
    "volunteers at the local library",
    "is learning to sail",
    "writes short stories about the sea",
];

/// A profession with what belongs to it, so a biography and the skills agree.
struct Job {
    /// With its article, as in "is a nurse".
    title: &'static str,
    /// The yearly salary at the start.
    salary: u64,
    skills: [&'static str; 6],
    /// Each follows the first name.
    work: [&'static str; 3],
}

const JOBS: [Job; 10] = [
    Job {
        title: "a software engineer",
        salary: 58_000,
        skills: ["rust", "go", "python", "databases", "testing", "kubernetes"],
        work: [
            "builds search engines and enjoys making slow queries fast",
            "maintains an open source library for distributed systems",
            "moved a large web shop to the cloud without a minute of downtime",
        ],
    },
    Job {
        title: "a data scientist",
        salary: 60_000,
        skills: [
            "python",
            "statistics",
            "sql",
            "forecasting",
            "visualization",
            "databases",
        ],
        work: [
            "predicts energy demand for a power company",
            "looks for patterns in medical records to find diseases early",
            "teaches machines to read old handwriting",
        ],
    },
    Job {
        title: "a nurse",
        salary: 38_000,
        skills: [
            "first aid",
            "patient care",
            "teamwork",
            "teaching",
            "planning",
            "languages",
        ],
        work: [
            "looks after newborn babies in a city hospital",
            "leads the night shift of an emergency room",
            "visits elderly patients at home",
        ],
    },
    Job {
        title: "a secondary school teacher",
        salary: 40_000,
        skills: [
            "teaching",
            "languages",
            "public speaking",
            "writing",
            "planning",
            "history",
        ],
        work: [
            "teaches history and runs the school theatre",
            "helps students who arrive from other countries learn the language",
            "wrote a popular textbook about physics experiments at home",
        ],
    },
    Job {
        title: "an architect",
        salary: 52_000,
        skills: [
            "drawing",
            "planning",
            "design",
            "negotiation",
            "3d modelling",
            "sustainability",
        ],
        work: [
            "designs wooden houses that need almost no heating",
            "turns empty factories into affordable apartments",
            "plans parks and quiet streets for growing cities",
        ],
    },
    Job {
        title: "a chef",
        salary: 34_000,
        skills: [
            "cooking",
            "baking",
            "teamwork",
            "budgeting",
            "planning",
            "food safety",
        ],
        work: [
            "runs a small restaurant that cooks only with local vegetables",
            "learned to make pasta by hand from a grandmother in Bologna",
            "cooks for three hundred guests at weddings and festivals",
        ],
    },
    Job {
        title: "a journalist",
        salary: 42_000,
        skills: [
            "writing",
            "interviewing",
            "photography",
            "languages",
            "research",
            "editing",
        ],
        work: [
            "reports on climate and the oceans for a daily newspaper",
            "hosts a radio programme about science",
            "won a prize for a story about lost languages",
        ],
    },
    Job {
        title: "a graphic designer",
        salary: 41_000,
        skills: [
            "design",
            "drawing",
            "typography",
            "photography",
            "branding",
            "animation",
        ],
        work: [
            "draws posters for museums and film festivals",
            "gives young companies a logo people remember",
            "designs maps that help visitors find their way",
        ],
    },
    Job {
        title: "a marine biologist",
        salary: 46_000,
        skills: [
            "research",
            "diving",
            "statistics",
            "writing",
            "photography",
            "teaching",
        ],
        work: [
            "studies how whales find their way across the ocean",
            "counts fish on coral reefs and trains young divers",
            "works on a research ship for half of the year",
        ],
    },
    Job {
        title: "a project manager",
        salary: 55_000,
        skills: [
            "planning",
            "budgeting",
            "negotiation",
            "public speaking",
            "teamwork",
            "risk management",
        ],
        work: [
            "keeps the construction of a new railway line on schedule",
            "leads a team that brings clean water to remote villages",
            "organises the move of a hospital into a new building",
        ],
    },
];

/// Person `n`; the biography tells of the city and the work.
pub(super) fn document(seed: u64, n: u64) -> Fields {
    let mut rng = Rng::derived(seed, n, 0);
    let first = pick(&mut rng, &FIRST_NAMES);
    let last = pick(&mut rng, &LAST_NAMES);
    let age = 24 + rng.below(43);

    let city = pick(&mut rng, &CITIES);
    let job = &JOBS[rng.below(JOBS.len() as u64) as usize];
    let years = 2 + rng.below(age - 22);
    let biography = format!(
        "{first} is {} in {city} with {years} years of experience. {first} {}. \
         Outside work, {first} {}.",
        job.title,
        pick(&mut rng, &job.work),
        pick(&mut rng, &FREE_TIME),
    );
    let skill_count = 2 + rng.below(3) as usize;
    let mut skills: Vec<&str> = Vec::with_capacity(skill_count);
    while skills.len() < skill_count {
        let skill = pick(&mut rng, &job.skills);
        if !skills.contains(&skill) {
            skills.push(skill);
        }
    }
    // Two percent more for each year, and up to a fifth more or less.
    let salary = job.salary as f64 * (1.0 + years as f64 * 0.02) * (0.8 + rng.unit() * 0.4);
    vec![
        ("name", format!("{first} {last}")),
        ("biography", biography),
        ("city", city.to_owned()),
        ("skills", skills.join(",")),
        ("age", age.to_string()),
        (
            "salary",
            ((salary / 100.0).round() as u64 * 100).to_string(),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_biography_fits_the_person() {
        for n in 0..200 {
            let person = document(1, n);
            let first = person[0].1.split(' ').next().unwrap();
            assert!(person[1].1.starts_with(first), "{person:?}");
            assert!(person[1].1.contains(&person[2].1), "{person:?}");
        }
    }
}
