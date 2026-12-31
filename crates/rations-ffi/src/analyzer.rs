//! Analyzers in the requests of `rations_call`: a definition, a named one of an index, and which
//! analyzer a call uses. The layouts are listed in `rations.h` and in [`call`](crate::call).

use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};

use crate::call::many;
use crate::request::Reader;

/// Reads an analyzer definition: a `u8` tokenizer and what it needs, then n x `u8` filter.
pub(crate) fn definition(reader: &mut Reader<'_>) -> Result<AnalyzerDef, String> {
    let tokenizer = match reader.u8()? {
        0 => Tokenizer::Standard,
        1 => Tokenizer::Keyword,
        2 => Tokenizer::Ngram {
            min: reader.u32()?,
            max: reader.u32()?,
        },
        3 => Tokenizer::EdgeNgram {
            min: reader.u32()?,
            max: reader.u32()?,
        },
        4 => Tokenizer::RegexSplit {
            pattern: reader.str()?.to_owned(),
        },
        5 => Tokenizer::RegexCapture {
            pattern: reader.str()?.to_owned(),
            group: reader.u32()?,
        },
        other => return Err(format!("unknown tokenizer {other}")),
    };
    let filters = many(reader, |r| match r.u8()? {
        0 => Ok(Filter::Lowercase),
        1 => Ok(Filter::EnglishStopwords),
        2 => Ok(Filter::EnglishStem),
        3 => Ok(Filter::FoldAccents),
        other => Err(format!("unknown analyzer filter {other}")),
    })?;
    Ok(AnalyzerDef { tokenizer, filters })
}

/// Reads which analyzer a call uses: a `u8` kind, then the name of a built-in one, an index and a
/// name, or a definition.
pub(crate) fn reference(reader: &mut Reader<'_>) -> Result<AnalyzerRef, String> {
    Ok(match reader.u8()? {
        0 => AnalyzerRef::Builtin(reader.str()?.to_owned()),
        1 => AnalyzerRef::Index {
            index: reader.str()?.to_owned(),
            name: reader.str()?.to_owned(),
        },
        2 => AnalyzerRef::Inline(definition(reader)?),
        other => return Err(format!("unknown kind of analyzer {other}")),
    })
}
