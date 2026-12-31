//! The expression language of the aggregation steps `apply` and `filter`, as Redis has it:
//! properties, numbers, strings, `NULL`, `+ - * / % ^`, comparisons, `&& || !`, parentheses
//! and the functions of the functions module.
//!
//! It follows what Redis 8.2.3 does, quirks included: the lexer reads `+1` and `-1` as signed
//! numbers (so `@a-1` is a syntax error and there is no unary minus) and skips characters it
//! does not know; comparisons do not chain; a syntax error names the offset of the token it
//! stopped at and the text of the last token that had one.
//!
//! ```
//! use rations::expr::{truthy, Expr, Val};
//!
//! let expr = Expr::parse(b"@price * 2 > 10").unwrap();
//! let price = Val::Num(7.0);
//! let value = expr.eval(&|_name| &price).unwrap();
//! assert!(truthy(&value));
//! ```

pub use self::val::{format_number, g, Val};

mod functions;
mod val;

/// The deepest an expression may nest: a parenthesis, a function argument, a `!` and the right
/// operand of an operator each count one level (`a + b + c` nests none: its operators chain to
/// the left). The query-string parser has the same bound. The parser and the evaluator recurse
/// on these levels only, and walk a chain to the left in a loop, so no expression can overflow
/// the stack.
pub const MAX_DEPTH: usize = 128;

/// The most terms an expression may have: values, properties and function calls (an operator
/// joins two terms, so a chain of 500 clauses `@n > 0 && ...` has 1000).
pub const MAX_TERMS: usize = 1000;

/// Why an expression could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The text is not an expression, or names something unknown. Holds the whole message.
    Syntax(String),
    /// The expression is nested deeper than [`MAX_DEPTH`] or has more terms than
    /// [`MAX_TERMS`]; the message names the bound. An invalid argument, not a syntax error.
    Limit(String),
}

impl ParseError {
    /// The message, without the kind.
    pub fn message(&self) -> &str {
        match self {
            ParseError::Syntax(message) | ParseError::Limit(message) => message,
        }
    }
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for ParseError {}

/// The functions Redis has that Rations does not have (geo: Rations has no geo fields).
const NOT_YET: &[&str] = &["geodistance"];

/// The name under which a row on documents holds the query terms its document matched, for
/// `matched_terms()` (T094); no other row has it, so the function gives null there.
pub const MATCHED_TERMS: &str = "\u{0}matched_terms";

/// A parsed expression, ready to be checked against a stage's names and run on its rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Expr {
    root: Node,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Arith {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, PartialEq)]
enum Node {
    Num(f64),
    Str(Vec<u8>),
    Null,
    Prop(String),
    /// An unknown symbol that ended the expression: Redis parses it as a missing operand.
    Missing,
    Not(Box<Node>),
    Arith(Arith, Box<Node>, Box<Node>),
    Cmp(Cmp, Box<Node>, Box<Node>),
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    /// A function call: the name as written and the arguments.
    Call(String, Vec<Node>),
}

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Num(f64),
    Str(Vec<u8>),
    Prop(String),
    Sym(String),
    Arith(Arith),
    Cmp(Cmp),
    And,
    Or,
    Not,
    Open,
    Close,
    Comma,
}

struct Token {
    kind: Kind,
    offset: usize,
    /// The text a syntax error shows for this token, for the tokens that carry one.
    text: Option<String>,
}

/// Where the language version that starts at `at` ends: a `.`, a letter or a digit, and what else
/// can be in a name. A `-` belongs to it only before a letter or a digit. `None` if none is there.
///
/// Where a `.` and a letter or a digit follow a name that takes no version, the expression is a
/// syntax error (two operands in a row). So a field that gets languages changes no valid expression.
fn version_end(source: &[u8], at: usize) -> Option<usize> {
    let alphanumeric = |i: usize| source.get(i).is_some_and(u8::is_ascii_alphanumeric);
    if source.get(at) != Some(&b'.') || !alphanumeric(at + 1) {
        return None;
    }
    let mut end = at + 2;
    while alphanumeric(end)
        || source.get(end) == Some(&b'_')
        || (source.get(end) == Some(&b'-') && alphanumeric(end + 1))
    {
        end += 1;
    }
    Some(end)
}

/// Splits an expression into tokens like Redis's lexer. A name that `has_languages` holds for
/// takes the `.` and the language after it.
fn lex(source: &[u8], has_languages: &dyn Fn(&str) -> bool) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut at = 0;
    let digit = |i: usize| source.get(i).is_some_and(u8::is_ascii_digit);
    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    while at < source.len() {
        let c = source[at];
        let start = at;
        let next = source.get(at + 1).copied();
        let token = |kind: Kind, text: Option<String>| Token {
            kind,
            offset: start,
            text,
        };
        // A number, with its sign: the longest match wins, so `+1` is one token.
        if c.is_ascii_digit() || (matches!(c, b'+' | b'-') && digit(at + 1)) {
            let mut end = at + 1;
            while digit(end) {
                end += 1;
            }
            if source.get(end) == Some(&b'.') && digit(end + 1) {
                end += 1;
                while digit(end) {
                    end += 1;
                }
            }
            if matches!(source.get(end), Some(b'e' | b'E')) {
                let sign = usize::from(matches!(source.get(end + 1), Some(b'+' | b'-')));
                if digit(end + 1 + sign) {
                    end += 1 + sign;
                    while digit(end) {
                        end += 1;
                    }
                }
            }
            let text = String::from_utf8_lossy(&source[start..end]).into_owned();
            let value = text.parse().unwrap_or(f64::NAN);
            tokens.push(token(Kind::Num(value), Some(text)));
            at = end;
            continue;
        }
        if matches!(c, b'+' | b'-') && source[at + 1..].starts_with(b"inf") {
            let value = if c == b'-' {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
            let text = String::from_utf8_lossy(&source[at..at + 4]).into_owned();
            tokens.push(token(Kind::Num(value), Some(text)));
            at += 4;
            continue;
        }
        let two = |a: u8, b: u8| c == a && next == Some(b);
        let (kind, len) = match c {
            _ if two(b'=', b'=') => (Some(Kind::Cmp(Cmp::Eq)), 2),
            _ if two(b'!', b'=') => (Some(Kind::Cmp(Cmp::Ne)), 2),
            _ if two(b'<', b'=') => (Some(Kind::Cmp(Cmp::Le)), 2),
            _ if two(b'>', b'=') => (Some(Kind::Cmp(Cmp::Ge)), 2),
            _ if two(b'&', b'&') => (Some(Kind::And), 2),
            _ if two(b'|', b'|') => (Some(Kind::Or), 2),
            b'<' => (Some(Kind::Cmp(Cmp::Lt)), 1),
            b'>' => (Some(Kind::Cmp(Cmp::Gt)), 1),
            b'!' => (Some(Kind::Not), 1),
            b'+' => (Some(Kind::Arith(Arith::Add)), 1),
            b'-' => (Some(Kind::Arith(Arith::Sub)), 1),
            b'*' => (Some(Kind::Arith(Arith::Mul)), 1),
            b'/' => (Some(Kind::Arith(Arith::Div)), 1),
            b'%' => (Some(Kind::Arith(Arith::Mod)), 1),
            b'^' => (Some(Kind::Arith(Arith::Pow)), 1),
            b'(' => (Some(Kind::Open), 1),
            b')' => (Some(Kind::Close), 1),
            b',' => (Some(Kind::Comma), 1),
            _ => (None, 1),
        };
        if let Some(kind) = kind {
            tokens.push(token(kind, None));
            at += len;
            continue;
        }
        if c == b'@' && source.get(at + 1).is_some_and(|&n| ident(n)) {
            let mut end = at + 1;
            while source.get(end).is_some_and(|&n| ident(n)) {
                end += 1;
            }
            let mut name = String::from_utf8_lossy(&source[at + 1..end]).into_owned();
            if let Some(version) = version_end(source, end).filter(|_| has_languages(&name)) {
                name.push_str(&String::from_utf8_lossy(&source[end..version]));
                end = version;
            }
            tokens.push(token(Kind::Prop(name.clone()), Some(name)));
            at = end;
            continue;
        }
        if c.is_ascii_alphabetic() || c == b'_' {
            let mut end = at + 1;
            while source.get(end).is_some_and(|&n| ident(n)) {
                end += 1;
            }
            let name = String::from_utf8_lossy(&source[at..end]).into_owned();
            tokens.push(token(Kind::Sym(name.clone()), Some(name)));
            at = end;
            continue;
        }
        if c == b'"' || c == b'\'' {
            // To the closing quote; a backslash escapes punctuation (`\"`, `\\`) and is kept
            // before anything else. Without a closing quote the quote is skipped.
            let mut end = at + 1;
            let mut value = Vec::new();
            let mut closed = false;
            while let Some(&n) = source.get(end) {
                if n == c {
                    closed = true;
                    break;
                }
                if n == b'\\' {
                    if let Some(&e) = source.get(end + 1) {
                        if !e.is_ascii_punctuation() {
                            value.push(n);
                        }
                        value.push(e);
                        end += 2;
                        continue;
                    }
                }
                value.push(n);
                end += 1;
            }
            if closed {
                let text = String::from_utf8_lossy(&source[at..=end]).into_owned();
                tokens.push(token(Kind::Str(value), Some(text)));
                at = end + 1;
                continue;
            }
        }
        // Whitespace and characters the lexer does not know are skipped.
        at += 1;
    }
    tokens
}

/// Binding powers, lowest first, as Redis's grammar orders them.
const OR: u8 = 1;
const AND: u8 = 2;
const NOT: u8 = 3;
const CMP: u8 = 4;
const ADD: u8 = 5;
const MUL: u8 = 6;
const POW: u8 = 7;

/// What stopped the parser: a syntax error at a token (or at the end), or an unknown symbol.
enum Stop {
    Syntax(usize),
    Unknown(String),
    /// A bound of the expression was passed (the message names it).
    Limit(String),
}

struct Parser {
    tokens: Vec<Token>,
    at: usize,
    /// The levels of nesting the parser is in.
    depth: usize,
    /// The terms read so far.
    terms: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Kind> {
        self.tokens.get(self.at).map(|t| &t.kind)
    }

    fn error_here(&self) -> Stop {
        Stop::Syntax(self.at)
    }

    /// Runs `parse` one level deeper, refusing to go beyond [`MAX_DEPTH`].
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T, Stop>) -> Result<T, Stop> {
        if self.depth >= MAX_DEPTH {
            return Err(Stop::Limit(format!(
                "The expression is nested more than {MAX_DEPTH} levels deep (the limit is \
                 {MAX_DEPTH})"
            )));
        }
        self.depth += 1;
        let result = parse(self);
        self.depth -= 1;
        result
    }

    /// An operand: a value, a property, a call, a parenthesized expression or a `!`.
    fn operand(&mut self) -> Result<Node, Stop> {
        let Some(kind) = self.peek().cloned() else {
            return Err(self.error_here());
        };
        self.at += 1;
        if !matches!(kind, Kind::Not | Kind::Open) {
            self.terms += 1;
            if self.terms > MAX_TERMS {
                return Err(Stop::Limit(format!(
                    "The expression has more than {MAX_TERMS} terms (the limit is {MAX_TERMS})"
                )));
            }
        }
        match kind {
            Kind::Num(n) => Ok(Node::Num(n)),
            Kind::Str(s) => Ok(Node::Str(s)),
            Kind::Prop(p) => Ok(Node::Prop(p)),
            // Redis cancels a double negation: `!!x` is `x` itself, not a 0 or 1.
            Kind::Not => Ok(match self.nested(|p| p.expression(NOT))? {
                Node::Not(inner) => *inner,
                other => Node::Not(Box::new(other)),
            }),
            Kind::Open => {
                let inner = self.nested(|p| p.expression(OR))?;
                if self.peek() != Some(&Kind::Close) {
                    return Err(self.error_here());
                }
                self.at += 1;
                Ok(inner)
            }
            Kind::Sym(name) if self.peek() == Some(&Kind::Open) => self.call(name),
            Kind::Sym(name) if name == "NULL" => Ok(Node::Null),
            // Redis stops at an unknown symbol as soon as the next token comes; one that ends
            // the expression stays in it as a missing operand.
            Kind::Sym(_) if self.peek().is_none() => Ok(Node::Missing),
            Kind::Sym(name) => Err(Stop::Unknown(name)),
            _ => {
                self.at -= 1;
                Err(self.error_here())
            }
        }
    }

    /// A call's arguments, after its name; the parser is at the `(`.
    fn call(&mut self, name: String) -> Result<Node, Stop> {
        self.at += 1;
        let mut args = Vec::new();
        // `f()` has no arguments; `f(,x)` is read as `f(x)`, as Redis's grammar does.
        if self.peek() == Some(&Kind::Close) {
            self.at += 1;
            return Ok(Node::Call(name, args));
        }
        if self.peek() != Some(&Kind::Comma) {
            args.push(self.nested(|p| p.expression(OR))?);
        }
        loop {
            match self.peek() {
                Some(Kind::Comma) => {
                    self.at += 1;
                    args.push(self.nested(|p| p.expression(OR))?);
                }
                Some(Kind::Close) => {
                    self.at += 1;
                    return Ok(Node::Call(name, args));
                }
                _ => return Err(self.error_here()),
            }
        }
    }

    /// The expression whose operators bind at least as tightly as `min`.
    fn expression(&mut self, min: u8) -> Result<Node, Stop> {
        let mut left = self.operand()?;
        loop {
            let Some(kind) = self.peek().cloned() else {
                return Ok(left);
            };
            let power = match &kind {
                Kind::Or => OR,
                Kind::And => AND,
                Kind::Cmp(_) => CMP,
                Kind::Arith(Arith::Add | Arith::Sub) => ADD,
                Kind::Arith(Arith::Mul | Arith::Div | Arith::Mod) => MUL,
                Kind::Arith(Arith::Pow) => POW,
                // A token that cannot follow an operand ends it; the caller decides.
                _ => return Ok(left),
            };
            if power < min {
                return Ok(left);
            }
            self.at += 1;
            // `^` is right-associative; comparisons do not chain.
            let right =
                self.nested(|p| p.expression(if power == POW { POW } else { power + 1 }))?;
            left = match kind {
                Kind::Or => Node::Or(Box::new(left), Box::new(right)),
                Kind::And => Node::And(Box::new(left), Box::new(right)),
                Kind::Cmp(op) => {
                    if matches!(self.peek(), Some(Kind::Cmp(_))) {
                        return Err(self.error_here());
                    }
                    Node::Cmp(op, Box::new(left), Box::new(right))
                }
                Kind::Arith(op) => Node::Arith(op, Box::new(left), Box::new(right)),
                _ => return Err(self.error_here()),
            };
        }
    }
}

/// `!` over an unknown symbol leaves nothing, as in Redis.
fn collapse(node: Node) -> Node {
    match node {
        Node::Not(inner) => match collapse(*inner) {
            Node::Missing => Node::Missing,
            other => Node::Not(Box::new(other)),
        },
        Node::Arith(op, l, r) => Node::Arith(op, l, Box::new(collapse(*r))),
        Node::Cmp(op, l, r) => Node::Cmp(op, l, Box::new(collapse(*r))),
        Node::And(l, r) => Node::And(l, Box::new(collapse(*r))),
        Node::Or(l, r) => Node::Or(l, Box::new(collapse(*r))),
        other => other,
    }
}

impl Expr {
    /// Parses an expression with Redis's errors. An expression nested deeper than
    /// [`MAX_DEPTH`] or with more terms than [`MAX_TERMS`] gives [`ParseError::Limit`].
    pub fn parse(source: &[u8]) -> Result<Expr, ParseError> {
        Expr::parse_with_languages(source, &|_| false)
    }

    /// [`Self::parse`] where a name that `has_languages` holds for may be followed by a `.` and a
    /// language, which are then part of the name. Whether the field has that language is not
    /// checked. A `-` before a letter or a digit belongs to the language, so a subtraction needs a
    /// space before it.
    ///
    /// ```
    /// use rations::expr::Expr;
    ///
    /// let has_languages = |name: &str| name == "description";
    /// let source = b"upper(@description.pt-br)";
    /// let expr = Expr::parse_with_languages(source, &has_languages).unwrap();
    /// assert_eq!(expr.properties(), ["description.pt-br"]);
    /// assert!(Expr::parse(source).is_err());
    /// ```
    pub fn parse_with_languages(
        source: &[u8],
        has_languages: &dyn Fn(&str) -> bool,
    ) -> Result<Expr, ParseError> {
        let tokens = lex(source, has_languages);
        let mut parser = Parser {
            tokens,
            at: 0,
            depth: 0,
            terms: 0,
        };
        let parsed = parser.expression(OR).and_then(|node| {
            if parser.at < parser.tokens.len() {
                Err(parser.error_here())
            } else {
                Ok(node)
            }
        });
        let unknown = |name: &str| ParseError::Syntax(format!("Unknown symbol '{name}'"));
        match parsed {
            Ok(node) => match collapse(node) {
                // Only an unknown symbol, or `!` over one.
                Node::Missing => {
                    let name = parser
                        .tokens
                        .iter()
                        .rev()
                        .find_map(|t| match &t.kind {
                            Kind::Sym(name) => Some(name.clone()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    Err(unknown(&name))
                }
                root => Ok(Expr { root }),
            },
            Err(Stop::Unknown(name)) => Err(unknown(&name)),
            Err(Stop::Limit(message)) => Err(ParseError::Limit(message)),
            Err(Stop::Syntax(at)) => {
                let tokens = &parser.tokens;
                // At the end, Redis names the last token it read.
                let at = at.min(tokens.len().saturating_sub(1));
                let offset = tokens.get(at).map_or(0, |t| t.offset);
                let near = tokens[..(at + 1).min(tokens.len())]
                    .iter()
                    .rev()
                    .find_map(|t| t.text.clone())
                    .unwrap_or_default();
                Err(ParseError::Syntax(format!(
                    "Syntax error at offset {offset} near '{near}'"
                )))
            }
        }
    }

    /// Checks the expression against the names the rows have at its step, in Redis's order
    /// (left to right): unknown properties, functions and missing operands.
    pub fn check(&self, names: &[String]) -> Result<(), String> {
        check(&self.root, names)
    }

    /// The names of the properties the expression reads, in the order they are written.
    pub fn properties(&self) -> Vec<String> {
        fn walk(node: &Node, out: &mut Vec<String>) {
            let (spine, first) = left_spine(node);
            match first {
                Node::Prop(name) if !out.contains(name) => out.push(name.clone()),
                Node::Not(inner) => walk(inner, out),
                Node::Call(_, args) => args.iter().for_each(|a| walk(a, out)),
                _ => {}
            }
            for operator in spine.into_iter().rev() {
                if let Node::Arith(_, _, r)
                | Node::Cmp(_, _, r)
                | Node::And(_, r)
                | Node::Or(_, r) = operator
                {
                    walk(r, out);
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.root, &mut out);
        out
    }

    /// The expression's value for a row; `get` reads a name of the row.
    pub fn eval<'a>(&self, get: &impl Fn(&str) -> &'a Val) -> Result<Val, String> {
        eval(&self.root, get, &|_| true).map_err(|fault| fault.text())
    }

    /// [`Self::eval`] where a row may lack a name (`has` says): `exists(@name)` is then 0, as
    /// on Redis's documents (T093). Reading a name the row lacks fails with
    /// [`Fault::Missing`] only when the evaluation reaches it, so `exists(@f) && @f > 1` reads
    /// `f` only where it exists, as in Redis (T104).
    pub fn eval_in<'a>(
        &self,
        get: &impl Fn(&str) -> &'a Val,
        has: &dyn Fn(&str) -> bool,
    ) -> Result<Val, Fault> {
        eval(&self.root, get, has)
    }
}

/// Why an expression could not be evaluated on a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// It read this name, which the row lacks.
    Missing(String),
    /// Any other error, with Redis's text.
    Error(String),
}

impl From<String> for Fault {
    fn from(error: String) -> Self {
        Fault::Error(error)
    }
}

impl Fault {
    /// The error text Redis gives (for a missing name: the one it gives when a sort or a group
    /// needs the row).
    pub fn text(&self) -> String {
        match self {
            Fault::Missing(name) => format!(
                "Could not find the value for a parameter name, consider using exists() if \
                 applicable for {name}"
            ),
            Fault::Error(error) => error.clone(),
        }
    }
}

/// A copy that walks a chain to the left in a loop, as [`eval`] does; the derived `Clone`
/// would recurse once for each operator of `a + b + c + ...`.
impl Clone for Node {
    fn clone(&self) -> Node {
        let (spine, first) = left_spine(self);
        let mut copy = match first {
            Node::Num(n) => Node::Num(*n),
            Node::Str(s) => Node::Str(s.clone()),
            Node::Null => Node::Null,
            Node::Prop(name) => Node::Prop(name.clone()),
            Node::Missing => Node::Missing,
            Node::Not(inner) => Node::Not(inner.clone()),
            Node::Call(name, args) => Node::Call(name.clone(), args.clone()),
            // `left_spine` ends at a node that is not an operator.
            Node::Arith(..) | Node::Cmp(..) | Node::And(..) | Node::Or(..) => Node::Missing,
        };
        for operator in spine.into_iter().rev() {
            copy = match operator {
                Node::Arith(op, _, r) => Node::Arith(*op, Box::new(copy), r.clone()),
                Node::Cmp(op, _, r) => Node::Cmp(*op, Box::new(copy), r.clone()),
                Node::And(_, r) => Node::And(Box::new(copy), r.clone()),
                Node::Or(_, r) => Node::Or(Box::new(copy), r.clone()),
                _ => copy,
            };
        }
        copy
    }
}

/// The operator nodes along the left side of `node`, outermost first, and the node at the end
/// of them. Walking a chain such as `a + b + c` this way keeps its length off the stack.
fn left_spine(node: &Node) -> (Vec<&Node>, &Node) {
    let mut spine = Vec::new();
    let mut at = node;
    while let Node::Arith(_, l, _) | Node::Cmp(_, l, _) | Node::And(l, _) | Node::Or(l, _) = at {
        spine.push(at);
        at = l;
    }
    (spine, at)
}

fn check(node: &Node, names: &[String]) -> Result<(), String> {
    // Left to right: the leftmost operand first, then each operator's right operand.
    let (spine, first) = left_spine(node);
    check_operand(first, names)?;
    for operator in spine.into_iter().rev() {
        let (r, what) = match operator {
            Node::Arith(_, _, r) => (r, "op"),
            Node::Cmp(_, _, r) | Node::And(_, r) | Node::Or(_, r) => (r, "pred"),
            _ => continue,
        };
        if **r == Node::Missing {
            return Err(format!(
                "Missing (or badly formatted) value for expr->{what}.right"
            ));
        }
        check(r, names)?;
    }
    Ok(())
}

/// [`check`] for a node that is not an operator.
fn check_operand(node: &Node, names: &[String]) -> Result<(), String> {
    match node {
        Node::Num(_) | Node::Str(_) | Node::Null | Node::Missing => Ok(()),
        Node::Prop(name) if names.iter().any(|n| n == name) => Ok(()),
        Node::Prop(name) => Err(format!("Property `{name}` not loaded nor in pipeline")),
        Node::Not(inner) => check(inner, names),
        Node::Call(name, args) => {
            let lower = name.to_ascii_lowercase();
            let Some((least, most)) = functions::arity(&lower) else {
                return Err(if NOT_YET.contains(&lower.as_str()) {
                    format!("The function {name} is not supported by Rations")
                } else {
                    format!("Unknown function name '{name}'")
                });
            };
            if !(least..=most).contains(&args.len()) {
                let expects = if least == most {
                    format!("{least}")
                } else {
                    format!("between {least} and {most}")
                };
                return Err(format!(
                    "Function '{name}' expects {expects} arguments, but got {}",
                    args.len()
                ));
            }
            args.iter().try_for_each(|a| check(a, names))
        }
        // An operator is walked by `check`.
        Node::Arith(..) | Node::Cmp(..) | Node::And(..) | Node::Or(..) => check(node, names),
    }
}

/// The NaN Redis's machine gives for an invalid operation (it prints as `-nan`).
fn invalid() -> f64 {
    -f64::NAN
}

/// A result that is NaN without a NaN operand is an invalid operation's; otherwise the NaN
/// comes from the first operand that is one, as the hardware passes it on.
fn settle(result: f64, operands: &[f64]) -> f64 {
    if !result.is_nan() {
        return result;
    }
    operands
        .iter()
        .copied()
        .find(|o| o.is_nan())
        .unwrap_or_else(invalid)
}

/// A value as a number, as Redis converts it: a number, or a string that is one whole (with
/// leading spaces allowed).
pub(super) fn number(value: &Val) -> Option<f64> {
    match value {
        Val::Num(n) => Some(*n),
        Val::Text(t) => {
            let text = std::str::from_utf8(t).ok()?.trim_start();
            if text.is_empty() || text.ends_with(|c: char| c.is_whitespace()) {
                return None;
            }
            text.parse().ok()
        }
        Val::Nil | Val::List(_) => None,
    }
}

/// Whether a value counts as true: not null, not 0, not empty.
pub fn truthy(value: &Val) -> bool {
    match value {
        Val::Nil => false,
        Val::Num(n) => *n != 0.0,
        Val::Text(t) => !t.is_empty(),
        Val::List(items) => !items.is_empty(),
    }
}

/// A value as a string for a comparison; Redis shows null and lists as `(null)`.
fn text(value: &Val) -> Vec<u8> {
    match value {
        Val::Text(t) => t.clone(),
        Val::Num(n) => format_number(*n).into_bytes(),
        Val::Nil | Val::List(_) => b"(null)".to_vec(),
    }
}

fn numbers(a: f64, b: f64) -> std::cmp::Ordering {
    // A NaN is equal to anything, as in Redis.
    a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal)
}

/// Redis's ordering of two values; a string that is not a number, compared with a number,
/// is an error.
fn order(a: &Val, b: &Val) -> Result<std::cmp::Ordering, String> {
    let convert = |v: &Val| {
        number(v).ok_or_else(|| {
            format!(
                "Error converting string '{}' to number",
                String::from_utf8_lossy(&text(v))
            )
        })
    };
    Ok(match (a, b) {
        (Val::Num(x), Val::Num(y)) => numbers(*x, *y),
        (Val::Nil, Val::Nil) => std::cmp::Ordering::Equal,
        (Val::Num(x), other) => numbers(*x, convert(other)?),
        (other, Val::Num(y)) => numbers(convert(other)?, *y),
        _ => text(a).cmp(&text(b)),
    })
}

/// Redis's equality: never an error; a string that is not a number differs from any number.
fn equal(a: &Val, b: &Val) -> bool {
    match (a, b) {
        (Val::Nil, Val::Nil) => true,
        (Val::Nil, _) | (_, Val::Nil) => false,
        (Val::Num(x), Val::Num(y)) => numbers(*x, *y).is_eq(),
        (Val::Num(x), other) | (other, Val::Num(x)) => {
            number(other).is_some_and(|y| numbers(*x, y).is_eq())
        }
        _ => text(a) == text(b),
    }
}

/// Whether a call is `exists(@name)`, which asks whether a row has `name`.
fn is_exists(name: &str, args: &[Node]) -> bool {
    name.eq_ignore_ascii_case("exists") && matches!(args, [Node::Prop(_)])
}

fn eval<'a>(
    node: &Node,
    get: &impl Fn(&str) -> &'a Val,
    has: &dyn Fn(&str) -> bool,
) -> Result<Val, Fault> {
    // An operator chain such as `a + b + c` leans to the left: it is run in a loop, from its
    // leftmost operand up, so that its length does not count in the recursion. What recurses
    // is the nesting the parser bounds (`MAX_DEPTH`).
    let (spine, first) = left_spine(node);
    let mut value = eval_operand(first, get, has)?;
    for operator in spine.into_iter().rev() {
        value = eval_operator(operator, value, get, has)?;
    }
    Ok(value)
}

fn flag(b: bool) -> Val {
    Val::Num(if b { 1.0 } else { 0.0 })
}

/// The value of an operator whose left operand has the value `a`.
fn eval_operator<'a>(
    node: &Node,
    a: Val,
    get: &impl Fn(&str) -> &'a Val,
    has: &dyn Fn(&str) -> bool,
) -> Result<Val, Fault> {
    Ok(match node {
        Node::And(_, r) => flag(truthy(&a) && truthy(&eval(r, get, has)?)),
        Node::Or(_, r) => flag(truthy(&a) || truthy(&eval(r, get, has)?)),
        Node::Cmp(op, _, r) => {
            let b = eval(r, get, has)?;
            flag(match op {
                Cmp::Eq => equal(&a, &b),
                Cmp::Ne => !equal(&a, &b),
                Cmp::Lt => order(&a, &b)?.is_lt(),
                Cmp::Le => order(&a, &b)?.is_le(),
                Cmp::Gt => order(&a, &b)?.is_gt(),
                Cmp::Ge => order(&a, &b)?.is_ge(),
            })
        }
        Node::Arith(op, _, r) => {
            let b = eval(r, get, has)?;
            let not_number = || "Could not convert value to a number".to_owned();
            let x = number(&a).ok_or_else(not_number)?;
            let y = number(&b).ok_or_else(not_number)?;
            let result = match op {
                Arith::Add => x + y,
                Arith::Sub => x - y,
                Arith::Mul => x * y,
                Arith::Div => x / y,
                Arith::Mod => x % y,
                Arith::Pow => x.powf(y),
            };
            Val::Num(settle(result, &[x, y]))
        }
        // Not an operator: `eval` only gives operators.
        _ => a,
    })
}

/// The value of a node that is not an operator.
fn eval_operand<'a>(
    node: &Node,
    get: &impl Fn(&str) -> &'a Val,
    has: &dyn Fn(&str) -> bool,
) -> Result<Val, Fault> {
    Ok(match node {
        Node::Num(n) => Val::Num(*n),
        Node::Str(s) => Val::Text(s.clone()),
        Node::Null | Node::Missing => Val::Nil,
        Node::Prop(name) if !has(name) => return Err(Fault::Missing(name.clone())),
        Node::Prop(name) => get(name).clone(),
        Node::Not(inner) => flag(!truthy(&eval(inner, get, has)?)),
        Node::Call(name, args) => eval_call(name, args, get, has)?,
        // `eval` runs an operator.
        Node::Arith(..) | Node::Cmp(..) | Node::And(..) | Node::Or(..) => eval(node, get, has)?,
    })
}

fn eval_call<'a>(
    name: &str,
    args: &[Node],
    get: &impl Fn(&str) -> &'a Val,
    has: &dyn Fn(&str) -> bool,
) -> Result<Val, Fault> {
    Ok(match args {
        _ if is_exists(name, args) => match &args[0] {
            Node::Prop(property) => flag(has(property)),
            _ => Val::Num(1.0),
        },
        // `case(cond, then, else)` runs only the branch it picks.
        [cond, then, otherwise] if name.eq_ignore_ascii_case("case") => {
            if truthy(&eval(cond, get, has)?) {
                eval(then, get, has)?
            } else {
                eval(otherwise, get, has)?
            }
        }
        _ if name.eq_ignore_ascii_case("matched_terms") => get(MATCHED_TERMS).clone(),
        _ => {
            let values = args
                .iter()
                .map(|a| eval(a, get, has))
                .collect::<Result<Vec<_>, _>>()?;
            functions::call(&name.to_ascii_lowercase(), &values)?
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_with_languages_takes_the_dot_and_the_language() {
        let names = |source: &str| {
            Expr::parse_with_languages(source.as_bytes(), &|name| name == "d")
                .map(|expr| expr.properties())
        };
        for (source, expected) in [
            ("@d.en", vec!["d.en"]),
            ("@d.pt-br == 'a'", vec!["d.pt-br"]),
            ("@d.en - @n", vec!["d.en", "n"]),
            ("@d.en-@n", vec!["d.en", "n"]),
            ("@d.en_us", vec!["d.en_us"]),
            ("@d + @d.es", vec!["d", "d.es"]),
            // No language follows: the dot is skipped, as after any name.
            ("@d.", vec!["d"]),
            ("@d. == 1", vec!["d"]),
        ] {
            assert_eq!(
                names(source).as_deref(),
                Ok(&expected.iter().map(|n| n.to_string()).collect::<Vec<_>>()[..]),
                "{source}"
            );
        }
        for source in ["@n.en", "@n.5", "@dd.en", "@d .en", "@d.en.es", "@d.en en"] {
            assert!(names(source).is_err(), "{source}");
        }
        for source in ["@n.en", "@n.5", "@n.", "@n. > 1.5", "@n.\u{e9}"] {
            assert_eq!(
                Expr::parse_with_languages(source.as_bytes(), &|name| name == "d"),
                Expr::parse(source.as_bytes()),
                "{source}"
            );
        }
    }

    fn run(source: &str) -> Result<String, String> {
        let expr = Expr::parse(source.as_bytes()).map_err(|e| e.to_string())?;
        let names: Vec<String> = ["s", "c", "f", "l", "n"].map(String::from).to_vec();
        expr.check(&names)?;
        let row = |name: &str| -> &'static Val {
            static S: Val = Val::Num(-10.0);
            static C: Val = Val::Num(2.0);
            static N: Val = Val::Nil;
            match name {
                "s" => &S,
                "c" => &C,
                _ => &N,
            }
        };
        let value = expr.eval(&row)?;
        Ok(match value {
            Val::Num(n) => format_number(n),
            Val::Text(t) => String::from_utf8(t).unwrap(),
            Val::Nil => "nil".to_owned(),
            Val::List(_) => "list".to_owned(),
        })
    }

    #[test]
    fn a_missing_value_is_read_only_when_reached() {
        // The row has `s` only (T104).
        let get = |name: &str| -> &'static Val {
            static S: Val = Val::Num(5.0);
            static N: Val = Val::Nil;
            if name == "s" {
                &S
            } else {
                &N
            }
        };
        let has = |name: &str| name == "s";
        let eval = |source: &str| {
            Expr::parse(source.as_bytes())
                .unwrap_or_else(|e| panic!("{source}: {e}"))
                .eval_in(&get, &has)
        };
        for (source, want) in [
            ("exists(@r) && @r == 100", 0.0),
            ("!exists(@r) || @r > 1", 1.0),
            ("@s > 1 || @r > 1", 1.0),
            ("case(exists(@r), @r, -1)", -1.0),
            ("exists(@s) && @s == 5", 1.0),
        ] {
            assert_eq!(eval(source), Ok(Val::Num(want)), "{source}");
        }
        for source in ["@r == 100", "exists(@s) && @r", "@s + @r", "abs(@r)"] {
            assert_eq!(
                eval(source),
                Err(Fault::Missing("r".to_owned())),
                "{source}"
            );
        }
        assert_eq!(
            Fault::Missing("r".to_owned()).text(),
            "Could not find the value for a parameter name, consider using exists() if applicable for r"
        );
        assert_eq!(
            eval("\"x\" + @s"),
            Err(Fault::Error(
                "Could not convert value to a number".to_owned()
            ))
        );
    }

    #[test]
    fn arithmetic_follows_the_spec_precedence_and_number_rules() {
        for (source, want) in [
            ("@s + 1", "-9"),
            ("1 + 2 * 3", "7"),
            ("2 ^ 3 ^ 2", "512"),
            ("-2^2", "4"),
            ("10 - 2 - 3", "5"),
            ("10.5 % 3", "1.5"),
            ("-7 % 3", "-1"),
            ("1/0", "inf"),
            ("0/0", "-nan"),
            ("@s / 0", "-inf"),
            ("1 / 3", "0.333333333333"),
            ("@s+-1", "-11"),
            ("\"5\" + 1", "6"),
            ("\" 5\" + 1", "6"),
            ("1e3", "1000"),
            (".5", "5"),
            ("-inf", "-inf"),
            ("2 ^ 62", "4611686018427387904"),
            ("2 ^ 63", "9.22337203685e+18"),
            ("0 * -1", "0"),
            ("abs(-3)", "3"),
            ("ABS(-3)", "3"),
            ("floor(-1.2)", "-2"),
            ("sqrt(-1)", "-nan"),
            ("abs(\"x\")", "nan"),
            ("log(0)", "-inf"),
            ("abs(0/0)", "nan"),
        ] {
            assert_eq!(run(source).as_deref(), Ok(want), "{source}");
        }
    }

    #[test]
    fn logic_comparisons_and_strings_follow_the_spec() {
        for (source, want) in [
            ("!1 + 1", "0"),
            ("!0 == 0", "0"),
            ("!0 && 0", "0"),
            ("!!2.25", "2.25"),
            ("!!!2.25", "0"),
            ("!(!(1) + 1)", "2"),
            ("1 + !!3", "4"),
            ("1 || 0 && 0", "1"),
            ("0 && (\"a\" < 1)", "0"),
            ("\"10\" < 9", "0"),
            ("\"10\" < \"9\"", "1"),
            ("\"x\" == 0", "0"),
            ("\"5\" == 5", "1"),
            ("0/0 == 1", "1"),
            ("NULL == NULL", "1"),
            ("NULL != 1", "1"),
            ("!NULL", "1"),
            ("!\"\"", "1"),
            ("\"a\\\"b\"", "a\"b"),
            ("\"a\\\\b\"", "a\\b"),
            ("\"a\\nb\"", "a\\nb"),
            ("'a\"b'", "a\"b"),
            ("NULL", "nil"),
            ("#1", "1"),
        ] {
            assert_eq!(run(source).as_deref(), Ok(want), "{source}");
        }
    }

    #[test]
    fn errors_are_spec_errors() {
        for (source, want) in [
            ("@s+1", "Syntax error at offset 2 near '+1'"),
            ("1-1", "Syntax error at offset 1 near '-1'"),
            ("-@s", "Syntax error at offset 0 near ''"),
            ("@s+", "Syntax error at offset 2 near 's'"),
            ("1 == 1 == 1", "Syntax error at offset 7 near '1'"),
            ("1 < 2 == 1", "Syntax error at offset 6 near '2'"),
            ("@s @c", "Syntax error at offset 3 near 'c'"),
            ("(1", "Syntax error at offset 1 near '1'"),
            ("1)", "Syntax error at offset 1 near '1'"),
            ("()", "Syntax error at offset 1 near ''"),
            ("1,2", "Syntax error at offset 1 near '1'"),
            ("@a.b", "Syntax error at offset 3 near 'b'"),
            ("0x10", "Syntax error at offset 1 near 'x10'"),
            ("'it''s'", "Syntax error at offset 4 near ''s''"),
            ("abs(1 2)", "Syntax error at offset 6 near '2'"),
            ("abs(,)", "Syntax error at offset 5 near 'abs'"),
            ("abs(1,)", "Syntax error at offset 6 near '1'"),
            ("inf", "Unknown symbol 'inf'"),
            ("!inf", "Unknown symbol 'inf'"),
            ("inf == 1", "Unknown symbol 'inf'"),
            ("1 + (inf)", "Unknown symbol 'inf'"),
            ("abs(inf)", "Unknown symbol 'inf'"),
            (
                "1 + inf",
                "Missing (or badly formatted) value for expr->op.right",
            ),
            (
                "1 && inf",
                "Missing (or badly formatted) value for expr->pred.right",
            ),
            ("@zz + b", "Property `zz` not loaded nor in pipeline"),
            ("nope(@zz)", "Unknown function name 'nope'"),
            ("@zz + nope(1)", "Property `zz` not loaded nor in pipeline"),
            ("abs()", "Function 'abs' expects 1 arguments, but got 0"),
            (
                "Log2(8, 2)",
                "Function 'Log2' expects 1 arguments, but got 2",
            ),
            (
                "geodistance(1, 2, 3, 4)",
                "The function geodistance is not supported by Rations",
            ),
            (
                "case(1, 2)",
                "Function 'case' expects 3 arguments, but got 2",
            ),
            (
                "matched_terms(1, 2)",
                "Function 'matched_terms' expects between 0 and 1 arguments, but got 2",
            ),
            ("to_number(\"3 \")", "to_number: cannot convert string '3 '"),
            (
                "to_number(NULL)",
                "to_number: cannot convert string '(null)'",
            ),
            (
                "case(1, \"a\" + 1, 3)",
                "Could not convert value to a number",
            ),
            ("upper()", "Function 'upper' expects 1 arguments, but got 0"),
            (
                "split()",
                "Function 'split' expects between 1 and 3 arguments, but got 0",
            ),
            ("@f + 1", "Could not convert value to a number"),
            ("NULL < 1", "Error converting string '(null)' to number"),
            ("\"a\" < 1", "Error converting string 'a' to number"),
        ] {
            assert_eq!(run(source), Err(want.to_owned()), "{source}");
        }
    }

    fn limit(source: &str) -> Option<String> {
        match Expr::parse(source.as_bytes()) {
            Err(ParseError::Limit(message)) => Some(message),
            _ => None,
        }
    }

    fn nested(open: &str, close: &str, levels: usize) -> String {
        format!("{}@s{}", open.repeat(levels), close.repeat(levels))
    }

    #[test]
    fn nesting_up_to_the_bound_parses_and_one_more_is_refused() {
        for (open, close) in [("(", ")"), ("abs(", ")"), ("!", ""), ("@s ^ ", "")] {
            let mut source = nested(open, close, MAX_DEPTH);
            if open == "@s ^ " {
                source = format!("{}@s", "@s ^ ".repeat(MAX_DEPTH));
            }
            assert!(
                Expr::parse(source.as_bytes()).is_ok(),
                "{open}: {source:.40}"
            );
            let mut source = nested(open, close, MAX_DEPTH + 1);
            if open == "@s ^ " {
                source = format!("{}@s", "@s ^ ".repeat(MAX_DEPTH + 1));
            }
            let message = limit(&source).unwrap_or_else(|| panic!("{open}: not refused"));
            assert!(message.contains("128"), "{message}");
            assert!(message.contains("nested"), "{message}");
        }
    }

    #[test]
    fn terms_up_to_the_bound_parse_and_one_more_is_refused() {
        let sum = |terms: usize| vec!["@s"; terms].join(" + ");
        assert!(Expr::parse(sum(MAX_TERMS).as_bytes()).is_ok());
        let message = limit(&sum(MAX_TERMS + 1)).expect("one term over the bound");
        assert!(message.contains("1000"), "{message}");
        assert!(message.contains("terms"), "{message}");
        // Clauses of a filter: 500 of `@s > 0` are 1000 terms.
        let clauses = |n: usize| vec!["@s > 0"; n].join(" && ");
        assert!(Expr::parse(clauses(MAX_TERMS / 2).as_bytes()).is_ok());
        assert!(limit(&clauses(MAX_TERMS / 2 + 1)).is_some());
        // Function arguments count as terms too.
        let calls = vec!["abs(@s)"; MAX_TERMS / 2 + 1].join(" + ");
        assert!(limit(&calls).is_some());
    }

    #[test]
    fn other_errors_stay_syntax_errors() {
        assert!(matches!(Expr::parse(b"@s +"), Err(ParseError::Syntax(_))));
        assert!(matches!(Expr::parse(b"(@s"), Err(ParseError::Syntax(_))));
        assert!(Expr::parse(b"nope(1)").is_ok());
        // Deep and huge text that is not an expression stops at the bound, not at the end.
        assert!(limit(&"(".repeat(100_000)).is_some());
        assert!(limit(&"!".repeat(100_000)).is_some());
        assert!(limit(&format!("max({})", "1,".repeat(100_000))).is_some());
    }

    #[test]
    fn a_string_of_any_length_is_one_term() {
        let source = format!("strlen(\"{}\")", "é".repeat(200_000));
        // `strlen` counts bytes: two for each `é`.
        assert_eq!(run(&source), Ok("400000".to_owned()));
    }

    /// The longest and deepest expressions the bounds allow, built, checked, read, run, cloned
    /// and dropped on a thread with a small stack (a debug build's frames are large).
    #[test]
    fn the_largest_allowed_expressions_fit_in_a_small_stack() {
        let chain = vec!["@s"; MAX_TERMS].join(" + ");
        let rest = vec!["@s"; MAX_TERMS - 1].join(" + ");
        let and_chain = vec!["@s > 0"; MAX_TERMS / 2].join(" && ");
        let nests = [
            nested("(", ")", MAX_DEPTH),
            nested("abs(", ")", MAX_DEPTH),
            nested("!", "", MAX_DEPTH),
            // Nesting and a long chain at once.
            format!("{} + {}", nested("(", ")", MAX_DEPTH - 1), rest),
            format!("{}@s", "@s ^ ".repeat(MAX_DEPTH)),
        ];
        std::thread::Builder::new()
            .stack_size(STACK)
            .spawn(move || {
                let names = vec!["s".to_owned()];
                let value = Val::Num(1.0);
                for source in [chain, and_chain].into_iter().chain(nests) {
                    let expr = Expr::parse(source.as_bytes())
                        .unwrap_or_else(|e| panic!("{:.40}: {e}", source));
                    expr.check(&names).unwrap();
                    assert_eq!(expr.properties(), names);
                    expr.eval(&|_| &value).unwrap();
                    drop(expr.clone());
                    assert!(expr == expr.clone());
                    assert!(!format!("{expr:?}").is_empty());
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Half of what a test thread gets by default (2 MiB); a debug build needs about 650 KiB
    /// for the deepest nesting, so this fails if the frames grow much.
    const STACK: usize = 1024 * 1024;
}
