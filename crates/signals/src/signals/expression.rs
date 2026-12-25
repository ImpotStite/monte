//! `Expression` signal.
//!
//! Parameters:
//! - `expression`: expression string using variables `s0`, `s1`, ...
//! - `signals`: signal ids referenced by variable index.
//!
//! Behavior:
//! - Depends on every signal in `signals`.
//! - Recomputes whenever any dependency value or validity changes.
//! - Supports numeric literals, variables, parentheses, `+`, `-`, `*`, `/`,
//!   unary `-`, unary `!`, comparisons (`>`, `>=`, `<`, `<=`, `==`, `!=`), and
//!   scalar functions including lazy `if(condition, true_value, false_value)`.
//!   See `docs/signals/expression.md` for the function list.
//! - Comparisons emit `1.0` for true and `0.0` for false.
//! - Unary `!` emits `1.0` when its input is `0.0`, otherwise `0.0`.
//! - Is valid only when every referenced input signal needed for evaluation is
//!   valid and finite, and every evaluated subexpression and final result is
//!   finite (`NaN` and `±inf` invalidate the expression, including inside
//!   comparisons, `!`, `if(...)`, `min(...)`, `max(...)`, `sign(...)`, and
//!   `clamp(...)`).
//! - Recomputes during after-packet cleanup when any dependency changes during
//!   that phase.

use monte_config::SignalConfig;
use monte_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_array_param, required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompareOp {
    Gt,
    Gte,
    Lt,
    Lte,
    Eq,
    Neq,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Function {
    Min,
    Max,
    Exp,
    Abs,
    Clamp,
    Ln,
    Log1p,
    Tanh,
    Sqrt,
    Pow,
    Sign,
    If,
    Floor,
    Mod,
    Expm1,
    Asinh,
    Erf,
    Erfc,
    Sin,
    Cos,
    Atan,
    Ceil,
    Round,
    Log2,
    Sigmoid,
    Softplus,
    Hypot,
}

#[derive(Clone, Debug, PartialEq)]
enum Expr {
    Number(f64),
    Var(usize),
    Neg(Box<Expr>),
    Not(Box<Expr>),
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Compare {
        op: CompareOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Function {
        function: Function,
        args: Vec<Expr>,
    },
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Number(f64),
    Var(usize),
    Ident(String),
    Plus,
    Minus,
    Star,
    Slash,
    Bang,
    Gt,
    Gte,
    Lt,
    Lte,
    EqEq,
    BangEq,
    LParen,
    RParen,
    Comma,
}

#[derive(Clone, Debug)]
struct ExpressionSignal {
    id: SignalId,
    expression: Expr,
    inputs: Vec<Dependency>,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for ExpressionSignal {
    fn packet_formula(&mut self) -> Option<&mut dyn crate::PacketFormula> {
        Some(self)
    }

    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        for input in &mut self.inputs {
            input.resolve(ctx);
        }
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl ExpressionSignal {
    fn recompute(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.set_number_and_validity(crate::PacketFormula::evaluate(self, ctx))
    }
}

impl crate::PacketFormula for ExpressionSignal {
    fn evaluate(&self, ctx: &SignalContext) -> Option<f64> {
        self.expression.eval(ctx, &self.inputs)
    }
}

impl MutableSignalState for ExpressionSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

impl Expr {
    fn eval(&self, ctx: &SignalContext, dependencies: &[Dependency]) -> Option<f64> {
        self.eval_raw(ctx, dependencies)
            .filter(|value| value.is_finite())
    }

    fn eval_raw(&self, ctx: &SignalContext, dependencies: &[Dependency]) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Var(index) => ctx.valid_finite_number(dependencies.get(*index)?),
            Self::Neg(expr) => Some(-expr.eval(ctx, dependencies)?),
            Self::Not(expr) => Some(if expr.eval(ctx, dependencies)? == 0.0 {
                1.0
            } else {
                0.0
            }),
            Self::Binary { op, left, right } => {
                let left = left.eval(ctx, dependencies)?;
                let right = right.eval(ctx, dependencies)?;
                Some(match op {
                    BinaryOp::Add => left + right,
                    BinaryOp::Sub => left - right,
                    BinaryOp::Mul => left * right,
                    BinaryOp::Div => left / right,
                })
            }
            Self::Compare { op, left, right } => {
                let left = left.eval(ctx, dependencies)?;
                let right = right.eval(ctx, dependencies)?;
                let result = match op {
                    CompareOp::Gt => left > right,
                    CompareOp::Gte => left >= right,
                    CompareOp::Lt => left < right,
                    CompareOp::Lte => left <= right,
                    CompareOp::Eq => left == right,
                    CompareOp::Neq => left != right,
                };
                Some(if result { 1.0 } else { 0.0 })
            }
            Self::Function { function, args } => match function {
                Function::Min => args
                    .iter()
                    .map(|arg| arg.eval(ctx, dependencies))
                    .try_fold(f64::INFINITY, |best, value| Some(best.min(value?))),
                Function::Max => args
                    .iter()
                    .map(|arg| arg.eval(ctx, dependencies))
                    .try_fold(f64::NEG_INFINITY, |best, value| Some(best.max(value?))),
                Function::Exp => Some(libm::exp(args.first()?.eval(ctx, dependencies)?)),
                Function::Expm1 => Some(libm::expm1(args.first()?.eval(ctx, dependencies)?)),
                Function::Asinh => Some(libm::asinh(args.first()?.eval(ctx, dependencies)?)),
                Function::Erf => Some(libm::erf(args.first()?.eval(ctx, dependencies)?)),
                Function::Erfc => Some(libm::erfc(args.first()?.eval(ctx, dependencies)?)),
                Function::Sin => Some(libm::sin(args.first()?.eval(ctx, dependencies)?)),
                Function::Cos => Some(libm::cos(args.first()?.eval(ctx, dependencies)?)),
                Function::Atan => Some(libm::atan(args.first()?.eval(ctx, dependencies)?)),
                Function::Ceil => Some(libm::ceil(args.first()?.eval(ctx, dependencies)?)),
                Function::Round => Some(libm::round(args.first()?.eval(ctx, dependencies)?)),
                Function::Log2 => Some(libm::log2(args.first()?.eval(ctx, dependencies)?)),
                Function::Sigmoid => Some(sigmoid(args.first()?.eval(ctx, dependencies)?)),
                Function::Softplus => Some(softplus(args.first()?.eval(ctx, dependencies)?)),
                Function::Hypot => Some(libm::hypot(
                    args.first()?.eval(ctx, dependencies)?,
                    args.get(1)?.eval(ctx, dependencies)?,
                )),
                Function::Abs => Some(args.first()?.eval(ctx, dependencies)?.abs()),
                Function::Clamp => Some(clamp_value(
                    args.first()?.eval(ctx, dependencies)?,
                    args.get(1)?.eval(ctx, dependencies)?,
                    args.get(2)?.eval(ctx, dependencies)?,
                )),
                Function::Ln => Some(libm::log(args.first()?.eval(ctx, dependencies)?)),
                Function::Log1p => Some(libm::log1p(args.first()?.eval(ctx, dependencies)?)),
                Function::Tanh => Some(libm::tanh(args.first()?.eval(ctx, dependencies)?)),
                Function::Sqrt => Some(args.first()?.eval(ctx, dependencies)?.sqrt()),
                Function::Pow => Some(libm::pow(
                    args.first()?.eval(ctx, dependencies)?,
                    args.get(1)?.eval(ctx, dependencies)?,
                )),
                Function::Sign => Some(sign_value(args.first()?.eval(ctx, dependencies)?)),
                Function::If => {
                    let condition = args.first()?.eval(ctx, dependencies)?;
                    if condition != 0.0 {
                        args.get(1)?.eval(ctx, dependencies)
                    } else {
                        args.get(2)?.eval(ctx, dependencies)
                    }
                }
                Function::Floor => Some(args.first()?.eval(ctx, dependencies)?.floor()),
                Function::Mod => {
                    let a = args.first()?.eval(ctx, dependencies)?;
                    let b = args.get(1)?.eval(ctx, dependencies)?;
                    if b == 0.0 {
                        None
                    } else {
                        let remainder = a.rem_euclid(b);
                        // Adding |b| to a tiny negative remainder can round up to |b|.
                        // Keep it in the final bucket of the period (e.g. hour 23).
                        Some(if remainder == b.abs() {
                            b.abs().next_down()
                        } else {
                            remainder
                        })
                    }
                }
            },
        }
    }

    fn max_var_index(&self) -> Option<usize> {
        match self {
            Self::Number(_) => None,
            Self::Var(index) => Some(*index),
            Self::Neg(expr) | Self::Not(expr) => expr.max_var_index(),
            Self::Binary { left, right, .. } | Self::Compare { left, right, .. } => {
                left.max_var_index().max(right.max_var_index())
            }
            Self::Function { args, .. } => args.iter().filter_map(Self::max_var_index).max(),
        }
    }
}

// Keep the exponent nonpositive so both transforms stay finite for large inputs.
fn sigmoid(x: f64) -> f64 {
    let e = libm::exp(-x.abs());
    if x >= 0.0 {
        1.0 / (1.0 + e)
    } else {
        e / (1.0 + e)
    }
}

fn softplus(x: f64) -> f64 {
    x.max(0.0) + libm::log1p(libm::exp(-x.abs()))
}

fn clamp_value(value: f64, min: f64, max: f64) -> f64 {
    if value.is_nan() || min.is_nan() || max.is_nan() || min > max {
        f64::NAN
    } else {
        value.max(min).min(max)
    }
}

fn sign_value(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else if value > 0.0 {
        1.0
    } else if value < 0.0 {
        -1.0
    } else {
        0.0
    }
}

pub(crate) fn build_expression_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let expression = required_string_param(config, "expression")?;
    let dependencies = required_signal_id_array_param(config, "signals")?;
    let parsed = parse_expression(&expression).map_err(|message| BuildError::InvalidField {
        signal: config.id.clone(),
        field: "expression".to_owned(),
        message,
    })?;
    if let Some(index) = parsed.max_var_index()
        && index >= dependencies.len()
    {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "expression".to_owned(),
            message: format!(
                "references s{index}, but only {} input signals were provided",
                dependencies.len()
            ),
        });
    }

    Ok(Box::new(ExpressionSignal {
        id: required_id(config)?,
        expression: parsed,
        inputs: dependencies.iter().cloned().map(Dependency::new).collect(),
        dependencies,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn parse_expression(input: &str) -> Result<Expr, String> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(tokens);
    let expr = parser.parse_comparison()?;
    if parser.peek().is_some() {
        return Err(format!("unexpected token {}", parser.describe_peek()));
    }
    Ok(expr)
}

fn tokenize(input: &str) -> Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < input.len() {
        let Some(ch) = input[index..].chars().next() else {
            break;
        };
        if ch.is_whitespace() {
            index += ch.len_utf8();
            continue;
        }

        match ch {
            '+' => {
                tokens.push(Token::Plus);
                index += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                index += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                index += 1;
            }
            '/' => {
                tokens.push(Token::Slash);
                index += 1;
            }
            '!' => {
                if input[index + 1..].starts_with('=') {
                    tokens.push(Token::BangEq);
                    index += 2;
                } else {
                    tokens.push(Token::Bang);
                    index += 1;
                }
            }
            '(' => {
                tokens.push(Token::LParen);
                index += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                index += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                index += 1;
            }
            '>' => {
                if input[index + 1..].starts_with('=') {
                    tokens.push(Token::Gte);
                    index += 2;
                } else {
                    tokens.push(Token::Gt);
                    index += 1;
                }
            }
            '<' => {
                if input[index + 1..].starts_with('=') {
                    tokens.push(Token::Lte);
                    index += 2;
                } else {
                    tokens.push(Token::Lt);
                    index += 1;
                }
            }
            '=' => {
                if input[index + 1..].starts_with('=') {
                    tokens.push(Token::EqEq);
                    index += 2;
                } else {
                    return Err("expected '=' after '='".to_owned());
                }
            }
            '0'..='9' | '.' => {
                let (token, next_index) = tokenize_number(input, index)?;
                tokens.push(token);
                index = next_index;
            }
            _ if ch.is_ascii_alphabetic() || ch == '_' => {
                let (token, next_index) = tokenize_ident(input, index)?;
                tokens.push(token);
                index = next_index;
            }
            _ => return Err(format!("unexpected character '{ch}'")),
        }
    }
    Ok(tokens)
}

fn tokenize_number(input: &str, start: usize) -> Result<(Token, usize), String> {
    let bytes = input.as_bytes();
    let mut index = start;
    let mut saw_digit = false;

    while index < input.len() && bytes[index].is_ascii_digit() {
        index += 1;
        saw_digit = true;
    }
    if index < input.len() && bytes[index] == b'.' {
        index += 1;
        while index < input.len() && bytes[index].is_ascii_digit() {
            index += 1;
            saw_digit = true;
        }
    }
    if !saw_digit {
        return Err("expected digit in numeric literal".to_owned());
    }
    if index < input.len() && matches!(bytes[index], b'e' | b'E') {
        let exponent_start = index;
        index += 1;
        if index < input.len() && matches!(bytes[index], b'+' | b'-') {
            index += 1;
        }
        let mut saw_exponent_digit = false;
        while index < input.len() && bytes[index].is_ascii_digit() {
            index += 1;
            saw_exponent_digit = true;
        }
        if !saw_exponent_digit {
            return Err("expected exponent digits in numeric literal".to_owned());
        }
        debug_assert!(index > exponent_start);
    }

    let raw = &input[start..index];
    let value = raw
        .parse::<f64>()
        .map_err(|_| format!("invalid numeric literal {raw}"))?;
    Ok((Token::Number(value), index))
}

fn tokenize_ident(input: &str, start: usize) -> Result<(Token, usize), String> {
    let mut end = start;
    while end < input.len() {
        let Some(ch) = input[end..].chars().next() else {
            break;
        };
        if ch.is_ascii_alphanumeric() || ch == '_' {
            end += ch.len_utf8();
        } else {
            break;
        }
    }

    let ident = &input[start..end];
    if let Some(var_index) = ident.strip_prefix('s')
        && !var_index.is_empty()
        && var_index.chars().all(|ch| ch.is_ascii_digit())
    {
        let var_index = var_index
            .parse::<usize>()
            .map_err(|_| format!("variable {ident} is too large"))?;
        return Ok((Token::Var(var_index), end));
    }
    Ok((Token::Ident(ident.to_owned()), end))
}

struct Parser {
    tokens: Vec<Token>,
    index: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, index: 0 }
    }

    fn parse_comparison(&mut self) -> Result<Expr, String> {
        let left = self.parse_add_sub()?;
        let Some(op) = self.parse_compare_op() else {
            return Ok(left);
        };
        let right = self.parse_add_sub()?;
        Ok(Expr::Compare {
            op,
            left: Box::new(left),
            right: Box::new(right),
        })
    }

    fn parse_add_sub(&mut self) -> Result<Expr, String> {
        let mut expr = self.parse_mul_div()?;
        loop {
            let op = match self.peek() {
                Some(Token::Plus) => BinaryOp::Add,
                Some(Token::Minus) => BinaryOp::Sub,
                _ => break,
            };
            self.index += 1;
            let right = self.parse_mul_div()?;
            expr = Expr::Binary {
                op,
                left: Box::new(expr),
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_mul_div(&mut self) -> Result<Expr, String> {
        let mut expr = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Some(Token::Star) => BinaryOp::Mul,
                Some(Token::Slash) => BinaryOp::Div,
                _ => break,
            };
            self.index += 1;
            let right = self.parse_unary()?;
            expr = Expr::Binary {
                op,
                left: Box::new(expr),
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_unary(&mut self) -> Result<Expr, String> {
        match self.peek() {
            Some(Token::Minus) => {
                self.index += 1;
                Ok(Expr::Neg(Box::new(self.parse_unary()?)))
            }
            Some(Token::Bang) => {
                self.index += 1;
                Ok(Expr::Not(Box::new(self.parse_unary()?)))
            }
            _ => self.parse_primary(),
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, String> {
        match self.peek().cloned() {
            Some(Token::Number(value)) => {
                self.index += 1;
                Ok(Expr::Number(value))
            }
            Some(Token::Var(index)) => {
                self.index += 1;
                Ok(Expr::Var(index))
            }
            Some(Token::Ident(ident)) => {
                self.index += 1;
                self.parse_function_call(ident)
            }
            Some(Token::LParen) => {
                self.index += 1;
                let expr = self.parse_comparison()?;
                self.expect_rparen()?;
                Ok(expr)
            }
            Some(_) => Err(format!("unexpected token {}", self.describe_peek())),
            None => Err("unexpected end of expression".to_owned()),
        }
    }

    fn parse_function_call(&mut self, ident: String) -> Result<Expr, String> {
        let function = match ident.as_str() {
            "min" => Function::Min,
            "max" => Function::Max,
            "exp" => Function::Exp,
            "abs" => Function::Abs,
            "clamp" => Function::Clamp,
            "ln" => Function::Ln,
            "log1p" => Function::Log1p,
            "tanh" => Function::Tanh,
            "sqrt" => Function::Sqrt,
            "pow" => Function::Pow,
            "sign" => Function::Sign,
            "if" => Function::If,
            "floor" => Function::Floor,
            "mod" => Function::Mod,
            "expm1" => Function::Expm1,
            "asinh" => Function::Asinh,
            "erf" => Function::Erf,
            "erfc" => Function::Erfc,
            "sin" => Function::Sin,
            "cos" => Function::Cos,
            "atan" => Function::Atan,
            "ceil" => Function::Ceil,
            "round" => Function::Round,
            "log2" => Function::Log2,
            "sigmoid" => Function::Sigmoid,
            "softplus" => Function::Softplus,
            "hypot" => Function::Hypot,
            _ => return Err(format!("unknown function {ident}")),
        };
        self.expect_lparen()?;
        let mut args = Vec::new();
        if matches!(self.peek(), Some(Token::RParen)) {
            self.index += 1;
        } else {
            loop {
                args.push(self.parse_comparison()?);
                match self.peek() {
                    Some(Token::Comma) => self.index += 1,
                    Some(Token::RParen) => {
                        self.index += 1;
                        break;
                    }
                    _ => return Err(format!("expected ',' or ')', got {}", self.describe_peek())),
                }
            }
        }

        let error = match function {
            Function::Min | Function::Max => args.is_empty().then_some("at least one argument"),
            Function::Clamp | Function::If => {
                (args.len() != 3).then_some("exactly three arguments")
            }
            Function::Pow | Function::Mod | Function::Hypot => {
                (args.len() != 2).then_some("exactly two arguments")
            }
            _ => (args.len() != 1).then_some("exactly one argument"),
        };
        if let Some(expected) = error {
            return Err(format!("{ident} requires {expected}"));
        }
        Ok(Expr::Function { function, args })
    }

    fn parse_compare_op(&mut self) -> Option<CompareOp> {
        let op = match self.peek()? {
            Token::Gt => CompareOp::Gt,
            Token::Gte => CompareOp::Gte,
            Token::Lt => CompareOp::Lt,
            Token::Lte => CompareOp::Lte,
            Token::EqEq => CompareOp::Eq,
            Token::BangEq => CompareOp::Neq,
            _ => return None,
        };
        self.index += 1;
        Some(op)
    }

    fn expect_lparen(&mut self) -> Result<(), String> {
        match self.peek() {
            Some(Token::LParen) => {
                self.index += 1;
                Ok(())
            }
            _ => Err(format!("expected '(', got {}", self.describe_peek())),
        }
    }

    fn expect_rparen(&mut self) -> Result<(), String> {
        match self.peek() {
            Some(Token::RParen) => {
                self.index += 1;
                Ok(())
            }
            _ => Err(format!("expected ')', got {}", self.describe_peek())),
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.index)
    }

    fn describe_peek(&self) -> String {
        self.peek()
            .map(describe_token)
            .unwrap_or_else(|| "end of expression".to_owned())
    }
}

fn describe_token(token: &Token) -> String {
    match token {
        Token::Number(value) => format!("number {value}"),
        Token::Var(index) => format!("s{index}"),
        Token::Ident(value) => value.clone(),
        Token::Plus => "+".to_owned(),
        Token::Minus => "-".to_owned(),
        Token::Star => "*".to_owned(),
        Token::Slash => "/".to_owned(),
        Token::Bang => "!".to_owned(),
        Token::Gt => ">".to_owned(),
        Token::Gte => ">=".to_owned(),
        Token::Lt => "<".to_owned(),
        Token::Lte => "<=".to_owned(),
        Token::EqEq => "==".to_owned(),
        Token::BangEq => "!=".to_owned(),
        Token::LParen => "(".to_owned(),
        Token::RParen => ")".to_owned(),
        Token::Comma => ",".to_owned(),
    }
}

#[cfg(test)]
#[path = "expression/tests.rs"]
mod tests;
