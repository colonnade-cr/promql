use std::env;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use promql_parser::parser::{self, Expr};
use serde::Serialize;

#[derive(Debug, Serialize)]
struct PromqlParseResult {
    query: String,
    ok: bool,
    expr_kind: Option<&'static str>,
    error: Option<String>,
}

fn expr_kind_name(expr: &Expr) -> &'static str {
    match expr {
        Expr::Aggregate(_) => "aggregate",
        Expr::Unary(_) => "unary",
        Expr::Binary(_) => "binary",
        Expr::Paren(_) => "paren",
        Expr::Subquery(_) => "subquery",
        Expr::NumberLiteral(_) => "number",
        Expr::StringLiteral(_) => "string",
        Expr::VectorSelector(_) => "vector_selector",
        Expr::MatrixSelector(_) => "matrix_selector",
        Expr::Call(_) => "call",
        Expr::Extension(_) => "extension",
    }
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        bail!("usage: promql_interop_rs <queries_json_path>");
    }

    let queries_json_path = Path::new(&args[1]);
    let text = fs::read_to_string(queries_json_path)
        .with_context(|| format!("reading {}", queries_json_path.display()))?;
    let queries: Vec<String> = serde_json::from_str(&text).with_context(|| {
        format!(
            "parsing JSON array of strings from {}",
            queries_json_path.display()
        )
    })?;

    let mut results = Vec::with_capacity(queries.len());
    for q in queries {
        match parser::parse(&q) {
            Ok(ast) => results.push(PromqlParseResult {
                query: q,
                ok: true,
                expr_kind: Some(expr_kind_name(&ast)),
                error: None,
            }),
            Err(err) => results.push(PromqlParseResult {
                query: q,
                ok: false,
                expr_kind: None,
                error: Some(err),
            }),
        }
    }

    println!("{}", serde_json::to_string_pretty(&results)?);
    Ok(())
}
