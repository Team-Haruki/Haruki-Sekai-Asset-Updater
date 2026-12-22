//! Master tables in columns, for clients that download them over the internet.
//!
//! A row per costume repeats every field's name and most of its values. Here a
//! table is `{"<column>": [cells]}`, and up to three more keys say how to read
//! the cells:
//!
//! - `__ENUM__`: `{"<column>": [values]}`; the cells are indexes into the values.
//! - `__OPTIONAL__`: `{"<column>": true}`; a `null` cell means that the row has
//!   no such field. A field that is `null` in some rows and missing in others
//!   counts as missing in all of them.
//! - `__DELTA__`: `{"<column>": true}`; every cell after the first is the
//!   difference from the one before it.
//!
//! An empty table is `[]`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write;

/// Integers up to this size are exact in JavaScript.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;
const NULL: &str = "null";

/// One field over all rows, as JSON text. `None` where a row does not have it.
struct Column<'a> {
    name: String,
    cells: Vec<Option<Cow<'a, str>>>,
}

/// Puts rows into columns: all fields, or only those in `fields`.
pub(crate) fn compact_table<'a>(
    rows: impl IntoIterator<Item = &'a str>,
    fields: Option<&[&str]>,
) -> Result<String, sonic_rs::Error> {
    let (columns, count) = columns(rows, fields)?;
    if count == 0 {
        return Ok("[]".to_string());
    }
    let (mut enums, mut optional, mut deltas, mut data) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for Column { name, cells } in &columns {
        let name = sonic_rs::to_string(name)?;
        if cells.iter().any(Option::is_none) {
            optional.push(format!("{name}:true"));
        }
        let mut text = array(cells.iter().map(|cell| cell.as_deref().unwrap_or(NULL)));
        if let Some(differences) = deltas_of(cells).filter(|deltas| deltas.len() < text.len()) {
            deltas.push(format!("{name}:true"));
            text = differences;
        } else if let Some((values, indexes)) = dictionary_of(cells) {
            enums.push(format!("{name}:{values}"));
            text = indexes;
        }
        data.push(format!("{name}:{text}"));
    }
    let mut table = format!("{{\"__ENUM__\":{{{}}}", enums.join(","));
    for (key, columns) in [("__OPTIONAL__", optional), ("__DELTA__", deltas)] {
        if !columns.is_empty() {
            // Writing to a string does not fail.
            let _ = write!(table, ",\"{key}\":{{{}}}", columns.join(","));
        }
    }
    for column in data {
        let _ = write!(table, ",{column}");
    }
    table.push('}');
    Ok(table)
}

fn columns<'a>(
    rows: impl IntoIterator<Item = &'a str>,
    fields: Option<&[&str]>,
) -> Result<(Vec<Column<'a>>, usize), sonic_rs::Error> {
    let mut columns: Vec<Column> = Vec::new();
    let mut places: HashMap<String, usize> = HashMap::new();
    let mut count = 0;
    for row in rows {
        for field in sonic_rs::to_object_iter(row) {
            let (name, value) = field?;
            if fields.is_some_and(|fields| !fields.contains(&&*name)) {
                continue;
            }
            let place = *places.entry(name.to_string()).or_insert_with(|| {
                let name = name.to_string();
                columns.push(Column {
                    name,
                    cells: Vec::new(),
                });
                columns.len() - 1
            });
            let cells = &mut columns[place].cells;
            // Rows before this one that lack it. A repeated name counts once.
            cells.resize(count, None);
            cells.push(Some(value.as_raw_cow()));
        }
        count += 1;
    }
    for column in &mut columns {
        column.cells.resize(count, None);
    }
    Ok((columns, count))
}

/// The first cell and the differences between neighbours, if every row has a
/// safe integer.
fn deltas_of(cells: &[Option<Cow<str>>]) -> Option<String> {
    let is_safe = |number: &i64| (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(number);
    let mut previous = 0;
    let mut deltas = Vec::with_capacity(cells.len());
    for cell in cells {
        let number = cell.as_ref()?.parse::<i64>().ok().filter(is_safe)?;
        let delta = Some(number - previous).filter(is_safe)?;
        deltas.push(delta.to_string());
        previous = number;
    }
    Some(array(deltas.iter().map(String::as_str)))
}

/// The different strings of a column that repeats them, and the index of each
/// cell's string.
fn dictionary_of(cells: &[Option<Cow<str>>]) -> Option<(String, String)> {
    let mut values: Vec<&str> = Vec::new();
    let mut places: HashMap<&str, usize> = HashMap::new();
    let mut indexes = Vec::with_capacity(cells.len());
    for cell in cells {
        let cell = cell.as_deref().filter(|cell| *cell != NULL);
        let Some(cell) = cell else {
            indexes.push(NULL.to_string());
            continue;
        };
        if !cell.starts_with('"') {
            return None;
        }
        let place = *places.entry(cell).or_insert_with(|| {
            values.push(cell);
            values.len() - 1
        });
        indexes.push(place.to_string());
    }
    let repeats = !values.is_empty() && values.len() * 2 <= cells.len();
    repeats.then(|| {
        let indexes = array(indexes.iter().map(String::as_str));
        (array(values.into_iter()), indexes)
    })
}

/// A JSON array of what is JSON already.
pub(crate) fn array<'a>(items: impl Iterator<Item = &'a str>) -> String {
    let mut array = String::from("[");
    for (index, item) in items.enumerate() {
        if index > 0 {
            array.push(',');
        }
        array.push_str(item);
    }
    array.push(']');
    array
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compact(rows: &[&str]) -> String {
        compact_table(rows.iter().copied(), None).unwrap()
    }

    #[test]
    fn columns_are_written_the_shortest_way() {
        let rows = [
            r#"{"id":1000,"name":"a","height":161.5,"color":1}"#,
            r#"{"id":1001,"name":"a","height":162.0,"color":2}"#,
            r#"{"id":1003,"name":"\"b\"","height":163.0,"color":1}"#,
            r#"{"id":1002,"name":"a","height":163.0,"color":2}"#,
        ];
        assert_eq!(
            compact(&rows),
            concat!(
                r#"{"__ENUM__":{"name":["a","\"b\""]},"__DELTA__":{"id":true},"#,
                r#""id":[1000,1,2,-1],"name":[0,0,1,0],"#,
                r#""height":[161.5,162.0,163.0,163.0],"color":[1,2,1,2]}"#
            )
        );
    }

    #[test]
    fn a_field_that_only_some_rows_have_is_optional() {
        let rows = [
            r#"{"id":1,"unit":null}"#,
            r#"{"id":2,"part":"hair","unit":"piapro"}"#,
            r#"{"id":3,"part":"hair","unit":"piapro"}"#,
            r#"{"id":4,"unit":"piapro","year":2020}"#,
        ];
        assert_eq!(
            compact(&rows),
            concat!(
                r#"{"__ENUM__":{"unit":["piapro"],"part":["hair"]},"#,
                r#""__OPTIONAL__":{"part":true,"year":true},"#,
                r#""id":[1,2,3,4],"unit":[null,0,0,0],"part":[null,0,0,null],"#,
                r#""year":[null,null,null,2020]}"#
            )
        );
        // The format has one way to write both.
        let rows = [r#"{"id":1,"year":null}"#, r#"{"id":2}"#];
        assert_eq!(
            compact(&rows),
            r#"{"__ENUM__":{},"__OPTIONAL__":{"year":true},"id":[1,2],"year":[null,null]}"#
        );
    }

    #[test]
    fn numbers_that_javascript_would_round_are_not_subtracted() {
        let rows = [r#"{"id":9007199254740993}"#, r#"{"id":9007199254740994}"#];
        assert_eq!(
            compact(&rows),
            r#"{"__ENUM__":{},"id":[9007199254740993,9007199254740994]}"#
        );
        // Each is safe, but not the way from one to the other.
        let rows = [r#"{"id":-9007199254740991}"#, r#"{"id":9007199254740991}"#];
        assert!(!compact(&rows).contains("__DELTA__"));
    }

    #[test]
    fn only_the_wanted_fields_are_kept() {
        let rows = [r#"{"id":1,"seq":5}"#, r#"{"seq":6,"id":2}"#];
        let table = compact_table(rows, Some(&["id"])).unwrap();
        assert_eq!(table, r#"{"__ENUM__":{},"id":[1,2]}"#);
        assert_eq!(compact(&[]), "[]");
        assert!(compact_table(["{"], None).is_err());
    }
}
