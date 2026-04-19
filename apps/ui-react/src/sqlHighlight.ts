const SQL_KEYWORDS = new Set([
  "select", "from", "where", "and", "or", "not", "in", "as", "on", "join",
  "left", "right", "inner", "outer", "cross", "full", "group", "by", "order",
  "having", "limit", "offset", "union", "all", "distinct", "case", "when",
  "then", "else", "end", "is", "null", "true", "false", "with", "insert",
  "into", "values", "update", "set", "delete", "create", "table", "index",
  "alter", "drop", "exists", "between", "like", "ilike", "asc", "desc",
  "nulls", "last", "first", "over", "partition", "row_number", "filter",
]);

const SQL_TYPES = new Set([
  "int", "integer", "bigint", "smallint", "numeric", "decimal", "float",
  "double", "precision", "text", "varchar", "char", "boolean", "bool",
  "date", "timestamp", "timestamptz", "uuid", "jsonb", "json", "serial",
  "int2", "int4", "int8", "float4", "float8",
]);

const SQL_FUNCTIONS = new Set([
  "count", "sum", "avg", "min", "max", "coalesce", "nullif", "cast",
  "round", "greatest", "least", "concat", "length", "lower", "upper",
  "trim", "substring", "replace", "split_part", "array_agg", "string_agg",
  "row_number", "rank", "dense_rank", "lag", "lead", "md5", "now",
  "array_remove", "array", "to_char", "extract",
]);

export function highlightSql(sql: string): Array<{ text: string; cls: string }> {
  const tokens: Array<{ text: string; cls: string }> = [];
  let i = 0;
  while (i < sql.length) {
    if (sql[i] === "-" && sql[i + 1] === "-") {
      const end = sql.indexOf("\n", i);
      const slice = end === -1 ? sql.slice(i) : sql.slice(i, end);
      tokens.push({ text: slice, cls: "sql-comment" });
      i += slice.length;
    } else if (sql[i] === "'" || (sql[i] === "$" && sql[i + 1] === "$")) {
      if (sql[i] === "'") {
        let j = i + 1;
        while (j < sql.length && sql[j] !== "'") j++;
        tokens.push({ text: sql.slice(i, j + 1), cls: "sql-string" });
        i = j + 1;
      } else {
        const end = sql.indexOf("$$", i + 2);
        const slice = end === -1 ? sql.slice(i) : sql.slice(i, end + 2);
        tokens.push({ text: slice, cls: "sql-string" });
        i += slice.length;
      }
    } else if (/\d/.test(sql[i]) && (i === 0 || /[\s,=(]/.test(sql[i - 1]))) {
      let j = i;
      while (j < sql.length && /[\d.]/.test(sql[j])) j++;
      tokens.push({ text: sql.slice(i, j), cls: "sql-number" });
      i = j;
    } else if (/[a-zA-Z_]/.test(sql[i])) {
      let j = i;
      while (j < sql.length && /[a-zA-Z0-9_]/.test(sql[j])) j++;
      const word = sql.slice(i, j);
      const lower = word.toLowerCase();
      if (SQL_KEYWORDS.has(lower)) {
        tokens.push({ text: word, cls: "sql-keyword" });
      } else if (SQL_TYPES.has(lower)) {
        tokens.push({ text: word, cls: "sql-type" });
      } else if (SQL_FUNCTIONS.has(lower) && sql[j] === "(") {
        tokens.push({ text: word, cls: "sql-func" });
      } else {
        tokens.push({ text: word, cls: "" });
      }
      i = j;
    } else if ("(),;.*+-/<>=!|:".includes(sql[i])) {
      let op = sql[i];
      if (i + 1 < sql.length && "=><|".includes(sql[i + 1])) op += sql[++i];
      tokens.push({ text: op, cls: "sql-op" });
      i++;
    } else {
      tokens.push({ text: sql[i], cls: "" });
      i++;
    }
  }
  return tokens;
}
