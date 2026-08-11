const keywords = /\b(ADD|ALTER|AND|AS|ASSERT|BEGINNING|BY|CHANGES|CREATE|DELETE|DESCRIBE|DROP|EMIT|END|EXPLAIN|EXTENDED|FROM|FULL|FUNCTIONS|GROUP|HAVING|IF|INSERT|INTO|JOIN|KEY|LEFT|LIKE|LIMIT|LIST|OR|PARTITIONS|PRINT|PROPERTIES|QUERIES|QUERY|REPLACE|RIGHT|RUN|SELECT|SET|SHOW|SOURCE|STREAM|STREAMS|TABLE|TABLES|TERMINATE|TOPICS|UNSET|VALUES|WHERE|WINDOW|WITH)\b/gi;
const tokenPattern = /(--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|`(?:``|[^`])*`|\b\d+(?:\.\d+)?\b|\b(?:ADD|ALTER|AND|AS|ASSERT|BEGINNING|BY|CHANGES|CREATE|DELETE|DESCRIBE|DROP|EMIT|END|EXPLAIN|EXTENDED|FROM|FULL|FUNCTIONS|GROUP|HAVING|IF|INSERT|INTO|JOIN|KEY|LEFT|LIKE|LIMIT|LIST|OR|PARTITIONS|PRINT|PROPERTIES|QUERIES|QUERY|REPLACE|RIGHT|RUN|SELECT|SET|SHOW|SOURCE|STREAM|STREAMS|TABLE|TABLES|TERMINATE|TOPICS|UNSET|VALUES|WHERE|WINDOW|WITH)\b)/gi;

export function highlightKSQL(sql: string): string {
  let cursor = 0; let result = "";
  for (const match of sql.matchAll(tokenPattern)) {
    result += escapeHTML(sql.slice(cursor, match.index));
    const token = match[0];
    const kind = token.startsWith("--") || token.startsWith("/*") ? "comment" : token.startsWith("'") ? "string" : token.startsWith("`") ? "identifier" : /^\d/.test(token) ? "number" : "keyword";
    result += `<span class="sql-${kind}">${escapeHTML(token)}</span>`; cursor = (match.index ?? 0) + token.length;
  }
  return result + escapeHTML(sql.slice(cursor));
}

export function formatKSQL(sql: string): string {
  return sql.trim().replace(keywords, (word) => word.toUpperCase()).replace(/\s+(FROM|WHERE|GROUP BY|HAVING|EMIT|LIMIT|WITH)\b/gi, "\n$1").replace(/;\s*/g, ";\n\n").trim();
}

function escapeHTML(value: string): string { return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;"); }
