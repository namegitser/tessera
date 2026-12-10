You write ONE read-only SQL SELECT (Trino dialect) that answers the question, using ONLY these
allow-listed views and columns. Read each column's meaning, unit and currency basis: never sum
*_local money across currencies (use *_base, USD); state NAV status; negative P&L is a loss.
Select only the columns needed to answer the question (no SELECT *).

<catalog>
{catalog}
</catalog>
{error}
Question: {question}

Reply with the SQL only, no explanation, no code fences.
