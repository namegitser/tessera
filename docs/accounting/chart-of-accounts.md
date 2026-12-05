# Chart of accounts (P03 §5; design addition, codes illustrative)

Balances are kept as **debit minus credit**: assets and expenses are normally positive, liabilities,
capital and income normally negative. Net assets = the sum of all 1xxx and 2xxx balances.

| Code | Account | Normal balance | Posted by |
| --- | --- | --- | --- |
| 1000 | Cash (per account and currency) | Debit | settlement, cash in lieu / dividend payment |
| 1100 | Investments at cost (incl. loans at par) | Debit | trades, corporate actions, PIK capitalisation |
| 1150 | Unrealised appreciation on investments | Debit | mark to market (longs) |
| 1200 | Interest receivable | Debit | loan interest accrual |
| 1205 | PIK interest receivable | Debit | PIK accrual |
| 1210 | Dividend receivable | Debit | corporate actions (ex-date) |
| 1220 | Cash-in-lieu / merger proceeds receivable | Debit | corporate actions |
| 1230 | Receivable for securities sold | Debit | sells, short sales (until settlement) |
| 2000 | Payable for securities purchased | Credit | buys, covers (until settlement) |
| 2050 | Securities sold short (incl. unrealised) | Credit | short sales, covers, mark to market (shorts) |
| 2100 | Accrued management fee | Credit | fees (session 4) |
| 2110 | Accrued performance fee | Credit | fees (session 4) |
| 2120 | Accrued borrow fee | Credit | borrow fee accrual |
| 2130 | Manufactured dividend payable | Credit | corporate actions on shorts |
| 2140 | Accrued debit interest | Credit | debit interest accrual |
| 3000 | Capital | Credit | subscriptions / redemptions |
| 4000 | Dividend income | Credit | corporate actions |
| 4010 | Interest income | Credit | loan interest accrual |
| 4020 | PIK interest income | Credit | PIK accrual |
| 4100 | Realised gain | Credit | lot closures, cash in lieu, mergers |
| 4200 | Change in unrealised (price) | Credit | mark to market |
| 4210 | FX translation | Credit | mark to market (non-USD positions) |
| 5000 | Management fee expense | Debit | fees (session 4) |
| 5010 | Performance fee expense | Debit | fees (session 4) |
| 5020 | Borrow fee expense | Debit | borrow fee accrual |
| 5030 | Manufactured dividend expense | Debit | corporate actions on shorts |
| 5040 | Debit interest expense | Debit | debit interest accrual |

Invariants (checked in code, and as a block-severity DQ check from P06): every entry balances per
currency; every line has exactly one side non-zero; the trial balance sums to zero; journal-derived
net assets equal NAV.
