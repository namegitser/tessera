# All tech services and tools — the Tessera stack as one story

Engineering tools are complicated names for things people already do every day: writing in a shared notebook, checking groceries before cooking, keeping a spare key, following a recipe in order. This document tells one story, a single day at one investment fund. Each tool appears at the moment the story runs into a problem that tool was invented to solve. By the end you should know what every technology in Tessera does, why it exists, and where it sits in the picture.

The full architecture is in [arch.png](arch.png). For the formal reference on each tool (alternatives considered, configuration, trade-offs), see the Tech Doc. The build plan is in [Phases/](Phases/README.md).

---

## 1. The problem

Tessera Capital looks after about USD 500 million of other people's money in three "books": US shares (bought and short-sold), Indian shares, and loans made directly to companies. Every evening the fund must answer, to the cent:

- What do we own?
- What is it worth?
- Why did that value change today?
- Do our records agree with our bank's?
- How much could we lose tomorrow?

Then it must prove all of it to investors, auditors and regulators. Investors buy into and sell out of the fund at one number: the **NAV per share**, the value of one share of the fund. A wrong NAV means real people pay the wrong price. A late one breaks promises.

Done by hand, this is spreadsheets, emails and late nights. Tessera is the platform that does it automatically, explains every number, and uses AI only where judgement helps, never for the arithmetic.

## 2. The running example: Day 1

We follow one small slice of the fund through a single day. The numbers come from the Domain Doc, Part 22.

| At the start of Day 1 | |
|---|---|
| Stock A (US) | We own 1,000 shares, last price 110.00 |
| Stock B (US) | We are *short* 500 shares at 48.00 (we borrowed and sold them, betting the price falls) |
| Stock C (India) | We own 2,000 shares at INR 1,000; 84.00 rupees per dollar |
| Loan L1 | We lent USD 500,000 at 11.30% a year |
| NAV | USD 1,609,809.52 over 100,000 shares = **16.0981** per share |

During Day 1:
- The portfolio manager buys **200 more shares of A at 112.00** (USD 20 commission).
- A pays a **USD 0.50 dividend**.
- B **splits 2-for-1**, so our short becomes 1,000 shares at half the price.
- The loan agent emails an **interest-rate notice**.
- The prime broker (our bank) sends a file that **still shows B as 500 shares**.

At the close, NAV must come out at **16.1658**, with every dollar of the change explained.

## 3. The cast: every tool, in one line

| Tool | What it does, in plain words | Why Tessera needs it |
|---|---|---|
| **Java 21, Spring Boot** | A programming language, and a ready-made frame for building services in it | The trade generator (our pretend order system) and the reliable back-office services |
| **Kotlin** | A shorter, safer language that runs on the same engine as Java | The security master service |
| **Gradle** | Builds and packages Java/Kotlin code | One build for all JVM projects |
| **Faker** | Invents realistic names and companies | Simulated borrowers and counterparties |
| **PostgreSQL** (Amazon RDS) | A classic database for many small, safe updates | Security master, approvals, audit trail, app metadata |
| **Flyway, Alembic** | Version-controlled "renovation plans" for a database's structure | Schema changes applied in order, the same everywhere |
| **Apache Kafka** (Amazon MSK) | A shared, append-only log that many readers can replay | Every trade and price tick is written once and read by many |
| **Apache Avro** | A compact, typed format for messages | Trades travel small and unambiguous |
| **Confluent Schema Registry** | The library of agreed message templates | Stops a sender silently breaking every reader |
| **confluent-kafka-python** | Python's connection to Kafka | Python simulators and jobs read and write Kafka |
| **Apache Flink** (Managed Service for Apache Flink) | Processes endless streams while remembering running totals, safely | Live positions and P&L within seconds |
| **Redis** (Amazon ElastiCache) | A whiteboard in memory, read in under a millisecond | Latest prices and positions for screens; online features; AI answer cache |
| **httpx, tenacity** | Fetch from websites and politely retry when they fail | Pulling real prices, FX rates and reference data |
| **atmoz/sftp, AWS Transfer Family, Paramiko** | A secure file drop box, and a client to use it | Brokers deliver their statements as files |
| **Mailpit** | A pretend email inbox | Loan notices that arrive as emails |
| **Jinja2, reportlab** | Fill-in-the-blanks templates, and a PDF printer | Generating realistic loan notices |
| **Amazon S3, MinIO** | A bottomless, cheap warehouse for files (MinIO is the laptop version) | Everything ever received or computed is stored here |
| **Apache Parquet** | A file that stores a table column by column | Fast, small analytical files |
| **Apache Iceberg** | Turns a folder of files into a real table with history and undo | Safe concurrent writes, time travel, schema changes |
| **Iceberg REST catalog, AWS Glue Data Catalog** | The index card saying where each table lives | Every engine finds the same tables |
| **Apache Spark / PySpark** | Splits one big computation across many workers | Loading, cleaning and the fund engines over millions of rows |
| **AWS Glue jobs, EMR Serverless** | Rent-by-the-minute Spark in AWS | No always-on cluster to pay for |
| **Polars, DuckDB** | Fast single-machine data tools | Small jobs and checks without Spark's weight |
| **Python Decimal, Java BigDecimal** | Exact decimal arithmetic | Money never suffers float rounding |
| **pytest, chispa, Hypothesis, jqwik, JUnit 5, Testcontainers** | Automatic checks; Spark table comparisons; tests that invent thousands of cases; real databases in throwaway containers | Proving the money logic is right before it runs |
| **Apache Airflow** (Amazon MWAA) | Runs steps in the right order, waits, retries, re-runs past days | The evening close |
| **AWS Glue Workflows** | AWS's small built-in step runner | The vendor-data sub-flow in the cloud |
| **Great Expectations** | Automatic inspection of data before it is used | Blocks bad data from reaching the NAV |
| **OpenLineage, Marquez** | Records which data made which data, and shows it | "Where did this number come from?" |
| **NumPy, pandas, SciPy, statsmodels** | The maths toolkit | Value at Risk, stress tests, factor models |
| **scikit-learn, XGBoost, PyTorch, SHAP** | Machine-learning libraries, and an explainer of predictions | Guess why a break happened, spot bad prices, warn on loans |
| **MLflow** | A lab notebook and shelf for trained models | Every model reproducible; promotion by label |
| **DVC** | Version control for data files | Every test names the exact data it used |
| **Evidently** | Notices when incoming data drifts from what a model learned | Warns before models quietly go stale |
| **ONNX, ONNX Runtime** | A universal model format, and a fast engine to run it | One way to serve any model, quickly |
| **FastAPI, Uvicorn, Pydantic** | Builds web services in Python, runs them, validates every input | Model server, ops-console API, MCP plumbing |
| **Feast** | One pantry of model inputs shared by training and live use | Same ingredients in the test kitchen and the restaurant |
| **k6, Toxiproxy, Schemathesis** | Floods a service with traffic; breaks the network on purpose; throws odd inputs at an API | Proving speed and resilience before users do |
| **Amazon SQS, SNS** | A queue of to-do slips; a broadcast loudspeaker | Documents waiting to be read; notifications |
| **pdfplumber, Tesseract, Amazon Textract** | Read text from PDFs; read text from images (OCR) | Getting the words out of loan notices |
| **Claude API, Amazon Bedrock, Ollama, vLLM** | Access to large language models: hosted, in AWS, on a laptop, on a GPU | Reading documents and explaining numbers |
| **LiteLLM** | One switchboard in front of every AI model | Changing models is configuration, not code |
| **LangGraph** | Draws an AI agent as a flowchart with save points and "ask a human" steps | Agents that pause for approval and survive restarts |
| **Langfuse** | A flight recorder and exam board for AI | Traces, cost and test scores for every agent run |
| **Llama Guard, Presidio** | Screens questions for attacks; masks personal data in answers | Safety around the AI |
| **React, TypeScript, Vite, Playwright** | Tools for building a web app, and for testing it like a real user | The ops console where humans review and approve |
| **Keycloak, Amazon Cognito** | The reception desk that checks who you are and hands you a badge | Logins and roles |
| **Elasticsearch** (Amazon OpenSearch) | A book index for every document | Find exact words like loan IDs fast |
| **pgvector** | Lets Postgres find text by *meaning* | Find the right passage even with different words |
| **Trino, Amazon Athena** | Ask SQL questions straight over lakehouse files | Dashboards and the AI copilot query the same tables |
| **MCP, FastMCP** | A standard plug that lets any AI assistant use our tools | Claude Desktop can ask Tessera questions safely |
| **Apache Superset, Power BI** | Dashboards | Humans see NAV, breaks and risk at a glance |
| **Snowflake Secure Data Sharing** | Gives an outside party a live window onto chosen data | Investors see signed-off numbers without emailed files |
| **Docker, Docker Compose, BuildKit** | Shipping containers for software, and the crane that starts many at once | The same software runs on the laptop and in the cloud |
| **Kubernetes** (Amazon EKS) | A harbour master that keeps containers running and replaces failed ones | Running our services in AWS |
| **Helm** | A packing list for a Kubernetes application | Install each service the same way everywhere |
| **Argo CD, Argo Rollouts** | Keeps the cluster matching what Git says; releases changes to a few users first | Safe, automatic deployments |
| **Karpenter, KEDA** | Adds machines when needed; adds workers when queues grow | Pay only for the capacity in use |
| **AWS Load Balancer Controller, cert-manager** | Front door with traffic routing; automatic security certificates | Reachable, encrypted services |
| **Kopf** | Lets Python teach Kubernetes a new kind of object | Stretch goal: declare a "data product" |
| **Terraform, checkov, tflint** | Infrastructure written as a blueprint, plus inspectors for the blueprint | Rebuild the whole cloud with two commands |
| **Amazon ECR** | A warehouse for container images | Where Kubernetes collects our software |
| **Git, GitHub, GitHub Actions** | History of every change; a home for it; robots that test every change | Nothing reaches production untested |
| **uv, ruff, mypy, pre-commit** | Python installer; style checker; type checker; checks that run before each commit | Clean, reproducible code |
| **Renovate, Trivy, cosign, gitleaks, detect-secrets** | Updates dependencies; scans for vulnerabilities; signs images; catches leaked passwords | A secure software supply chain |
| **OpenTelemetry** | One standard way for every program to report what it is doing | All signals look alike, whatever the tool |
| **Prometheus, Loki, Tempo, Grafana** | Numbers over time; logs; request journeys; the screen that shows them | Seeing the platform's health |
| **Alertmanager, PagerDuty / Opsgenie** | Decides which alarms matter and who to wake up | The right person hears about the right problem |
| **Amazon Managed Prometheus / Grafana** | The same monitoring, rented | Less to run in the cloud |
| **AWS IAM / IRSA, KMS, Secrets Manager, External Secrets Operator** | Who may do what; master keys; a key cabinet; delivering keys to apps safely | Least privilege and encryption |
| **AWS Lake Formation, AWS WAF** | Table-level and column-level permissions; a guard at the front door | Each user sees only their data; attacks are filtered |
| **Data contracts (YAML)** | A written promise of what a table or message looks like | Producers cannot silently break consumers |

## 4. The story

**09:15, Day 1. The trade is born.** Sara, the portfolio manager, buys 200 shares of Stock A at 112.00. Before anyone can record it, everyone must agree what "Stock A" *is*. Tickers get reused, codes change after mergers, and the same company trades under different names on different exchanges.

The obvious fix is a shared spreadsheet of names. But spreadsheets have no rules, no history, and two people overwrite each other. So we build a *security master*: one service, written in **Kotlin** on **Spring Boot**, that hands every instrument a permanent internal ID. Its records live in **PostgreSQL** (**Amazon RDS** in AWS), a database built for many small, safe updates where a half-finished change is never visible. Changes to the database's structure arrive as numbered renovation plans through **Flyway** (and **Alembic** on the Python side), so every copy is renovated in the same order. **Gradle** builds the code.

**The trade must reach everyone.** Positions, accounting, risk and the dashboards all need to hear about this trade. The obvious move is for the order system to call each of them directly, like phoning every relative with your news. That breaks the moment one of them is busy: the news is lost for that system, and every new listener means rewiring the sender. Better to post it once in the family group chat, where everyone reads at their own pace and can scroll back. Here is **Apache Kafka** for you: a shared, append-only log that keeps every message for days, so a reader that was down simply carries on from where it stopped. LinkedIn built it in 2011 because its systems were drowning in point-to-point connections.

Our pretend order system, the trade generator, is written in **Java 21** with **Spring Boot**. It writes each fill to Kafka with settings that rule out duplicates even when the network hiccups. Python tools join in through **confluent-kafka-python**. In AWS, Amazon runs Kafka for us as **Amazon MSK**.

**But what exactly is in the message?** If the sender renames "qty" to "quantity" one day, every reader breaks at once. So messages are written in **Apache Avro**, a compact typed format, against a template held in the **Confluent Schema Registry**. Think of the bank form you must use for a transfer. A new version of the form is accepted only if old readers can still understand it. The same promise for tables and files is written down as **data contracts**, YAML files that CI checks on every change.

**Live positions, in seconds.** Sara wants to watch her exposure move as trades fill and prices tick. A *tick replayer* turns real closing prices into a believable intraday path (in Python) and posts each tick to Kafka. The obvious approach is a small script that reads Kafka and keeps running totals in memory. Then it crashes, and either loses the totals or re-reads old trades and counts them twice. That is the shopkeeper who loses the till roll when the lights flicker.

Here is **Apache Flink** for you. It processes the endless stream while keeping running totals in "state", and every 30 seconds it takes a consistent snapshot of all its totals together with how far it has read. After a crash it rewinds to the last snapshot, so every trade counts exactly once. It came out of research at TU Berlin, built for exactly this "remember while flowing" problem. Amazon runs it for us as **Managed Service for Apache Flink**.

**Screens must read the latest number instantly.** Asking a database every second is slow and loads it heavily. So Flink writes the latest position and P&L for each book onto a whiteboard everyone can glance at: here is **Redis** for you (**Amazon ElastiCache** in the cloud), answering in under a millisecond. Sara now sees +200 shares of A within seconds.

**Afternoon: the outside world sends files.** Real prices, FX rates and reference data come from public vendors. Their websites time out and rate-limit us, so **httpx** fetches and **tenacity** retries politely, waiting longer after each failure. The prime broker drops its statements on a secure file drop box: **atmoz/sftp** on the laptop, **AWS Transfer Family** in the cloud. Our simulator uses **Paramiko** to upload. A `.done` marker file says "I've finished writing", so nobody reads a half-written file.

The loan agent emails a rate notice. **Mailpit** plays the inbox, and the simulator prints realistic notices with **Jinja2** templates and **reportlab** PDFs, inventing borrower names with **Faker**.

**Where do we keep all this?** The obvious place is a big database table. That gets expensive as it grows, and "update the row" destroys yesterday's version, which auditors will ask for. Instead we keep everything as files in a bottomless, cheap warehouse: here is **Amazon S3** for you, with **MinIO** as the identical warehouse on the laptop.

The files are **Apache Parquet**: a table stored column by column, like a spreadsheet filed by columns, so "all of today's prices" reads one compact column instead of every row. Raw data lands once in a *bronze* zone and is never changed. Cleaned data goes to *silver*, and tables shaped for each consumer go to *gold*.

**But a folder of files is not a table.** Two jobs writing at once corrupt each other, a reader can catch a half-written folder, and there is no undo. Here is **Apache Iceberg** for you. It keeps a register book of exactly which files make up the table at each moment. A write is a new page in the register, readers always see a whole page, and you can turn back to any earlier page. Netflix built it after years of corrupted tables on plain folders.

To find tables, every engine asks one index card: the **Iceberg REST catalog** locally, the **AWS Glue Data Catalog** in AWS. One important rule sits on top: when the late trade arrives tomorrow, we keep both "what was true" and "what we knew at the time", so any past NAV can be reproduced exactly.

**18:00: the counting.** Millions of rows must be cleaned, matched to the security master, and turned into positions, cash, accruals and NAV. A pandas script on one machine runs out of memory. Here is **Apache Spark** (**PySpark** from Python) for you: one recipe split across many cooks, each chopping a share of the vegetables. It was born at UC Berkeley as a faster successor to Hadoop. In AWS we rent it by the minute as **AWS Glue jobs**, or **EMR Serverless** for big backfills. Tiny jobs don't need a kitchen brigade, so they use **Polars** or **DuckDB** on one machine.

Every amount is computed in **Python Decimal** or **Java BigDecimal**, because 0.1 + 0.2 in ordinary floating point is not 0.3, and a fund cannot have rounding phantoms. The engines buy the 200 A shares into a new tax lot, book the USD 0.50 dividend on 1,000 shares, double B's short to 1,000 shares at half the price, and accrue the loan's 156.94 of interest for the day. NAV comes out at **16.1658**.

**How do we know the counting is right?** Through automatic checks, run by **pytest** and, on the JVM, **JUnit 5**:
- **chispa** compares Spark tables.
- **Hypothesis** (and **jqwik** for Kotlin) invents thousands of random trade sequences and checks rules such as "a split never changes total cost".
- **Testcontainers** starts a real Postgres or Kafka for a test, then throws it away.
- The *golden day* test replays this exact Day 1 and demands NAV 16.1658 to the cent. The expected numbers were worked out by hand first.

**Does our record match the bank's?** The reconciliation engine, plain deterministic code, compares our books with the broker's file. It finds three differences, called *breaks*:
- A: 1,200 vs 1,000. The broker counts on the settlement date, so this clears tomorrow.
- B: −1,000 vs −500. The broker hasn't applied the split.
- A USD 500 dividend we're owed but haven't received yet.

**All of this must happen in the right order, every evening.** The obvious approach is an alarm clock per job: prices at 18:00, NAV at 18:30. One evening the broker file is late, NAV runs anyway on missing data, and nobody notices. Here is **Apache Airflow** for you (**Amazon MWAA** in the cloud). It is a recipe where each step starts only when the previous one is done, waits for late ingredients up to a cut-off, retries hiccups, and can re-cook any past day safely. Airbnb built it in 2014 to tame exactly this tangle of cron jobs. The small vendor-download sub-recipe in AWS uses the built-in **AWS Glue Workflows**.

**Never cook with bad eggs.** Before the NAV step, the data is inspected: every holding priced, no negative prices, debits equal credits. Here is **Great Expectations** for you: a failed check stops everything downstream and opens an incident, because a late NAV is better than a wrong one. When someone asks "where did 16.1658 come from?", **OpenLineage** has recorded which job read which table, and **Marquez** draws that family tree back to the raw files, like the ingredient label on a jar.

**How much could we lose tomorrow?** With **NumPy**, **pandas**, **SciPy** and **statsmodels**, the risk engine estimates a bad day three ways. The answer is USD 6,717.26 at 99% confidence for Stocks A and C. It also replays crises such as 2008 and March 2020 on today's portfolio.

**Why did the B break happen?** An analyst used to dig for an hour. Now a model guesses the cause. **scikit-learn** and **XGBoost** learn from past breaks, **SHAP** explains which clues drove each guess ("quantity ratio exactly 2.0, and a split went ex yesterday"), and **PyTorch** powers a comparison model for loan early warnings. Every training run is written up in a lab notebook, **MLflow**, which records the exact data, code and settings and shelves the winning model under a label like "champion". Test data is pinned with **DVC**, so a result from March can be reproduced in May. **Evidently** watches for the day the incoming data no longer looks like what the model learned.

**Using a model live.** The ops console wants a prediction in milliseconds. Every training library has its own file format, and loading the training library in production is slow and fragile. So models are exported to **ONNX**, a universal plug adapter, and run by **ONNX Runtime**. They are served behind a small web service built with **FastAPI**, run by **Uvicorn**, with **Pydantic** rejecting malformed requests at the door.

A subtle trap: if the live service computes "average break size" slightly differently from training, the model quietly gets worse. **Feast** keeps one shared pantry of features so the test kitchen and the restaurant cook with identical ingredients. Before users arrive, **k6** floods the service with traffic, **Toxiproxy** deliberately breaks its network, and **Schemathesis** throws strange inputs at the API.

**11:40: the loan notice arrives.** The PDF lands in S3, and a to-do slip goes into **Amazon SQS** (with **SNS** broadcasting notices to whoever subscribes). Workers pick slips off the queue, and **KEDA** adds workers when the pile grows. **pdfplumber** reads the PDF's text, and **Tesseract** (or **Amazon Textract** in AWS) reads scanned pages.

A language model then pulls out the fields: loan, rate, dates, amount. The model comes from the **Claude API** in development, **Amazon Bedrock** in AWS, or **Ollama** / **vLLM** for models we host ourselves. No code calls a model directly. Everything goes through one switchboard, **LiteLLM**, so changing models is a configuration line, not a rewrite.

Crucially, the arithmetic is checked by plain code, not the AI: 500,000 × 11.30% ÷ 360 = 156.94. Here the notice agrees. If a notice's maths is wrong, it goes to a human, never into the books.

**Agents that pause for a human.** The break agent gathers evidence, proposes "raise the split with the broker", and must wait for Priya's approval, perhaps for hours, perhaps across a restart. A plain script can't wait for hours, and a crash loses the half-finished investigation. Here is **LangGraph** for you. The agent is a flowchart with save points stored in Postgres, and an "ask the manager" step that genuinely pauses. Every step, cost and test score is captured by **Langfuse**, the flight recorder. No prompt or model change ships until the agent passes its exam.

**Humans approve in one place.** The ops console is a web app built with **React** and **TypeScript**, bundled by **Vite**, and tested by **Playwright**, which clicks through it like a real user. Who is allowed in? **Keycloak** (or **Amazon Cognito** in AWS) is the reception desk that checks your identity and hands you a badge saying what you may do. NAV sign-off needs two different badges, a maker and a checker.

**19:00: people and AI ask questions.** Sara asks, "Why did the credit book move?" Searching documents for an exact loan ID needs a book index: here is **Elasticsearch** for you (**Amazon OpenSearch** in AWS). Searching by *meaning* ("notices about rate changes") needs **pgvector**, which lets Postgres find passages that are about the same thing even with different words.

To answer with numbers, the copilot writes SQL over the gold tables through **Trino** (**Amazon Athena** in AWS). Trino came out of Facebook as Presto and reads lakehouse files directly, without copying them into a warehouse.

And so that any AI assistant, such as Claude Desktop or an IDE, can use Tessera without custom integration, we expose our tools through **MCP**, built with **FastMCP**. MCP is a USB-C port for AI that Anthropic published in 2024. Before any of this reaches the model, **Llama Guard** screens questions for attacks, and on the way back **Presidio** masks any personal data. Repeated questions are answered from a carefully scoped cache in Redis, so one fund's answer never leaks to another fund's user.

**Seeing it all.** Fund accountants and risk managers want pictures, not SQL. **Apache Superset** draws the dashboards, and **Power BI** produces two polished reports. Investors want the signed-off NAV without emailed spreadsheets, so **Snowflake Secure Data Sharing** gives each investor a live, read-only window onto only their own data: a glass window, not photocopies.

**"It works on my machine."** We now have dozens of programs, and each needs exact versions of everything. Here is **Docker** for you: shipping containers for software, so a program runs identically anywhere. **BuildKit** packs the containers efficiently, and **Docker Compose** starts the whole fleet on a laptop with one command (`make up`).

**Running the fleet in the cloud.** Restarting crashed containers by hand at 2 a.m. does not scale. Here is **Kubernetes** for you, as **Amazon EKS**. It is a harbour master: you declare "three copies of the model server, always", and it keeps that true, replacing failed ones. It grew out of Google's internal system, Borg.

Around it:
- **Helm** packs each application with its packing list.
- **Argo CD** keeps the cluster matching what Git says, like a thermostat that keeps returning the room to its setting.
- **Argo Rollouts** sends a new version to 10% of users first and rolls back automatically if errors rise.
- **Karpenter** adds machines when pods are waiting and removes them when idle.
- The **AWS Load Balancer Controller** opens the front door.
- **cert-manager** renews the security certificates before they expire.
- **Kopf** could even teach Kubernetes a new word, "data product" (a stretch goal).

Container images wait in **Amazon ECR**.

**Building the cloud itself.** Clicking servers into existence in a web console can't be reviewed, repeated or undone. Here is **Terraform** for you: the whole AWS estate written as a blueprint, reviewed like code, created and destroyed with two commands. **checkov** and **tflint** inspect the blueprint for unsafe or sloppy choices before it is built.

**Every change, checked.** Every line of code lives in **Git** on **GitHub**. Robots in **GitHub Actions** run every check on every proposed change, including the golden-day NAV and the AI exams.

On the developer's own machine:
- **uv** installs exact Python versions.
- **ruff** fixes style.
- **mypy** catches type mistakes.
- **pre-commit** runs these checks before each commit, and **detect-secrets** and **gitleaks** stop a password ever being committed.

Further along:
- **Renovate** proposes dependency updates.
- **Trivy** scans images for known vulnerabilities.
- **cosign** signs images, so the cluster runs only what we built.

**Is it healthy right now?** Every program reports what it is doing in one common language, **OpenTelemetry**:
- **Prometheus** samples numbers over time, like taking a temperature every 15 seconds. It came from SoundCloud.
- **Loki** keeps the diary of logs.
- **Tempo** tracks one request's journey across services, like a parcel tracker.
- **Grafana** puts it all on one "Control Tower" screen. **Amazon Managed Prometheus / Grafana** can rent the same thing in the cloud.

When the draft NAV is at risk of missing 19:00, **Alertmanager** acts as the triage nurse, grouping alarms and deciding urgency, and **PagerDuty / Opsgenie** wakes the right person.

**Keeping it safe.** Each program gets only the permissions it needs through **AWS IAM**, assigned per pod with **IRSA**, so no passwords are baked into code. **AWS KMS** holds the master keys that encrypt every stored file. **AWS Secrets Manager** is the locked key cabinet, and the **External Secrets Operator** hands each app its key at start-up. **AWS Lake Formation** decides who may read which table and column. **AWS WAF** stands at the front door, filtering attacks.

**Next morning.** The A purchase settles and its break disappears. A late trade for Day 1 arrives, so Airflow re-runs Day 1. Iceberg and the "what we knew when" columns keep both versions. The difference is far below the materiality threshold, so the published NAV stands and the record shows why.

The same morning, a data-sensitive client asks whether this can run without sending anything outside the building. We point the LiteLLM switchboard at **Ollama** on a laptop or **vLLM** on our own GPU server, re-run the same AI exams, and report honestly what we lose and what we gain.

**That is the whole stack.** One trade, one notice and one bank file passed through every tool above. Each tool exists because someone, somewhere, hit the problem it solves.
