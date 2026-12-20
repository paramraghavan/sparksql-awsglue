// Load a small CSV file by hand: which loans have more than one bank?
// Put loans.csv into the import folder first (the command is in the guide).
// python run_cypher.py load_csv.cypher

// ## 1 constraints
CREATE CONSTRAINT loan_number IF NOT EXISTS FOR (l:Loan) REQUIRE l.number IS UNIQUE;
CREATE CONSTRAINT lender_name IF NOT EXISTS FOR (l:Lender) REQUIRE l.name IS UNIQUE;

// ## 2 look
LOAD CSV WITH HEADERS FROM 'file:///loans.csv' AS row
RETURN row LIMIT 2;

// ## 3 load
LOAD CSV WITH HEADERS FROM 'file:///loans.csv' AS row
MERGE (loan:Loan {number: toInteger(row.loan)})
MERGE (lender:Lender {name: row.lender})
  ON CREATE SET lender.type = row.type
MERGE (lender)-[:HOLDS]->(loan);

// ## 4 ask
MATCH (loan:Loan)<-[:HOLDS]-(bank:Lender {type: 'Bank'})
WITH loan, count(bank) AS banks, collect(bank.name) AS names
WHERE banks > 1
RETURN loan.number AS loan, banks, names;

// ## 5 clean up
MATCH (n:Loan|Lender) DETACH DELETE n;
DROP CONSTRAINT loan_number IF EXISTS;
DROP CONSTRAINT lender_name IF EXISTS;
