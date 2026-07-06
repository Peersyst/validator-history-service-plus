-- Custom migration: convert "validation" into a declaratively partitioned table.
--
-- Why this is hand-written and not generated: drizzle-kit cannot express PARTITION BY in a pgTable
-- declaration, so the partitioned shape can only be created by custom SQL. The pgTable declaration
-- in src/schema/validators.ts intentionally stays unchanged: drizzle-kit generate diffs the TS
-- schema against its stored snapshots, never against the live database, so the unpartitioned TS
-- declaration and this partitioned table coexist without producing spurious future diffs, and
-- drizzle query building keeps working against the logical shape.
--
-- Consequence: drizzle-kit push and drizzle-kit pull must never run against this database. Both
-- reconcile TS against the live catalog, would see the partitioning and generated partitions as
-- drift, and would try to undo the conversion. Only drizzle-kit generate (snapshot diff) is safe.
--
-- There is no production deployment, so recreating the table empty is acceptable: dev data is
-- disposable. The logical shape (columns, primary key, check, foreign key, BRIN index names) is
-- kept identical to migration 0000 so nothing downstream observes a change beyond the partitioning.
--
-- Range partitions are not declared here. They are created lazily by the persistence layer
-- (recordValidationObservations -> insertValidations), 512 ledgers per partition, with bounds
-- aligned to multiples of 512, so an insert never fails for want of a partition.

DROP TABLE "validation";--> statement-breakpoint
CREATE TABLE "validation" (
	"validator_master_key" text NOT NULL,
	"ledger_index" bigint NOT NULL,
	"ledger_hash" text NOT NULL,
	"status" text NOT NULL,
	"signing_time" timestamp with time zone,
	"arrival_time" timestamp with time zone NOT NULL,
	CONSTRAINT "validation_validator_master_key_ledger_index_ledger_hash_pk" PRIMARY KEY("validator_master_key","ledger_index","ledger_hash"),
	CONSTRAINT "validation_status_check" CHECK ("validation"."status" in ('full', 'partial')),
	CONSTRAINT "validation_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action
) PARTITION BY RANGE ("ledger_index");--> statement-breakpoint
CREATE INDEX "validation_ledger_brin" ON "validation" USING brin ("ledger_index");
