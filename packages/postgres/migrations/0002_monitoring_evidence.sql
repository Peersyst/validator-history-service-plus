CREATE TABLE "equivocation_evidence" (
	"validator_master_key" text NOT NULL,
	"ledger_index" bigint NOT NULL,
	"lower_hash" text NOT NULL,
	"upper_hash" text NOT NULL,
	"lower_signing_time" timestamp with time zone,
	"lower_arrival_time" timestamp with time zone NOT NULL,
	"upper_signing_time" timestamp with time zone,
	"upper_arrival_time" timestamp with time zone NOT NULL,
	CONSTRAINT "equivocation_evidence_pk" PRIMARY KEY("validator_master_key","ledger_index","lower_hash","upper_hash"),
	CONSTRAINT "equivocation_evidence_ledger_index_safe_positive" CHECK ("equivocation_evidence"."ledger_index" > 0 and "equivocation_evidence"."ledger_index" <= 9007199254740991),
	CONSTRAINT "equivocation_evidence_lower_hash_upper_hex" CHECK ("equivocation_evidence"."lower_hash" ~ '^[0-9A-F]{64}$'),
	CONSTRAINT "equivocation_evidence_upper_hash_upper_hex" CHECK ("equivocation_evidence"."upper_hash" ~ '^[0-9A-F]{64}$'),
	CONSTRAINT "equivocation_evidence_hash_order" CHECK ("equivocation_evidence"."lower_hash" COLLATE "C" < "equivocation_evidence"."upper_hash" COLLATE "C")
);
--> statement-breakpoint
ALTER TABLE "amendment_status" ADD COLUMN "majority_at" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "equivocation_evidence" ADD CONSTRAINT "equivocation_evidence_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "equivocation_evidence_ledger_brin" ON "equivocation_evidence" USING brin ("ledger_index");--> statement-breakpoint
